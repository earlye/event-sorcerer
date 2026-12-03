//! `GET /ws/v1`: one WebSocket per client, carrying publishes and subscriptions for every group
//! that this instance holds. See `docs/adr/0012-one-multiplexed-websocket-per-client.md`.
//!
//! # Wire format
//!
//! Each binary message is exactly one MIME document of
//! `docs/adr/0011-checkpoints-stream-as-mime-documents.md` (`event_sorcerer_sdk::bundle::document`),
//! `Content-Length` included. A text message is answered with an `error` and otherwise ignored,
//! because event bodies can be arbitrary bytes. Control travels in `es-meta-` headers:
//!
//! - `es-meta-op` names the operation.
//! - `es-meta-sub` is a subscription id, and `es-meta-req` a publish request id. The client
//!   chooses both.
//! - `es-meta-group` is the group that a request is for.
//! - `es-meta-topic` is the topic that a subscription is for. Without it, the subscription covers
//!   every topic in the group.
//! - `es-meta-since`, `es-meta-until` and `es-meta-length` bound a subscription, with the values
//!   that `GET /topics/v1/{group}/{topic}` takes as `?since=`, `?until=` and `?length=`.
//! - `es-meta-since-part`, which needs `es-meta-since`, starts a subscription after that part of
//!   entry `since`, rather than after the whole entry.
//!
//! The client sends:
//!
//! - `subscribe`, with `es-meta-sub`, `es-meta-group`, and optionally `es-meta-topic` and the
//!   bounds.
//! - `unsubscribe`, with `es-meta-sub`. The server answers with `end`.
//! - `publish`, with `es-meta-req` and `es-meta-group`. Its other headers and its body are what a
//!   `POST /events/v1/{group}` request carries: one event's `es-*` headers, or a `Content-Type`
//!   that names the bundle envelope and its boundary. The body may be at most `max_bundle_bytes`.
//!
//! The server sends:
//!
//! - One document per delivered event: the envelope headers that the topic reads return, with
//!   the event's own position appended to `es-positions` and `es-hop-count` set (to `0` when the
//!   publisher set none); then `es-meta-log-index`, `es-meta-part`, `es-meta-ingested-at`,
//!   `es-meta-delete-after` (absent when the event is never evicted) and `es-meta-sub`; then the
//!   event's body.
//! - `published`, with `es-meta-req` and `es-meta-group`, whose `Content-Type` and body are those
//!   of the `POST /events/v1/{group}` response.
//! - `caught-up`, with `es-meta-sub`: the history is done, and live events follow.
//! - `end`, with `es-meta-sub`: the subscription reached a bound, or the client unsubscribed.
//!   Nothing more is sent for it.
//! - `error`, with `es-meta-code`, the `es-meta-sub` or `es-meta-req` that it is about (if the
//!   request carried one), and a `text/plain` message as its body. It ends that subscription or
//!   request only; the connection stays open. The codes are listed on [`code`].
//!
//! A message larger than `max_bundle_bytes` plus [`document::MAX_HEADER_BYTES`] closes the
//! connection with close code 1009, because the WebSocket layer refuses it before any document is
//! read.
//!
//! # Subscriptions
//!
//! Connecting delivers nothing; only the events of the subscriptions that a client opens are
//! sent. A subscription's cursor is a position in the group log, so it moves past events of other
//! topics too. History is read from the store a page at a time, only as fast as the socket takes
//! it. When a read finds nothing more, the server sends `caught-up`, and from then on reads again
//! whenever `last_applied` moves in the group's openraft metrics. Which events are delivered is
//! decided by the subscription's delivery stage ([`stage`]).
//!
//! The first bound reached ends the subscription with `end`: `until` (a log index, inclusive, or
//! an RFC 3339 time, which ends the subscription at the first event ingested after it), or
//! `length` events delivered. A subscription that falls more than `subscription_lag_limit` events
//! behind after `caught-up` is sent `error` with code `lagged`, carrying the
//! `es-meta-log-index` and `es-meta-part` of the last event delivered (absent if none was), and is
//! dropped. The client resumes by subscribing with those values as `es-meta-since` and
//! `es-meta-since-part`, because the last event delivered can be partway through an entry. Lag is
//! measured only when a live read returns a full page of [`PAGE`] events, so a subscription fewer
//! than [`PAGE`] events behind is never dropped, whatever the limit.
//!
//! A `subscribe` that reuses the id of a subscription still open ends both, with one `error` of
//! code `sub-in-use`, so that an `error` always ends what it names.
//!
//! Each connection submits its publishes one at a time, in the order that they arrive, on a task
//! of its own, so a slow commit does not hold up deliveries.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::ws::close_code;
use axum::extract::ws::CloseFrame;
use axum::extract::ws::Message;
use axum::extract::ws::WebSocket;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::document;
use event_sorcerer_sdk::bundle::document::write_document;
use event_sorcerer_sdk::bundle::document::Document;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::storage::checkpoint;
use event_sorcerer_sdk::storage::event_store::end_of;
use event_sorcerer_sdk::storage::event_store::Position;
use event_sorcerer_sdk::storage::event_store::Until;
use event_sorcerer_sdk::storage::StoredEvent;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::EventSorcererNode;
use futures::SinkExt;
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::events;
use super::topics;
use super::EventKindAllowList;
use super::Groups;

mod stage;

use stage::DeliveryStage;

const OP: &str = "es-meta-op";
const SUB: &str = "es-meta-sub";
const REQ: &str = "es-meta-req";
const GROUP: &str = "es-meta-group";
const TOPIC: &str = "es-meta-topic";
const SINCE: &str = "es-meta-since";
const SINCE_PART: &str = "es-meta-since-part";
const UNTIL: &str = "es-meta-until";
const LENGTH: &str = "es-meta-length";
const CODE: &str = "es-meta-code";

/// The default for `subscription_lag_limit`: how many events a live subscription may fall behind
/// before it is dropped with `lagged`.
pub const DEFAULT_SUBSCRIPTION_LAG_LIMIT: u64 = 10_000;

/// Events per store read for one subscription.
const PAGE: u64 = 64;

/// Publishes that may wait for the connection's publish task before the connection stops reading.
const PUBLISH_QUEUE: usize = 16;

/// The `es-meta-code` values of an `error` document.
mod code {
    /// The message is not a document, is a text message, or lacks or misspells a header.
    pub const MALFORMED: &str = "malformed";
    /// This instance does not hold the group.
    pub const UNKNOWN_GROUP: &str = "unknown-group";
    /// The group is refused on this instance, this member is not its leader, or the group's raft
    /// has stopped.
    pub const UNAVAILABLE: &str = "unavailable";
    /// The bundle was refused before it was proposed, as `POST /events/v1/{group}` answers 400.
    pub const REJECTED: &str = "rejected";
    /// The publish body is over `max_bundle_bytes`.
    pub const TOO_LARGE: &str = "too-large";
    /// A `subscribe` reused an open subscription's id; both have ended.
    pub const SUB_IN_USE: &str = "sub-in-use";
    /// An `unsubscribe` named no open subscription.
    pub const UNKNOWN_SUB: &str = "unknown-sub";
    /// The subscription fell more than `subscription_lag_limit` events behind.
    pub const LAGGED: &str = "lagged";
    /// The server failed.
    pub const INTERNAL: &str = "internal";
}

/// The code for an error status from a route's shared function or from [`Groups::node`].
fn code_for(status: StatusCode) -> &'static str {
    match status {
        StatusCode::NOT_FOUND => code::UNKNOWN_GROUP,
        StatusCode::BAD_REQUEST => code::REJECTED,
        StatusCode::SERVICE_UNAVAILABLE => code::UNAVAILABLE,
        _ => code::INTERNAL,
    }
}

#[derive(Clone)]
struct Settings {
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<Arc<EventKindAllowList>>,
    lag_limit: u64,
}

pub fn router(
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<Arc<EventKindAllowList>>,
    subscription_lag_limit: u64,
) -> Router<Groups> {
    let settings = Settings {
        max_bundle_bytes,
        event_kinds,
        lag_limit: subscription_lag_limit,
    };
    Router::new().route(
        "/ws/v1",
        get(
            move |State(groups): State<Groups>, upgrade: WebSocketUpgrade| {
                let settings = settings.clone();
                async move {
                    let max = settings.max_bundle_bytes.map_or(usize::MAX, |max| {
                        max.saturating_add(document::MAX_HEADER_BYTES)
                    });
                    upgrade
                        .max_message_size(max)
                        .max_frame_size(max)
                        .on_upgrade(move |socket| serve(socket, groups, settings))
                }
            },
        ),
    )
}

async fn serve(socket: WebSocket, groups: Groups, settings: Settings) {
    let (mut sink, mut incoming) = socket.split();
    let (publish_tx, publish_rx) = mpsc::channel(PUBLISH_QUEUE);
    // Unbounded, so that the publish task never waits for the loop while the loop waits to queue a
    // publish. The loop sends every waiting reply before it reads more input, so no more replies
    // wait here than there are publishes queued or being submitted: `PUBLISH_QUEUE` plus one.
    let (reply_tx, mut replies) = mpsc::unbounded_channel();
    let mut connection = Connection {
        publisher: tokio::spawn(publish_in_order(
            publish_rx,
            reply_tx,
            settings.event_kinds.clone(),
        )),
        groups,
        settings,
        subs: Vec::new(),
        turn: 0,
        applied: Arc::new(Notify::new()),
        watchers: BTreeMap::new(),
    };
    loop {
        let wake_at = connection.wake_at();
        let has_work = connection.has_work();
        let applied = connection.applied.clone();
        let out = tokio::select! {
            biased;
            Some(reply) = replies.recv() => vec![reply],
            message = incoming.next() => match message {
                Some(Ok(Message::Close(_))) | None => break,
                Some(Err(e)) => {
                    tracing::debug!(error = %e, "WebSocket read failed");
                    if is_too_large(e) {
                        let close = CloseFrame {
                            code: close_code::SIZE,
                            reason: "the message is over the size limit".into(),
                        };
                        let _ = sink.send(Message::Close(Some(close))).await;
                    }
                    break;
                }
                Some(Ok(message)) => connection.receive(message, &publish_tx).await,
            },
            () = applied.notified() => Vec::new(),
            () = tokio::time::sleep_until(wake_at.unwrap_or_else(Instant::now)),
                if wake_at.is_some() => connection.wake(Instant::now()),
            out = connection.step(), if has_work => out,
        };
        for document in out {
            if sink.send(Message::Binary(document)).await.is_err() {
                return;
            }
        }
    }
}

/// Whether a read failed because the message was over the size limit.
fn is_too_large(e: axum::Error) -> bool {
    matches!(
        e.into_inner().downcast_ref::<tungstenite::Error>(),
        Some(tungstenite::Error::Capacity(_))
    )
}

/// One connection's subscriptions, and the tasks that serve it.
struct Connection {
    groups: Groups,
    settings: Settings,
    subs: Vec<Subscription>,
    /// Where [`Self::step`] starts looking for a subscription with work, so that each gets a turn.
    turn: usize,
    /// Notified when `last_applied` moves in any watched group.
    applied: Arc<Notify>,
    /// One task per group that a subscription has named, forwarding `last_applied` changes to
    /// [`Self::applied`].
    watchers: BTreeMap<GroupId, JoinHandle<()>>,
    publisher: JoinHandle<()>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.publisher.abort();
        for watcher in self.watchers.values() {
            watcher.abort();
        }
    }
}

/// A publish waiting for the connection's publish task.
struct Publish {
    req: String,
    node: Arc<EventSorcererNode>,
    message: Vec<u8>,
}

impl Connection {
    /// The documents to send in answer to one client message.
    async fn receive(
        &mut self,
        message: Message,
        publish_tx: &mpsc::Sender<Publish>,
    ) -> Vec<Vec<u8>> {
        match message {
            Message::Binary(bytes) => self.handle(&bytes, publish_tx).await,
            Message::Text(_) => vec![error_document(
                code::MALFORMED,
                None,
                "text messages are not accepted; send each document as a binary message",
            )],
            Message::Ping(_) | Message::Pong(_) | Message::Close(_) => Vec::new(),
        }
    }

    async fn handle(&mut self, bytes: &[u8], publish_tx: &mpsc::Sender<Publish>) -> Vec<Vec<u8>> {
        let doc = match Document::parse(bytes) {
            Ok(doc) => doc,
            Err(e) => {
                return vec![error_document(
                    code::MALFORMED,
                    None,
                    &format!("the message is not one MIME document: {e}"),
                )]
            }
        };
        let result = match doc.headers.get(OP) {
            Some("subscribe") => self.subscribe(&doc),
            Some("unsubscribe") => self.unsubscribe(&doc),
            Some("publish") => self.publish(&doc, publish_tx).await,
            Some(other) => Err(error_document(
                code::MALFORMED,
                None,
                &format!("unknown {OP} {other:?}"),
            )),
            None => Err(error_document(
                code::MALFORMED,
                None,
                &format!("the document has no {OP}"),
            )),
        };
        result.unwrap_or_else(|error| vec![error])
    }

    fn subscribe(&mut self, doc: &Document) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        let id = required(doc, SUB, None)?;
        let tag = Some((SUB, id));
        if let Some(open) = self.subs.iter().position(|sub| sub.id == id) {
            self.subs.remove(open);
            return Err(error_document(
                code::SUB_IN_USE,
                tag,
                &format!("subscription {id:?} was already open; both have ended"),
            ));
        }
        let node = self.node(doc, tag)?;
        let range = topics::parse_range(&topics::RangeQuery {
            since: doc.headers.get(SINCE).map(str::to_string),
            until: doc.headers.get(UNTIL).map(str::to_string),
            length: doc.headers.get(LENGTH).map(str::to_string),
        })
        .map_err(|e| error_document(code::MALFORMED, tag, &format!("es-meta-{e}")))?;
        let since_part = doc
            .headers
            .get(SINCE_PART)
            .map(|raw| {
                raw.parse::<u32>().map_err(|_| {
                    error_document(
                        code::MALFORMED,
                        tag,
                        &format!("{SINCE_PART} {raw:?} is not a part number"),
                    )
                })
            })
            .transpose()?;
        let cursor = match (range.since, since_part) {
            (Some(since), Some(part)) => Some((since, part)),
            (Some(since), None) => Some(end_of(since)),
            (None, Some(_)) => {
                return Err(error_document(
                    code::MALFORMED,
                    tag,
                    &format!("{SINCE_PART} needs {SINCE}"),
                ))
            }
            (None, None) => None,
        };
        if range.length == Some(0) {
            return Ok(vec![end_document(id)]);
        }
        let stage: Box<dyn DeliveryStage> = match doc.headers.get(TOPIC) {
            Some(topic) => Box::new(stage::Topic(topic.to_string())),
            None => Box::new(stage::WholeGroup),
        };
        self.watch(&node);
        self.subs.push(Subscription {
            id: id.to_string(),
            node,
            stage,
            until: range.until,
            remaining: range.length,
            cursor,
            delivered: None,
            caught_up: false,
        });
        Ok(Vec::new())
    }

    fn unsubscribe(&mut self, doc: &Document) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        let id = required(doc, SUB, None)?;
        let open = self
            .subs
            .iter()
            .position(|sub| sub.id == id)
            .ok_or_else(|| {
                error_document(
                    code::UNKNOWN_SUB,
                    Some((SUB, id)),
                    &format!("no subscription {id:?} is open"),
                )
            })?;
        self.subs.remove(open);
        Ok(vec![end_document(id)])
    }

    async fn publish(
        &mut self,
        doc: &Document,
        publish_tx: &mpsc::Sender<Publish>,
    ) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        let req = required(doc, REQ, None)?;
        let tag = Some((REQ, req));
        let node = self.node(doc, tag)?;
        if let Some(max) = self.settings.max_bundle_bytes {
            if doc.body.len() > max {
                return Err(error_document(
                    code::TOO_LARGE,
                    tag,
                    &format!(
                        "the publish body is {} bytes, over the {max}-byte limit",
                        doc.body.len()
                    ),
                ));
            }
        }
        let mut headers = Headers::new();
        for (name, value) in doc.content() {
            if events::kept_in_message(name) && !name.starts_with(bundle::ES_META_PREFIX) {
                headers.push(name.to_string(), value.to_string());
            }
        }
        let publish = Publish {
            req: req.to_string(),
            node,
            message: bundle::compose_message(&headers, &doc.body),
        };
        if publish_tx.send(publish).await.is_err() {
            tracing::error!(request = req, "the connection's publish task has stopped");
            return Err(error_document(
                code::INTERNAL,
                tag,
                "the connection's publish task has stopped",
            ));
        }
        Ok(Vec::new())
    }

    /// The node for the document's `es-meta-group`.
    fn node(
        &self,
        doc: &Document,
        tag: Option<(&str, &str)>,
    ) -> Result<Arc<EventSorcererNode>, Vec<u8>> {
        let raw = required(doc, GROUP, tag)?;
        let group: GroupId = raw.parse().map_err(|_| {
            error_document(
                code::UNKNOWN_GROUP,
                tag,
                &format!("this instance does not hold group {raw:?}, which is not a uuid"),
            )
        })?;
        self.groups
            .node(group)
            .map_err(|(status, message)| error_document(code_for(status), tag, &message))
    }

    /// Starts forwarding `last_applied` changes in `node`'s group, unless that is already done.
    /// It also notifies when the group's raft stops, and once more when its metrics channel
    /// closes, so that the group's subscriptions see that it has stopped.
    fn watch(&mut self, node: &EventSorcererNode) {
        self.watchers.entry(node.group_id).or_insert_with(|| {
            let notify = self.applied.clone();
            let mut metrics = node.raft.metrics();
            tokio::spawn(async move {
                let mut last = metrics.borrow_and_update().last_applied;
                while metrics.changed().await.is_ok() {
                    let current = metrics.borrow_and_update();
                    if current.last_applied != last || current.running_state.is_err() {
                        last = current.last_applied;
                        notify.notify_one();
                    }
                }
                notify.notify_one();
            })
        });
    }

    fn has_work(&self) -> bool {
        self.subs.iter().any(Subscription::has_work)
    }

    fn wake_at(&self) -> Option<Instant> {
        self.subs.iter().filter_map(|sub| sub.stage.wake_at()).min()
    }

    /// One step of one subscription that has work, taking turns. Cancel-safe: nothing changes
    /// until the subscription's store reads have finished.
    async fn step(&mut self) -> Vec<Vec<u8>> {
        let count = self.subs.len();
        let Some(index) = (0..count)
            .map(|offset| (self.turn + offset) % count)
            .find(|&index| self.subs[index].has_work())
        else {
            return Vec::new();
        };
        let lag_limit = self.settings.lag_limit;
        let (out, ended) = self.subs[index].step(lag_limit, Instant::now()).await;
        self.turn = index + 1;
        if ended {
            self.subs.remove(index);
        }
        out
    }

    /// Runs every stage whose wake-up time has come.
    fn wake(&mut self, now: Instant) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        self.subs.retain_mut(|sub| {
            if sub.stage.wake_at().is_none_or(|at| at > now) {
                return true;
            }
            let released = sub.stage.wake(now);
            !sub.deliver_all(released, &mut out)
        });
        out
    }
}

struct Subscription {
    id: String,
    node: Arc<EventSorcererNode>,
    stage: Box<dyn DeliveryStage>,
    until: Option<Until>,
    /// How many more events `length` allows, if it was given. Never zero: a `length` of zero is
    /// answered with `end` at once, and the subscription ends when the count reaches zero.
    remaining: Option<u64>,
    /// The last position offered to the stage, or the position that a read reached when it found
    /// nothing more.
    cursor: Option<Position>,
    /// The last position delivered.
    delivered: Option<Position>,
    caught_up: bool,
}

impl Subscription {
    fn applied(&self) -> Option<u64> {
        self.node
            .raft
            .metrics()
            .borrow()
            .last_applied
            .map(|log_id| log_id.index)
    }

    /// Has the group's raft stopped?
    fn stopped(&self) -> bool {
        self.node.raft.metrics().borrow().running_state.is_err()
    }

    /// Is there an applied log entry past the cursor?
    fn behind(&self, applied: Option<u64>) -> bool {
        applied.is_some_and(|applied| self.cursor < Some(end_of(applied)))
    }

    /// Has the cursor passed an index `until` without an event to show it?
    fn bounded(&self) -> bool {
        matches!(self.until, Some(Until::Index(until)) if self.cursor >= Some(end_of(until)))
    }

    fn has_work(&self) -> bool {
        !self.caught_up || self.bounded() || self.stopped() || self.behind(self.applied())
    }

    /// Reads the next page past the cursor and offers it to the stage. Returns the documents to
    /// send, and whether the subscription has ended. Cancel-safe: the awaits come first.
    async fn step(&mut self, lag_limit: u64, now: Instant) -> (Vec<Vec<u8>>, bool) {
        let mut out = Vec::new();
        if self.bounded() {
            self.finish(&mut out);
            return (out, true);
        }
        if self.stopped() {
            let message = format!("group {} has stopped on this instance", self.node.group_id);
            let error = error_document(code::UNAVAILABLE, Some((SUB, &self.id)), &message);
            return (vec![error], true);
        }
        let applied = self.applied();
        if !self.behind(applied) {
            if !self.caught_up {
                self.caught_up = true;
                out.push(sub_document("caught-up", &self.id));
            }
            return (out, false);
        }
        let topic = self.stage.topic();
        let page = match self.node.read_after(topic, self.cursor, PAGE).await {
            Ok(page) => page,
            Err(e) => return (vec![self.internal(e)], true),
        };
        let full = page.len() as u64 == PAGE;
        if self.caught_up && full {
            match self
                .node
                .count_after(topic, self.cursor, lag_limit.saturating_add(1))
                .await
            {
                Ok(behind) if behind > lag_limit => return (vec![self.lagged(lag_limit)], true),
                Ok(_) => {}
                Err(e) => return (vec![self.internal(e)], true),
            }
        }
        for event in page {
            let past_until = match self.until {
                Some(Until::Index(until)) => event.log_index > until,
                Some(Until::IngestedAt(until)) => event.ingested_at > until,
                None => false,
            };
            if past_until {
                self.finish(&mut out);
                return (out, true);
            }
            self.cursor = Some((event.log_index, event.part));
            let released = self.stage.offer(event, now);
            if self.deliver_all(released, &mut out) {
                return (out, true);
            }
        }
        if !full {
            self.cursor = self.cursor.max(applied.map(end_of));
        }
        (out, false)
    }

    /// Delivers what the stage still holds, then ends the subscription.
    fn finish(&mut self, out: &mut Vec<Vec<u8>>) {
        let released = self.stage.finish();
        if !self.deliver_all(released, out) {
            out.push(end_document(&self.id));
        }
    }

    /// Appends a document for each event, in order, until `length` is reached. Returns whether
    /// the subscription has ended, in which case its last document is already in `out`.
    fn deliver_all(&mut self, events: Vec<StoredEvent>, out: &mut Vec<Vec<u8>>) -> bool {
        for event in events {
            let position = (event.log_index, event.part);
            match event_document(&self.id, self.node.group_id, &event) {
                Ok(document) => out.push(document),
                Err(e) => {
                    out.push(self.internal(e));
                    return true;
                }
            }
            self.delivered = Some(position);
            if let Some(remaining) = self.remaining.as_mut() {
                *remaining -= 1;
                if *remaining == 0 {
                    out.push(end_document(&self.id));
                    return true;
                }
            }
        }
        false
    }

    fn lagged(&self, lag_limit: u64) -> Vec<u8> {
        let mut meta = Headers::new();
        meta.push(OP, "error");
        meta.push(CODE, code::LAGGED);
        meta.push(SUB, self.id.clone());
        if let Some((index, part)) = self.delivered {
            meta.push(checkpoint::LOG_INDEX, index.to_string());
            meta.push(checkpoint::PART, part.to_string());
        }
        let message = format!(
            "subscription {:?} fell more than {lag_limit} events behind; resubscribe with {SINCE} \
             and {SINCE_PART} set to the position of the last event delivered",
            self.id
        );
        text_document(meta, &message)
    }

    fn internal(&self, e: impl std::fmt::Display) -> Vec<u8> {
        tracing::warn!(subscription = %self.id, group = %self.node.group_id, error = %e, "subscription failed");
        error_document(code::INTERNAL, Some((SUB, &self.id)), &e.to_string())
    }
}

/// Submits each publish in turn, and sends its `published` or `error` document to `replies`.
async fn publish_in_order(
    mut requests: mpsc::Receiver<Publish>,
    replies: mpsc::UnboundedSender<Vec<u8>>,
    event_kinds: Option<Arc<EventKindAllowList>>,
) {
    const OP_NAME: &str = "ws/publish";
    while let Some(Publish { req, node, message }) = requests.recv().await {
        let parts = async {
            let published =
                events::publish(&node, event_kinds.as_deref(), &message, OP_NAME).await?;
            events::published_parts(&node, published, OP_NAME).await
        }
        .await;
        let document = match parts {
            Ok(parts) => published_document(&req, node.group_id, &parts),
            Err((status, message)) => error_document(code_for(status), Some((REQ, &req)), &message),
        };
        if replies.send(document).is_err() {
            return;
        }
    }
}

/// The value of the document's `name` header, or an `error` naming `tag`.
fn required<'d>(
    doc: &'d Document,
    name: &str,
    tag: Option<(&str, &str)>,
) -> Result<&'d str, Vec<u8>> {
    doc.headers.get(name).ok_or_else(|| {
        let op = doc.headers.get(OP).unwrap_or_default();
        error_document(code::MALFORMED, tag, &format!("{op} needs {name}"))
    })
}

/// One delivered event; see the module doc.
fn event_document(sub: &str, group: GroupId, event: &StoredEvent) -> anyhow::Result<Vec<u8>> {
    let mut headers = topics::envelope_headers(event)?;
    let mut positions: Vec<serde_json::Value> = match headers.get(bundle::ES_POSITIONS) {
        Some(stored) => serde_json::from_str(stored)?,
        None => Vec::new(),
    };
    positions.push(serde_json::to_value(events::own_position(
        group,
        event.log_index,
        event.part,
        event.topic.clone(),
        event.ingested_at,
    ))?);
    headers.set(bundle::ES_POSITIONS, serde_json::to_string(&positions)?);
    if !headers.contains(bundle::ES_HOP_COUNT) {
        headers.push(bundle::ES_HOP_COUNT, "0");
    }
    let mut meta = Headers::new();
    meta.push(checkpoint::LOG_INDEX, event.log_index.to_string());
    meta.push(checkpoint::PART, event.part.to_string());
    meta.push(checkpoint::INGESTED_AT, event.ingested_at.to_string());
    if let Some(delete_after) = event.delete_after {
        meta.push(checkpoint::DELETE_AFTER, delete_after.to_string());
    }
    meta.push(SUB, sub.to_string());
    let mut out = Vec::new();
    write_document(&mut out, &headers, &meta, &event.body);
    Ok(out)
}

fn published_document(req: &str, group: GroupId, parts: &[Part]) -> Vec<u8> {
    let (content_type, body) = bundle::encode_mixed(parts);
    let mut headers = Headers::new();
    headers.push(bundle::CONTENT_TYPE, content_type);
    let mut meta = Headers::new();
    meta.push(OP, "published");
    meta.push(REQ, req.to_string());
    meta.push(GROUP, group.to_string());
    let mut out = Vec::new();
    write_document(&mut out, &headers, &meta, &body);
    out
}

fn end_document(sub: &str) -> Vec<u8> {
    sub_document("end", sub)
}

fn error_document(code: &str, tag: Option<(&str, &str)>, message: &str) -> Vec<u8> {
    let mut meta = Headers::new();
    meta.push(OP, "error");
    meta.push(CODE, code.to_string());
    if let Some((name, value)) = tag {
        meta.push(name.to_string(), value.to_string());
    }
    text_document(meta, message)
}

/// A document with no body about one subscription: `caught-up` or `end`.
fn sub_document(op: &str, sub: &str) -> Vec<u8> {
    let mut meta = Headers::new();
    meta.push(OP, op.to_string());
    meta.push(SUB, sub.to_string());
    let mut out = Vec::new();
    write_document(&mut out, &Headers::new(), &meta, &[]);
    out
}

fn text_document(meta: Headers, message: &str) -> Vec<u8> {
    let mut headers = Headers::new();
    headers.push(bundle::CONTENT_TYPE, "text/plain; charset=utf-8");
    let mut out = Vec::new();
    write_document(&mut out, &headers, &meta, message.as_bytes());
    out
}
