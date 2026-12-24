//! [`Connection`], [`Subscription`], and the task that drives the socket.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::Weak;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use event_sorcerer_wire::document::Document;
use event_sorcerer_wire::kinds::is_ack_kind;
use event_sorcerer_wire::read::ReadOptions;
use event_sorcerer_wire::GroupId;
use futures::SinkExt;
use futures::Stream;
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::WebSocketStream;
use uuid::Uuid;

use crate::event::AckOrNack;
use crate::event::Event;
use crate::event::LogEvent;
use crate::event::MetaEvent;
use crate::event::Publishable;
use crate::event::ServerError;
use crate::kind::LogKind;
use crate::protocol;
use crate::protocol::Incoming;
use crate::protocol::Published;

/// Opens a connection to the instance at `instance_url`, over its `GET /ws/v1` WebSocket.
///
/// `instance_url` is the instance's base address, such as `http://localhost:8080`. The scheme may
/// be `http`, `https`, `ws` or `wss`; `http` connects over `ws` and `https` over `wss`. A path is
/// kept as a prefix, so `https://example.com/es` connects to `wss://example.com/es/ws/v1`.
///
/// One connection carries every publish and subscription for every group that the instance
/// holds. It must be called inside a tokio runtime, because it starts a task that drives the
/// socket. The socket closes when the [`Connection`], its clones and every [`Subscription`] on it
/// have been dropped.
pub async fn connect(instance_url: &str) -> Result<Connection, ConnectError> {
    open_socket(socket_url(instance_url)?).await
}

/// Opens a connection on the WebSocket at `url`.
async fn open_socket(url: url::Url) -> Result<Connection, ConnectError> {
    let (socket, _) = tokio_tungstenite::connect_async(url.as_str())
        .await
        .map_err(|e| ConnectError::Failed(e.to_string()))?;
    let (commands, receiver) = mpsc::unbounded_channel();
    let lost = Arc::new(OnceLock::new());
    tokio::spawn(drive(socket, receiver, lost.clone()));
    Ok(Connection {
        shared: Arc::new(Shared {
            commands,
            next_id: AtomicU64::new(1),
            lost,
        }),
    })
}

/// Checks that `instance_url` is one that [`connect`] can use, without connecting. It fails with
/// [`ConnectError::InvalidUrl`] in exactly the cases where [`connect`] would.
pub fn check_instance_url(instance_url: &str) -> Result<(), ConnectError> {
    socket_url(instance_url).map(drop)
}

/// The WebSocket's URL for the instance at `instance_url`.
fn socket_url(instance_url: &str) -> Result<url::Url, ConnectError> {
    let mut url = websocket_scheme(instance_url)?;
    let path = format!("{}/ws/v1", url.path().trim_end_matches('/'));
    url.set_path(&path);
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
}

/// `given` with `http` replaced by `ws`, and `https` by `wss`.
fn websocket_scheme(given: &str) -> Result<url::Url, ConnectError> {
    let invalid = |why: String| ConnectError::InvalidUrl(format!("{given:?}: {why}"));
    let mut url = url::Url::parse(given).map_err(|e| invalid(e.to_string()))?;
    let scheme = match url.scheme() {
        "http" | "ws" => "ws",
        "https" | "wss" => "wss",
        other => {
            return Err(invalid(format!(
                "the scheme {other:?} is not http(s) or ws(s)"
            )))
        }
    };
    url.set_scheme(scheme)
        .map_err(|()| invalid(format!("cannot use the scheme {scheme:?}")))?;
    Ok(url)
}

/// One WebSocket to one instance. Cheap to clone; every clone shares the socket.
#[derive(Clone)]
pub struct Connection {
    shared: Arc<Shared>,
}

/// What a [`Connection`] and its [`Subscription`]s share.
struct Shared {
    commands: mpsc::UnboundedSender<Command>,
    next_id: AtomicU64,
    /// Why the connection was lost, once it has been. [`drive`] sets it, so that a call made
    /// after the loss gets the reason too, not only the calls that were waiting at the time.
    lost: Arc<OnceLock<ConnectionError>>,
}

impl Shared {
    /// Why the connection was lost: the reason [`drive`] recorded, or else
    /// [`ConnectionError::Closed`].
    fn lost(&self) -> ConnectionError {
        self.lost.get().cloned().unwrap_or(ConnectionError::Closed)
    }

    /// A request or subscription id that is not used again on this connection.
    fn next_id(&self, prefix: char) -> String {
        format!("{prefix}{}", self.next_id.fetch_add(1, Ordering::Relaxed))
    }

    async fn send_events(
        &self,
        group: GroupId,
        events: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        if events.is_empty() {
            return Err(PublishError::NoEvents);
        }
        let req = self.next_id('r');
        let document = protocol::publish_document(&req, group, &events);
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Publish {
                req,
                document,
                reply,
            })
            .map_err(|_| PublishError::Connection(self.lost()))?;
        answer
            .await
            .map_err(|_| PublishError::Connection(self.lost()))?
    }

    /// Publishes `ack_or_nack` from `consumer` about event `acked`, on `es.acks`, followed by
    /// `follow_ons`, as one bundle.
    async fn reply(
        &self,
        group: GroupId,
        consumer: Uuid,
        ack_or_nack: AckOrNack,
        acked: Uuid,
        follow_ons: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        let mut events = Vec::with_capacity(follow_ons.len() + 1);
        events.push(ack_or_nack.event(consumer, acked));
        events.extend(follow_ons);
        self.send_events(group, events).await
    }
}

/// The connection that serves a subscription, which changes when a redirect moves it. The
/// subscription's acks and nacks go over it.
type Serving = Arc<Mutex<Arc<Shared>>>;

fn lock(serving: &Mutex<Arc<Shared>>) -> MutexGuard<'_, Arc<Shared>> {
    serving.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How many redirects in a row, with nothing delivered between them, a subscription follows.
const MAX_REDIRECTS: u32 = 5;

/// How long connecting to the member that a redirect named may take, so that a member that
/// accepts the connection and then says nothing does not stall the stream. The first answer to
/// the subscribe there, which is `subscribed` when the member serves it, may take this long on top of the subscription's catch-up timeout.
const FOLLOW_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// What a subscribe asks for.
#[derive(Clone, Debug)]
enum Subscribed {
    Events {
        consumer: Uuid,
        scope: Scope,
        options: SubscribeOptions,
    },
    Rows {
        projection_type: String,
        read: ReadOptions,
    },
}

impl Subscribed {
    /// How long the member may take to check the leader before it answers.
    fn catchup_timeout(&self) -> Duration {
        match self {
            Subscribed::Events { options, .. } => options.read.catchup_timeout,
            Subscribed::Rows { read, .. } => read.catchup_timeout,
        }
    }

    fn document(&self, sub: &str, group: GroupId) -> Vec<u8> {
        match self {
            Subscribed::Events {
                consumer,
                scope,
                options,
            } => protocol::subscribe_document(sub, group, *consumer, scope, options),
            Subscribed::Rows {
                projection_type,
                read,
            } => protocol::subscribe_rows_document(sub, group, projection_type, read),
        }
    }
}

/// What it takes to subscribe again on another connection, for one that is redirected.
pub(crate) struct Follow {
    group: GroupId,
    /// Weak, so that a subscription that has been dropped is not followed, and so that the
    /// socket task that holds this does not keep its own connection open.
    serving: Weak<Mutex<Arc<Shared>>>,
    /// What to ask for. Its `since` and `length` move on with each event delivered.
    request: Subscribed,
    /// Redirects since the last delivery.
    redirects: u32,
    /// Set while a followed subscribe has had no answer, and dropped at the first one, which
    /// tells [`resubscribe`] to stop waiting.
    unanswered: Option<oneshot::Sender<()>>,
}

impl Follow {
    /// Records that `event` was delivered, so that a later subscribe continues after it.
    fn delivered(&mut self, event: &Event) {
        self.unanswered = None;
        self.redirects = 0;
        let position = match event {
            Event::System(e) => e.log_index().map(|index| (index, e.part())),
            Event::User(e) => e.log_index().map(|index| (index, e.part())),
            Event::Meta(_) => None,
        };
        if let (Some((index, part)), Subscribed::Events { options, .. }) =
            (position, &mut self.request)
        {
            options.since = Some(Since { index, part });
            options.length = options.length.map(|length| length.saturating_sub(1));
        }
    }
}

/// Subscribes again on a new connection to `location`, the WebSocket URL that a `redirect`
/// named. The new subscription feeds the same queue. If it cannot, the queue gets the reason.
///
/// The future is boxed because it holds [`open_socket`], whose task runs this function again.
fn follow_redirect(
    sub: String,
    location: String,
    follow: Follow,
    deliveries: mpsc::UnboundedSender<Delivery>,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(resubscribe(sub, location, follow, deliveries))
}

async fn resubscribe(
    sub: String,
    location: String,
    mut follow: Follow,
    deliveries: mpsc::UnboundedSender<Delivery>,
) {
    let fail = |why: String| {
        let why = format!("following a redirect to {location} failed: {why}");
        let _ = deliveries.send(Err(ConnectionError::Failed(why)));
    };
    follow.redirects += 1;
    if follow.redirects > MAX_REDIRECTS {
        return fail(format!(
            "{MAX_REDIRECTS} redirects in a row delivered nothing"
        ));
    }
    let connected = async {
        let url = websocket_scheme(&location)?;
        tokio::time::timeout(FOLLOW_CONNECT_TIMEOUT, open_socket(url))
            .await
            .unwrap_or_else(|_| {
                Err(ConnectError::Failed(format!(
                    "not connected within {FOLLOW_CONNECT_TIMEOUT:?}"
                )))
            })
    };
    let connected = tokio::select! {
        // The subscription was dropped.
        () = deliveries.closed() => return,
        connected = connected => connected,
    };
    let connection = match connected {
        Ok(connection) => connection,
        Err(e) => return fail(e.to_string()),
    };
    let Some(serving) = follow.serving.upgrade() else {
        return;
    };
    let document = follow.request.document(&sub, follow.group);
    *lock(&serving) = connection.shared.clone();
    // Not held while waiting, so that dropping the subscription still drops it.
    drop(serving);
    let limit = follow
        .request
        .catchup_timeout()
        .saturating_add(FOLLOW_CONNECT_TIMEOUT);
    let (unanswered, answered) = oneshot::channel();
    follow.unanswered = Some(unanswered);
    let give_up = Command::GiveUp {
        sub: sub.clone(),
        why: format!(
            "following a redirect to {location} failed: no answer to the subscribe within \
             {limit:?}"
        ),
    };
    let subscribe = Command::Subscribe {
        sub,
        document,
        deliveries,
        follow,
    };
    // Fails only if the new connection is already lost. The stream is told why.
    if let Err(mpsc::error::SendError(Command::Subscribe { deliveries, .. })) =
        connection.shared.commands.send(subscribe)
    {
        let _ = deliveries.send(Err(connection.shared.lost()));
        return;
    }
    // Resolves at the first answer, and also when the subscription or the connection ends.
    if tokio::time::timeout(limit, answered).await.is_err() {
        // Fails only if the connection is lost, which ends the stream by itself.
        let _ = connection.shared.commands.send(give_up);
    }
}

#[cfg(test)]
impl Connection {
    /// A connection with no socket, for a test that sends nothing on it.
    fn unused() -> Connection {
        let (commands, _) = mpsc::unbounded_channel();
        Connection {
            shared: Arc::new(Shared {
                commands,
                next_id: AtomicU64::new(1),
                lost: Arc::new(OnceLock::new()),
            }),
        }
    }
}

#[cfg(all(test, feature = "apprentice"))]
impl Connection {
    /// A connection with no socket: a test plays the server by reading the commands.
    pub(crate) fn fake() -> (Connection, mpsc::UnboundedReceiver<Command>) {
        let (commands, receiver) = mpsc::unbounded_channel();
        let connection = Connection {
            shared: Arc::new(Shared {
                commands,
                next_id: AtomicU64::new(1),
                lost: Arc::new(OnceLock::new()),
            }),
        };
        (connection, receiver)
    }
}

impl Connection {
    /// Publishes `events` to `group`, and waits for the server's answer.
    ///
    /// One event is sent as itself, and more as one bundle, which the group commits as one log
    /// entry. A bundle is atomic: if the group rejects any of its events, it rejects them all.
    /// [`Published`] says what became of each event, in order.
    ///
    /// A bundle that the group rejects as it applies the entry still returns `Ok`, with
    /// [`Outcome::Rejected`](crate::Outcome::Rejected) on each part.
    /// [`Published::into_result`] turns that into [`PublishError::Rejected`].
    ///
    /// Fails with [`PublishError::NoEvents`] if `events` is empty, with
    /// [`PublishError::Refused`] if the server answers with an `error`, with
    /// [`PublishError::BadReply`] if its answer cannot be read, and with
    /// [`PublishError::Connection`] if the connection is lost first. After a lost connection, an
    /// unreadable answer or an [`ErrorCode::Internal`](crate::ErrorCode::Internal) refusal, the
    /// publish may or may not have committed. Publishing the same events again is safe: the
    /// server reports an event whose `es-id` it already stored as
    /// [`Outcome::Duplicate`](crate::Outcome::Duplicate). A projection write shares its entity's
    /// `es-id` and is never a duplicate; sending it again is safe because a write whose source
    /// index does not outrank the stored row changes nothing.
    pub async fn send_events(
        &self,
        group: GroupId,
        events: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        self.shared.send_events(group, events).await
    }

    /// Subscribes to `scope` in `group`, as `consumer`: to the events of one topic or of every
    /// topic in the group. [`Connection::subscribe_rows`] subscribes to a projection type's rows.
    ///
    /// `consumer` is a UUID that the caller chooses, unique within the group, which names the
    /// reader whose position the server remembers across connections. A UUIDv7 is recommended,
    /// but any version is accepted. Every [`Subscription::ack`] and [`Subscription::nack`] on the
    /// subscription names it, and each ack raises its position to the acked event's. The topics
    /// that a consumer reads are not part of its identity: a caller that wants a separate position
    /// per topic uses a separate consumer. Several subscriptions may share one.
    ///
    /// An events subscription starts after the consumer's position, or at the start of the log
    /// when the consumer has none, unless [`SubscribeOptions::since`] says otherwise; `since`
    /// does not move the position. It delivers the events committed after that point, in log
    /// order, then [`MetaEvent::CaughtUp`], then each new event as it is committed. Delivery is at
    /// least once: an event that the consumer acked can be delivered again, for example when the
    /// instance has not yet applied the ack. The subscription ends with [`MetaEvent::End`] when
    /// it reaches a bound, or with [`MetaEvent::Error`] if it fails, such as for a group that the
    /// instance does not hold.
    ///
    /// A [`Scope::Topic`] that names a projection type ends with
    /// [`ErrorCode::WrongKind`](crate::ErrorCode::WrongKind), at once or when the topic becomes
    /// one.
    ///
    /// A [`SubscribeOptions::read`] other than `local` can make the instance redirect the
    /// subscription to the group's leader. This crate follows: it opens a new connection to the
    /// leader and subscribes there, after the last event delivered, so the caller sees one
    /// stream, which can hold another [`MetaEvent::CaughtUp`]. Acks and nacks then go over the
    /// new connection. A redirect that cannot be followed ends the stream with
    /// [`ConnectionError::Failed`]. That includes a member that the crate cannot connect to
    /// within ten seconds, and one that then does not answer the subscribe within ten seconds
    /// plus [`ReadOptions::catchup_timeout`].
    ///
    /// Fails only if the connection has already been lost.
    pub fn subscribe(
        &self,
        group: GroupId,
        consumer: Uuid,
        scope: impl Into<Scope>,
        options: SubscribeOptions,
    ) -> Result<Subscription, ConnectionError> {
        let request = Subscribed::Events {
            consumer,
            scope: scope.into(),
            options,
        };
        self.open(group, request)
    }

    /// Subscribes to the rows of the projection type `projection_type` in `group`. The
    /// subscription delivers the type's current rows, between [`MetaEvent::CurrentRows`] and
    /// [`MetaEvent::CaughtUp`], then each write to them. A type that the instance does not know
    /// yet has no rows, and its writes follow once it is created. It has no consumer and no
    /// bounds, because a row cannot be acked and the rows are not read from the log.
    ///
    /// A `projection_type` that names an event topic ends with
    /// [`ErrorCode::WrongKind`](crate::ErrorCode::WrongKind), at once or when the topic becomes
    /// one.
    ///
    /// Fails only if the connection has already been lost.
    pub fn subscribe_rows(
        &self,
        group: GroupId,
        projection_type: impl Into<String>,
    ) -> Result<Subscription, ConnectionError> {
        self.subscribe_rows_with(group, projection_type, ReadOptions::default())
    }

    /// [`Connection::subscribe_rows`] in the read mode that `read` gives. A redirect is followed
    /// as [`Connection::subscribe`] says, and the new connection sends the current rows again,
    /// after a [`MetaEvent::CurrentRows`].
    pub fn subscribe_rows_with(
        &self,
        group: GroupId,
        projection_type: impl Into<String>,
        read: ReadOptions,
    ) -> Result<Subscription, ConnectionError> {
        let request = Subscribed::Rows {
            projection_type: projection_type.into(),
            read,
        };
        self.open(group, request)
    }

    fn open(&self, group: GroupId, request: Subscribed) -> Result<Subscription, ConnectionError> {
        let consumer = match &request {
            Subscribed::Events { consumer, .. } => Some(*consumer),
            Subscribed::Rows { .. } => None,
        };
        let id = self.shared.next_id('s');
        let document = request.document(&id, group);
        let serving = Arc::new(Mutex::new(self.shared.clone()));
        let follow = Follow {
            group,
            serving: Arc::downgrade(&serving),
            request,
            redirects: 0,
            unanswered: None,
        };
        let (deliveries, queue) = mpsc::unbounded_channel();
        self.shared
            .commands
            .send(Command::Subscribe {
                sub: id.clone(),
                document,
                deliveries,
                follow,
            })
            .map_err(|_| self.shared.lost())?;
        Ok(Subscription {
            id,
            group,
            consumer,
            serving,
            queue,
        })
    }
}

/// The events that a subscription covers: those of one topic or of every topic in its group. A
/// `&str` or `String` converts to [`Scope::Topic`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scope {
    /// The events of one topic, which must not be a projection type.
    Topic(String),
    /// The events of every topic in the group, projection types' rows excepted.
    WholeGroup,
}

impl From<&str> for Scope {
    fn from(topic: &str) -> Scope {
        Scope::Topic(topic.to_string())
    }
}

impl From<String> for Scope {
    fn from(topic: String) -> Scope {
        Scope::Topic(topic)
    }
}

/// Where a subscription starts and ends. The default starts after the consumer's position and
/// never ends. The first bound reached ends the subscription.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubscribeOptions {
    /// Start after this point in the log, instead of after the consumer's position. The
    /// consumer's position does not move.
    pub since: Option<Since>,
    /// End at this point.
    pub until: Option<Until>,
    /// End after this many events have been delivered. Meta events do not count. `Some(0)` ends
    /// the subscription at once.
    pub length: Option<u64>,
    /// Also deliver a [`MetaEvent::EventExpired`] for each event of the subscription's scope that
    /// expires while it is open. Best-effort: see that variant.
    pub expiries: bool,
    /// How consistent the subscription has to be, and the two durations that go with a mode
    /// other than `local`. The default is `local`. The instance refuses a duration outside
    /// `PT1S` to `PT120S` with [`ErrorCode::Malformed`](crate::ErrorCode::Malformed).
    pub read: ReadOptions,
}

/// A point in a group's log to start a subscription after.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Since {
    /// The log index of an entry.
    pub index: u64,
    /// A part of that entry. `None` means after the whole entry. To resume after the last event
    /// delivered, give that event's [`LogEvent::log_index`] and [`LogEvent::part`], because an
    /// entry can hold several events.
    pub part: Option<u32>,
}

/// Where a subscription ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Until {
    /// After the events of the entry at this log index.
    Index(u64),
    /// At the first event ingested after this time, which is not delivered.
    Time(chrono::DateTime<chrono::Utc>),
}

pub(crate) type Delivery = Result<Event, ConnectionError>;

/// One subscription on a [`Connection`].
///
/// Its events arrive in one queue, which can be read in three ways:
///
/// - the [`Stream`] that `Subscription` implements, which yields `Ok` events, ends after the
///   [`MetaEvent::End`] or [`MetaEvent::Error`] that ends the subscription, and yields one `Err`
///   and then ends if the connection is lost;
/// - [`Subscription::notify_to`], which takes the subscription and calls a function with each
///   event from a task of its own;
/// - [`Subscription::pending_event`], which takes the next event if one has arrived, without
///   waiting.
///
/// The queue has no size limit: this crate reads the socket as fast as the server sends, however
/// slowly the subscription is read, and the events wait in memory. So a slow reader does not
/// cause [`ErrorCode::Lagged`](crate::ErrorCode::Lagged). The server can still end the
/// subscription with it if the group commits faster than the server can send; resume as
/// [`ServerError::log_index`] describes.
///
/// Dropping a `Subscription` unsubscribes, unless it has already ended.
pub struct Subscription {
    id: String,
    group: GroupId,
    consumer: Option<Uuid>,
    serving: Serving,
    queue: mpsc::UnboundedReceiver<Delivery>,
}

impl Subscription {
    /// The subscription's id on its connection, `es-meta-sub` on the wire.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The group that the subscription is in.
    pub fn group(&self) -> GroupId {
        self.group
    }

    /// The consumer that the subscription reads as, and that its acks and nacks name. `None` for
    /// a subscription to rows, from [`Connection::subscribe_rows`].
    pub fn consumer(&self) -> Option<Uuid> {
        self.consumer
    }

    /// The next event, if one has arrived. Returns at once either way; `None` means that nothing
    /// is waiting, or that the subscription has ended and every event has been taken.
    pub fn pending_event(&mut self) -> Option<Delivery> {
        self.queue.try_recv().ok()
    }

    /// Acknowledges `acked`, a [`SystemEvent`](crate::SystemEvent) or
    /// [`UserEvent`](crate::UserEvent) that this subscription delivered: it was handled.
    /// `follow_ons` are published in the same bundle, after the ack, so that they commit with it
    /// or not at all.
    ///
    /// The ack is an event in the subscription's group, on the reserved topic
    /// [`ACKS_TOPIC`](crate::ACKS_TOPIC), described on [`AckOrNack`]. A subscription to `acked`'s
    /// topic does not deliver it; a subscription to `es.acks` or to the whole group does. The ack
    /// names `acked` and the subscription's [`Subscription::consumer`], and when the server
    /// applies it, it raises the consumer's position to `acked`'s if that is higher. So acking an
    /// event out of order moves the position past the events before it. Each call publishes a new
    /// ack event, so calling it again after a lost connection, an unreadable answer or an
    /// [`ErrorCode::Internal`](crate::ErrorCode::Internal) refusal can log a second ack.
    ///
    /// A [`MetaEvent`] cannot be acknowledged, because it is not in any log. Nor can an event
    /// without a [`LogEvent::log_index`], such as a projection row or a built event: this fails
    /// with [`PublishError::NotInLog`] without publishing anything. Nor can an ack or a nack:
    /// this fails with [`PublishError::AckOfAck`] without publishing anything. A subscription to
    /// rows has no consumer to name, so acking through it fails with
    /// [`PublishError::NoConsumer`] without publishing anything.
    pub async fn ack<K: LogKind>(
        &self,
        acked: &LogEvent<K>,
        follow_ons: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        self.reply(AckOrNack::Ack, acked, follow_ons).await
    }

    /// Reports that `acked` was not handled, as [`Subscription::ack`] reports that it was. A nack
    /// names the consumer too, but does not move its position.
    pub async fn nack<K: LogKind>(
        &self,
        acked: &LogEvent<K>,
        follow_ons: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        self.reply(AckOrNack::Nack, acked, follow_ons).await
    }

    async fn reply<K: LogKind>(
        &self,
        ack_or_nack: AckOrNack,
        acked: &LogEvent<K>,
        follow_ons: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        let id = in_log(acked).ok_or(PublishError::NotInLog)?;
        if is_ack_kind(acked.kind().name()) {
            return Err(PublishError::AckOfAck);
        }
        let consumer = self.consumer.ok_or(PublishError::NoConsumer)?;
        let shared = lock(&self.serving).clone();
        shared
            .reply(self.group, consumer, ack_or_nack, id, follow_ons)
            .await
    }

    /// Calls `callback` with each event, from a task of its own, until the subscription ends.
    ///
    /// For a [`SystemEvent`](crate::SystemEvent) or [`UserEvent`](crate::UserEvent), the callback
    /// may return `Some((ack_or_nack, follow_ons))`, and the task then publishes them as
    /// [`Subscription::ack`] or [`Subscription::nack`] would, waiting for the answer before it
    /// takes the next event. For a [`MetaEvent`], for an event without a
    /// [`LogEvent::log_index`] such as a projection row, for an ack or a nack, and for any event
    /// on a subscription to rows, there is nothing to acknowledge, so only `follow_ons` are
    /// published, if there are any. `None` publishes nothing. An event that the callback returns
    /// `None` or a nack for is not delivered again on resume once a later event is acked, because
    /// the ack raises the consumer's position past it.
    ///
    /// The task owns the subscription, so nothing else can read its events. The returned
    /// [`Notifier`] completes with `Ok(())` after [`MetaEvent::End`]. It completes with `Err`
    /// ([`NotifyError`]) after the callback has seen a [`MetaEvent::Error`], if the connection is
    /// lost, if a publish fails, or if the group rejects a published bundle
    /// ([`PublishError::Rejected`]); the subscription is then dropped, which unsubscribes. If
    /// publishing what the callback returned for `End` or `Error` fails, the `Notifier` ends with
    /// [`NotifyError::Publish`] instead of `Ok(())` or [`NotifyError::Subscription`].
    /// Dropping the `Notifier` stops the task and unsubscribes. Must be called inside a tokio
    /// runtime.
    pub fn notify_to<F>(self, callback: F) -> Notifier
    where
        F: FnMut(Event) -> Option<(AckOrNack, Vec<Publishable>)> + Send + 'static,
    {
        let replier = self.replier();
        notify_loop(self, replier, callback)
    }

    /// What a notifier task needs to publish acks, nacks and follow-on events, apart from the
    /// subscription's queue.
    pub(crate) fn replier(&self) -> Replier {
        Replier {
            serving: self.serving.clone(),
            group: self.group,
            consumer: self.consumer,
        }
    }
}

/// The part of a [`Subscription`] that publishes what a [`Subscription::notify_to`] callback
/// returns.
pub(crate) struct Replier {
    serving: Serving,
    group: GroupId,
    consumer: Option<Uuid>,
}

/// Starts the task of [`Subscription::notify_to`], which reads `events` and publishes through
/// `replier`. An apprentice's subscription runs the same task over its own stream.
pub(crate) fn notify_loop<S, F>(events: S, replier: Replier, mut callback: F) -> Notifier
where
    S: Stream<Item = Delivery> + Send + 'static,
    F: FnMut(Event) -> Option<(AckOrNack, Vec<Publishable>)> + Send + 'static,
{
    let task = tokio::spawn(async move {
        let mut events = Box::pin(events);
        while let Some(delivery) = events.next().await {
            let event = delivery.map_err(NotifyError::Connection)?;
            // How the subscription ends, if this event ends it, and what can be acked.
            let (ending, acked) = match &event {
                Event::Meta(MetaEvent::End) => (Some(Ok(())), None),
                Event::Meta(MetaEvent::Error(error)) => {
                    (Some(Err(NotifyError::Subscription(error.clone()))), None)
                }
                Event::Meta(_) => (None, None),
                Event::System(e) if is_ack_kind(e.kind().as_str()) => (None, None),
                Event::System(e) => (None, in_log(e)),
                Event::User(e) => (None, in_log(e)),
            };
            match (callback(event), acked.zip(replier.consumer)) {
                (Some((ack_or_nack, follow_ons)), Some((id, consumer))) => {
                    let shared = lock(&replier.serving).clone();
                    shared
                        .reply(replier.group, consumer, ack_or_nack, id, follow_ons)
                        .await?
                        .into_result()?;
                }
                (Some((_, follow_ons)), None) if !follow_ons.is_empty() => {
                    let shared = lock(&replier.serving).clone();
                    shared
                        .send_events(replier.group, follow_ons)
                        .await?
                        .into_result()?;
                }
                _ => {}
            }
            if let Some(ending) = ending {
                return ending;
            }
        }
        // The queue ended without `End`, `Error` or a connection error, so the task that
        // drives the socket stopped without saying why.
        Err(NotifyError::Connection(ConnectionError::Closed))
    });
    Notifier { task }
}

/// The id of `event`, if it is in a log.
fn in_log<K: LogKind>(event: &LogEvent<K>) -> Option<Uuid> {
    event.log_index().map(|_| event.id())
}

impl Stream for Subscription {
    type Item = Delivery;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Delivery>> {
        self.get_mut().queue.poll_recv(cx)
    }
}

/// The task that [`Subscription::notify_to`] starts. Await it to learn how the task ended.
/// Dropping it stops the task, which drops the subscription and so unsubscribes.
#[derive(Debug)]
#[must_use = "dropping a Notifier stops its task and unsubscribes"]
pub struct Notifier {
    task: JoinHandle<Result<(), NotifyError>>,
}

/// Why a [`Notifier`]'s task ended with an error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NotifyError {
    /// The server ended the subscription with [`MetaEvent::Error`]. The callback saw it first.
    Subscription(ServerError),
    /// The connection was lost while the task waited for an event. If it is lost while a publish
    /// waits for its answer, the task ends with `Publish(PublishError::Connection(_))` instead,
    /// because that publish may have committed.
    Connection(ConnectionError),
    /// Publishing what the callback returned failed, or the group rejected it
    /// ([`PublishError::Rejected`]).
    Publish(PublishError),
}

impl From<PublishError> for NotifyError {
    fn from(error: PublishError) -> NotifyError {
        NotifyError::Publish(error)
    }
}

impl fmt::Display for NotifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NotifyError::Subscription(error) => {
                write!(f, "the server ended the subscription: {error}")
            }
            NotifyError::Connection(e) => e.fmt(f),
            NotifyError::Publish(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for NotifyError {}

impl Future for Notifier {
    type Output = Result<(), NotifyError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.task)
            .poll(cx)
            .map(|joined| match joined {
                Ok(result) => result,
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                // Only a runtime that is shutting down cancels the task while the `Notifier` lives.
                Err(_) => Err(NotifyError::Connection(ConnectionError::Closed)),
            })
    }
}

impl Drop for Notifier {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        // If the connection is gone, there is nothing to unsubscribe from.
        let _ = lock(&self.serving).commands.send(Command::Unsubscribe {
            sub: std::mem::take(&mut self.id),
        });
    }
}

impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription")
            .field("id", &self.id)
            .field("group", &self.group)
            .finish_non_exhaustive()
    }
}

/// Why [`connect`] failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectError {
    /// The instance URL does not parse, or its scheme is not `http`, `https`, `ws` or `wss`.
    InvalidUrl(String),
    /// The connection or the WebSocket handshake failed.
    Failed(String),
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectError::InvalidUrl(why) => write!(f, "invalid instance URL {why}"),
            ConnectError::Failed(why) => write!(f, "could not connect: {why}"),
        }
    }
}

impl std::error::Error for ConnectError {}

/// The connection was lost. Every subscription on it ends, and every publish waiting on it fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionError {
    /// The connection closed, or had already closed.
    Closed,
    /// The server closed the connection with this close code and reason. The server uses 1009
    /// for a message over its size limit, and 1011 when it fails.
    ClosedByServer { code: u16, reason: String },
    /// Reading or writing the socket failed.
    Failed(String),
    /// The server sent something that this crate cannot read, so this crate closed the
    /// connection.
    Protocol(String),
}

impl fmt::Display for ConnectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectionError::Closed => f.write_str("the connection is closed"),
            ConnectionError::ClosedByServer { code, reason } => {
                write!(f, "the server closed the connection ({code}): {reason}")
            }
            ConnectionError::Failed(why) => write!(f, "the connection failed: {why}"),
            ConnectionError::Protocol(why) => {
                write!(f, "the server broke the protocol: {why}")
            }
        }
    }
}

impl std::error::Error for ConnectionError {}

/// Why a publish failed. More variants can be added, so a `match` needs a catch-all arm.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PublishError {
    /// There were no events to publish.
    NoEvents,
    /// An ack or nack was asked for an event that is not in a log, such as a projection row or
    /// a built event. Nothing was published.
    NotInLog,
    /// An ack or nack was asked for an event that is itself an ack or a nack. Nothing was
    /// published. Refusing it keeps a subscriber that acks everything it receives, such as a
    /// whole-group subscriber, which also receives `es.acks`, from acking acks without end.
    AckOfAck,
    /// An ack or nack was asked of a subscription to rows, from [`Connection::subscribe_rows`],
    /// which has no consumer to name. Nothing was published.
    NoConsumer,
    /// The server answered the publish with an `error`. Nothing was committed, except after an
    /// [`ErrorCode::Internal`](crate::ErrorCode::Internal) error, which the server can send after
    /// the commit. Publishing the same events again is safe either way. Calling
    /// [`Subscription::ack`] again after an `internal` error can log a second ack, because each
    /// call makes a new ack event.
    Refused(ServerError),
    /// The server answered, but this crate cannot read the answer. The publish may have
    /// committed.
    BadReply(String),
    /// The connection was lost before the server answered. The publish may have committed.
    Connection(ConnectionError),
    /// The group rejected at least one event as it applied the entry. Only
    /// [`Published::into_result`] returns it, and [`Subscription::notify_to`] through it.
    Rejected(Published),
    /// An apprentice's window is full of events that cannot be evicted yet: unacked published
    /// events, and events that a subscription or a `LocalCursor` has not read. Nothing was published or
    /// kept. Retry after the window has drained, or raise the bound.
    #[cfg(feature = "apprentice")]
    BufferFull,
    /// An event's own `es-positions` header is not a JSON list of position entries, so an
    /// apprentice cannot add its entry to it. Nothing was published or kept.
    #[cfg(feature = "apprentice")]
    MalformedPositions(String),
    /// An apprentice's journal could not record the events, so nothing was published. The events
    /// were released.
    #[cfg(feature = "apprentice")]
    Journal(crate::apprentice::JournalError),
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PublishError::NoEvents => f.write_str("there are no events to publish"),
            PublishError::NotInLog => {
                f.write_str("only an event that is in a log can be acked or nacked")
            }
            PublishError::AckOfAck => f.write_str("an ack or a nack cannot be acked or nacked"),
            PublishError::NoConsumer => {
                f.write_str("a subscription to rows has no consumer to ack or nack as")
            }
            PublishError::Rejected(published) => match published.rejected() {
                Some(part) => write!(
                    f,
                    "the group rejected event {}: {:?}",
                    part.id, part.outcome
                ),
                None => f.write_str("the group rejected the publish"),
            },
            PublishError::Refused(error) => write!(f, "the server refused the publish: {error}"),
            PublishError::BadReply(why) => write!(f, "the server's answer is unreadable: {why}"),
            PublishError::Connection(e) => e.fmt(f),
            #[cfg(feature = "apprentice")]
            PublishError::BufferFull => {
                f.write_str("the local window is full of events that cannot be evicted yet")
            }
            #[cfg(feature = "apprentice")]
            PublishError::MalformedPositions(why) => {
                write!(f, "an event's es-positions header is malformed: {why}")
            }
            #[cfg(feature = "apprentice")]
            PublishError::Journal(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for PublishError {}

/// What a [`Connection`] or [`Subscription`] asks of the task that drives the socket.
pub(crate) enum Command {
    Publish {
        req: String,
        document: Vec<u8>,
        reply: oneshot::Sender<Result<Published, PublishError>>,
    },
    Subscribe {
        sub: String,
        document: Vec<u8>,
        deliveries: mpsc::UnboundedSender<Delivery>,
        /// How to follow a redirect.
        follow: Follow,
    },
    Unsubscribe {
        sub: String,
    },
    /// Ends a followed subscription with `why`, if its subscribe still has no answer.
    GiveUp {
        sub: String,
        why: String,
    },
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Writes what `commands` asks for to the socket, and hands each document that the server sends
/// to the publish or subscription that it is for. When the connection is lost, fails every
/// waiting publish and ends every subscription with the reason. When every [`Connection`] and
/// [`Subscription`] has been dropped, closes the socket.
///
/// It records the reason in `lost_reason` rather than holding the [`Shared`], which would keep the
/// command channel, and so the socket, open for as long as this task runs.
async fn drive(
    socket: Socket,
    mut commands: mpsc::UnboundedReceiver<Command>,
    lost_reason: Arc<OnceLock<ConnectionError>>,
) {
    let (mut sink, mut incoming) = socket.split();
    let mut router = Router::default();
    let lost = loop {
        tokio::select! {
            command = commands.recv() => {
                let Some(command) = command else {
                    let _ = sink.send(Message::Close(None)).await;
                    return;
                };
                if let Some(document) = router.register(command) {
                    if let Err(e) = sink.send(Message::Binary(document)).await {
                        break ConnectionError::Failed(e.to_string());
                    }
                }
            }
            message = incoming.next() => match message {
                None => break ConnectionError::Closed,
                Some(Err(e)) => break ConnectionError::Failed(e.to_string()),
                Some(Ok(Message::Binary(bytes))) => {
                    match router.route(&bytes) {
                        Ok(None) => {}
                        Ok(Some(Redirected { sub, location, follow, deliveries })) => {
                            tokio::spawn(follow_redirect(sub, location, follow, deliveries));
                        }
                        Err(why) => {
                            let _ = sink.send(Message::Close(None)).await;
                            break ConnectionError::Protocol(why);
                        }
                    }
                }
                Some(Ok(Message::Close(frame))) => {
                    break match frame {
                        Some(frame) => ConnectionError::ClosedByServer {
                            code: frame.code.into(),
                            reason: frame.reason.into_owned(),
                        },
                        None => ConnectionError::Closed,
                    };
                }
                // The server sends no text, and tungstenite answers pings itself.
                Some(Ok(_)) => {}
            },
        }
    };
    tracing::warn!(error = %lost, "the event-sorcerer connection was lost");
    // Before the channel closes, so that a send that fails from now on finds the reason.
    let _ = lost_reason.set(lost.clone());
    commands.close();
    while let Ok(command) = commands.try_recv() {
        router.register(command);
    }
    router.fail(&lost);
}

/// Who is waiting for which documents.
#[derive(Default)]
struct Router {
    publishes: HashMap<String, oneshot::Sender<Result<Published, PublishError>>>,
    subs: HashMap<String, Route>,
}

/// Where one subscription's documents go.
struct Route {
    deliveries: mpsc::UnboundedSender<Delivery>,
    follow: Follow,
}

/// A subscription that the server redirected, for [`follow_redirect`].
struct Redirected {
    sub: String,
    location: String,
    follow: Follow,
    deliveries: mpsc::UnboundedSender<Delivery>,
}

impl Router {
    /// Records who waits for the answer to `command`, and returns the document to send for it,
    /// if any.
    fn register(&mut self, command: Command) -> Option<Vec<u8>> {
        match command {
            Command::Publish {
                req,
                document,
                reply,
            } => {
                self.publishes.insert(req, reply);
                Some(document)
            }
            Command::Subscribe {
                sub,
                document,
                deliveries,
                follow,
            } => {
                self.subs.insert(sub, Route { deliveries, follow });
                Some(document)
            }
            // A subscription that has already ended needs no unsubscribe.
            Command::Unsubscribe { sub } => self
                .subs
                .remove(&sub)
                .map(|_| protocol::unsubscribe_document(&sub)),
            // Decided here, between routed documents, so that nothing follows the error.
            Command::GiveUp { sub, why } => {
                self.subs.get(&sub)?.follow.unanswered.as_ref()?;
                let route = self.subs.remove(&sub)?;
                let _ = route.deliveries.send(Err(ConnectionError::Failed(why)));
                Some(protocol::unsubscribe_document(&sub))
            }
        }
    }

    /// Hands one document from the server to whoever waits for it. A redirect is returned, for
    /// the caller to follow. `Err` if the document breaks the protocol. A document for a
    /// subscription that has been dropped is discarded.
    fn route(&mut self, bytes: &[u8]) -> Result<Option<Redirected>, String> {
        let doc = Document::parse(bytes)?;
        match protocol::read(&doc)? {
            Incoming::Published { req, published } => {
                if let Some(reply) = self.publishes.remove(&req) {
                    let _ = reply.send(published.map_err(PublishError::BadReply));
                }
            }
            Incoming::Refused { req, error } => {
                if let Some(reply) = self.publishes.remove(&req) {
                    let _ = reply.send(Err(PublishError::Refused(error)));
                }
            }
            Incoming::Delivery { sub, event } => {
                let ends = matches!(event, Event::Meta(MetaEvent::End | MetaEvent::Error(_)));
                if let Some(route) = self.subs.get_mut(&sub) {
                    route.follow.delivered(&event);
                    let _ = route.deliveries.send(Ok(event));
                }
                if ends {
                    self.subs.remove(&sub);
                }
            }
            // An answer that `resubscribe` waits for. The stream does not see it.
            Incoming::Subscribed { sub } => {
                if let Some(route) = self.subs.get_mut(&sub) {
                    route.follow.unanswered = None;
                }
            }
            Incoming::Redirect { sub, location } => {
                if let Some(Route { deliveries, follow }) = self.subs.remove(&sub) {
                    return Ok(Some(Redirected {
                        sub,
                        location,
                        follow,
                        deliveries,
                    }));
                }
            }
            Incoming::Ignored(why) => {
                tracing::debug!(why, "ignored a document from the server");
            }
        }
        Ok(None)
    }

    /// Fails every waiting publish, and ends every subscription, with `lost`.
    fn fail(&mut self, lost: &ConnectionError) {
        for (_, reply) in self.publishes.drain() {
            let _ = reply.send(Err(PublishError::Connection(lost.clone())));
        }
        for (_, route) in self.subs.drain() {
            let _ = route.deliveries.send(Err(lost.clone()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_socket_url_keeps_the_host_and_path_and_switches_the_scheme() {
        for (given, expected) in [
            ("http://localhost:8080", "ws://localhost:8080/ws/v1"),
            ("http://localhost:8080/", "ws://localhost:8080/ws/v1"),
            ("https://example.com/es/", "wss://example.com/es/ws/v1"),
            ("ws://h/x?y=1#z", "ws://h/x/ws/v1"),
            ("wss://h", "wss://h/ws/v1"),
        ] {
            assert_eq!(
                socket_url(given).expect(given).as_str(),
                expected,
                "{given}"
            );
        }
        for bad in ["ftp://h", "not a url"] {
            assert!(matches!(socket_url(bad), Err(ConnectError::InvalidUrl(_))));
            assert!(matches!(
                check_instance_url(bad),
                Err(ConnectError::InvalidUrl(_))
            ));
        }
        assert_eq!(check_instance_url("http://localhost:8080"), Ok(()));
    }

    #[test]
    fn a_subscription_stops_routing_after_its_end() {
        let mut router = Router::default();
        let (deliveries, mut queue) = mpsc::unbounded_channel();
        router.register(Command::Subscribe {
            sub: "s1".to_string(),
            document: Vec::new(),
            deliveries,
            follow: unfollowed(),
        });
        router.route(&control("end", "s1")).expect("routes");
        assert_eq!(queue.try_recv(), Ok(Ok(Event::Meta(MetaEvent::End))));
        assert!(router.subs.is_empty());
        // The sender is gone, so the stream ends.
        assert_eq!(
            queue.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        );
        // An unsubscribe after the end sends nothing.
        assert_eq!(
            router.register(Command::Unsubscribe {
                sub: "s1".to_string()
            }),
            None
        );
    }

    /// A [`Follow`] for a test that redirects nothing.
    fn unfollowed() -> Follow {
        Follow {
            group: Uuid::nil(),
            serving: Weak::new(),
            request: Subscribed::Rows {
                projection_type: "t".to_string(),
                read: ReadOptions::default(),
            },
            redirects: 0,
            unanswered: None,
        }
    }

    fn control(op: &str, sub: &str) -> Vec<u8> {
        let mut meta = event_sorcerer_wire::Headers::new();
        meta.push("es-meta-op", op.to_string());
        meta.push("es-meta-sub", sub.to_string());
        let mut out = Vec::new();
        event_sorcerer_wire::document::write_document(
            &mut out,
            &event_sorcerer_wire::Headers::new(),
            &meta,
            &[],
        );
        out
    }

    #[test]
    fn dropping_a_live_subscription_unsubscribes_and_late_documents_are_discarded() {
        let mut router = Router::default();
        let (deliveries, _queue) = mpsc::unbounded_channel();
        router.register(Command::Subscribe {
            sub: "s1".to_string(),
            document: Vec::new(),
            deliveries,
            follow: unfollowed(),
        });
        let unsubscribe = router
            .register(Command::Unsubscribe {
                sub: "s1".to_string(),
            })
            .expect("an unsubscribe document");
        let doc = Document::parse(&unsubscribe).expect("a document");
        assert_eq!(doc.headers.get("es-meta-op"), Some("unsubscribe"));
        assert_eq!(doc.headers.get("es-meta-sub"), Some("s1"));
        assert!(router.subs.is_empty());

        // The server may still have documents in flight for it.
        let mut event = Vec::new();
        let mut headers = event_sorcerer_wire::Headers::new();
        headers.push("es-event-kind", "k");
        headers.push("es-id", Uuid::now_v7().to_string());
        headers.push("es-topic", "t");
        let mut meta = event_sorcerer_wire::Headers::new();
        meta.push("es-meta-sub", "s1");
        event_sorcerer_wire::document::write_document(&mut event, &headers, &meta, &[]);
        assert!(matches!(router.route(&event), Ok(None)));
        assert!(matches!(router.route(&control("end", "s1")), Ok(None)));
    }

    #[test]
    fn losing_the_connection_fails_publishes_and_ends_subscriptions() {
        let mut router = Router::default();
        let (reply, answer) = oneshot::channel();
        router.register(Command::Publish {
            req: "r1".to_string(),
            document: Vec::new(),
            reply,
        });
        let (deliveries, mut queue) = mpsc::unbounded_channel();
        router.register(Command::Subscribe {
            sub: "s1".to_string(),
            document: Vec::new(),
            deliveries,
            follow: unfollowed(),
        });
        router.fail(&ConnectionError::Closed);
        assert_eq!(
            answer.blocking_recv(),
            Ok(Err(PublishError::Connection(ConnectionError::Closed)))
        );
        assert_eq!(queue.try_recv(), Ok(Err(ConnectionError::Closed)));
        assert_eq!(
            queue.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        );
    }

    #[test]
    fn a_followed_subscribe_is_given_up_only_while_it_has_no_answer() {
        let mut router = Router::default();
        let give_up = |sub: &str| Command::GiveUp {
            sub: sub.to_string(),
            why: "no answer".to_string(),
        };
        let followed = |router: &mut Router, sub: &str| {
            let (unanswered, answered) = oneshot::channel();
            let (deliveries, queue) = mpsc::unbounded_channel();
            router.register(Command::Subscribe {
                sub: sub.to_string(),
                document: Vec::new(),
                deliveries,
                follow: Follow {
                    unanswered: Some(unanswered),
                    ..unfollowed()
                },
            });
            (answered, queue)
        };

        let (mut answered, mut queue) = followed(&mut router, "s1");
        router.route(&control("caught-up", "s1")).expect("routes");
        assert_eq!(
            answered.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
        assert_eq!(router.register(give_up("s1")), None);
        assert_eq!(queue.try_recv(), Ok(Ok(Event::Meta(MetaEvent::CaughtUp))));
        assert_eq!(queue.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        // `subscribed` is an answer too, and the stream does not see it.
        let (mut answered, mut queue) = followed(&mut router, "quiet");
        router
            .route(&control("subscribed", "quiet"))
            .expect("routes");
        assert_eq!(
            answered.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
        assert_eq!(router.register(give_up("quiet")), None);
        assert_eq!(queue.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        let (_answered, mut queue) = followed(&mut router, "s2");
        assert!(router.register(give_up("s2")).is_some());
        assert_eq!(
            queue.try_recv(),
            Ok(Err(ConnectionError::Failed("no answer".to_string())))
        );
        assert_eq!(
            queue.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        );
    }

    #[test]
    fn a_redirect_resumes_after_the_last_event_delivered() {
        let serving: Serving = Arc::new(Mutex::new(Connection::unused().shared));
        let follow = Follow {
            group: Uuid::nil(),
            serving: Arc::downgrade(&serving),
            request: Subscribed::Events {
                consumer: Uuid::nil(),
                scope: Scope::Topic("t".to_string()),
                options: SubscribeOptions {
                    length: Some(3),
                    ..Default::default()
                },
            },
            redirects: 2,
            unanswered: None,
        };
        let mut router = Router::default();
        let (deliveries, mut queue) = mpsc::unbounded_channel();
        router.register(Command::Subscribe {
            sub: "s1".to_string(),
            document: Vec::new(),
            deliveries,
            follow,
        });

        let id = Uuid::now_v7().to_string();
        let event = document(
            &[("es-event-kind", "k"), ("es-id", &id), ("es-topic", "t")],
            &[
                ("es-meta-sub", "s1"),
                ("es-meta-log-index", "7"),
                ("es-meta-part", "1"),
            ],
        );
        assert!(matches!(router.route(&event), Ok(None)));
        assert!(matches!(queue.try_recv(), Ok(Ok(Event::User(_)))));

        let redirect = document(
            &[],
            &[
                ("es-meta-op", "redirect"),
                ("es-meta-sub", "s1"),
                ("location", "http://leader:8080/ws/v1"),
            ],
        );
        let Ok(Some(redirected)) = router.route(&redirect) else {
            panic!("a redirect to follow");
        };
        assert_eq!(redirected.location, "http://leader:8080/ws/v1");
        assert_eq!(redirected.follow.redirects, 0);
        let Subscribed::Events { options, .. } = redirected.follow.request else {
            panic!("an events subscribe");
        };
        assert_eq!(
            options.since,
            Some(Since {
                index: 7,
                part: Some(1)
            })
        );
        assert_eq!(options.length, Some(2));
        assert!(router.subs.is_empty());
        // The caller sees nothing of the redirect, and its stream stays open.
        assert_eq!(queue.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    }

    fn document(headers: &[(&str, &str)], meta: &[(&str, &str)]) -> Vec<u8> {
        let collect = |pairs: &[(&str, &str)]| {
            let mut out = event_sorcerer_wire::Headers::new();
            for (name, value) in pairs {
                out.push(name.to_string(), value.to_string());
            }
            out
        };
        let mut out = Vec::new();
        event_sorcerer_wire::document::write_document(
            &mut out,
            &collect(headers),
            &collect(meta),
            &[],
        );
        out
    }
}
