//! Events, and the builder that makes them.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use event_sorcerer_wire as wire;
use event_sorcerer_wire::Headers;
use event_sorcerer_wire::Part;
use event_sorcerer_wire::PositionEntry;
use uuid::Uuid;

use crate::kind::LogKind;
use crate::kind::MetaKind;
use crate::kind::SystemKind;
use crate::kind::UserKind;

/// Anything that a [`Subscription`](crate::Subscription) delivers.
///
/// The kind decides the variant: one of the [`MetaKind`]s is [`Event::Meta`], one of the
/// [`SystemKind`]s is [`Event::System`], and every other kind is [`Event::User`]. That includes a
/// system kind added to the server after this crate was built, which this crate cannot tell
/// from an application's kind.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// A control document about the subscription. Not in any log.
    Meta(MetaEvent),
    /// An event of a kind that event-sorcerer defines.
    System(SystemEvent),
    /// An event of an application's own kind.
    User(UserEvent),
}

impl Event {
    /// The event's kind, as its name.
    pub fn kind(&self) -> &str {
        match self {
            Event::Meta(event) => event.kind().as_str(),
            Event::System(event) => event.kind().as_str(),
            Event::User(event) => event.kind().as_str(),
        }
    }
}

impl TryFrom<Event> for Publishable {
    /// A meta event cannot be published, so it comes back as the error.
    type Error = MetaEvent;

    fn try_from(event: Event) -> Result<Publishable, MetaEvent> {
        match event {
            Event::Meta(event) => Err(event),
            Event::System(event) => Ok(Publishable::System(event)),
            Event::User(event) => Ok(Publishable::User(event)),
        }
    }
}

/// A control document that the server sends about one subscription. It has no `es-id`, log
/// index, `es-positions` or ingestion time of its own, because it is not in any log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetaEvent {
    /// `es.subscription.caught-up`: the history is done, and live events follow. On a projection
    /// type's subscription, it also ends a pass of the current rows: drop every row that the pass
    /// did not send (see [`MetaEvent::CurrentRows`]).
    CaughtUp,
    /// `es.subscription.current-rows`: on a projection type's subscription only, a pass of the
    /// type's current rows starts, and runs to the next [`MetaEvent::CaughtUp`] unless another
    /// `CurrentRows` starts it over. Mark every row you hold as unconfirmed; each row that
    /// arrives confirms its row, and a delete removes it. On `CaughtUp`, drop the rows that are
    /// still unconfirmed. If the subscription ends before `CaughtUp`, do not drop anything.
    CurrentRows,
    /// `es.subscription.end`: the subscription reached a bound or was unsubscribed. It is the
    /// last event that the subscription delivers.
    End,
    /// `es.subscription.event-expired`: an event of the subscription's scope expired. Sent only
    /// if the subscription asked with
    /// [`SubscribeOptions::expiries`](crate::SubscribeOptions::expiries).
    ///
    /// Best-effort: it is never recorded or replayed, so a subscriber hears nothing of what
    /// expired while it was not subscribed, and can miss notices while it is. It ignores the
    /// subscription's bounds, so it can name an event that the subscription never delivered.
    EventExpired {
        /// The expired event's `es-id`.
        id: Uuid,
        /// Its topic.
        topic: String,
        /// The log index of the entry that held it.
        index: u64,
        /// Its part within that entry.
        part: u32,
    },
    /// `es.subscription.error`: the subscription failed. It is the last event that the
    /// subscription delivers.
    Error(ServerError),
}

impl MetaEvent {
    /// The event's kind.
    pub fn kind(&self) -> MetaKind {
        match self {
            MetaEvent::CaughtUp => MetaKind::CaughtUp,
            MetaEvent::CurrentRows => MetaKind::CurrentRows,
            MetaEvent::End => MetaKind::End,
            MetaEvent::EventExpired { .. } => MetaKind::EventExpired,
            MetaEvent::Error(_) => MetaKind::Error,
        }
    }
}

/// An `error` document from the server, about a subscription or a publish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerError {
    /// The `es-meta-code`.
    pub code: ErrorCode,
    /// The document's text body.
    pub message: String,
    /// On a [`ErrorCode::Lagged`] subscription, the log index of the last event delivered, or
    /// where the subscription started if none was. Subscribe again with this as
    /// [`Since::index`](crate::Since) and [`ServerError::part`] as [`Since::part`](crate::Since)
    /// to resume. `None` otherwise, and when the subscription started at the start of the log
    /// and delivered nothing.
    pub log_index: Option<u64>,
    /// The part that goes with [`ServerError::log_index`].
    pub part: Option<u32>,
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

/// The `es-meta-code` of an `error` document.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    /// The request lacked a header, or had a bad value in one.
    Malformed,
    /// The instance does not hold the group.
    UnknownGroup,
    /// The group is refused on the instance, the member is not its leader, or its raft has
    /// stopped.
    Unavailable,
    /// The bundle was refused before it was proposed.
    Rejected,
    /// The publish body is over the server's size limit.
    TooLarge,
    /// A subscribe reused an open subscription's id; both have ended. This crate chooses ids that
    /// do not repeat on one connection, so it does not expect this.
    SubInUse,
    /// An unsubscribe named no open subscription.
    UnknownSub,
    /// The subscription fell too far behind, and was dropped.
    Lagged,
    /// The subscription contradicts its topic: a subscription to events, from
    /// [`Connection::subscribe`](crate::Connection::subscribe), names a projection type, or one
    /// to rows, from [`Connection::subscribe_rows`](crate::Connection::subscribe_rows), names an
    /// event topic.
    WrongKind,
    /// The server failed.
    Internal,
    /// A code that this crate does not know.
    Other(String),
}

impl ErrorCode {
    pub(crate) fn parse(code: &str) -> ErrorCode {
        match code {
            "malformed" => ErrorCode::Malformed,
            "unknown-group" => ErrorCode::UnknownGroup,
            "unavailable" => ErrorCode::Unavailable,
            "rejected" => ErrorCode::Rejected,
            "too-large" => ErrorCode::TooLarge,
            "sub-in-use" => ErrorCode::SubInUse,
            "unknown-sub" => ErrorCode::UnknownSub,
            "lagged" => ErrorCode::Lagged,
            "wrong-kind" => ErrorCode::WrongKind,
            "internal" => ErrorCode::Internal,
            other => ErrorCode::Other(other.to_string()),
        }
    }

    /// The code as the server spells it.
    pub fn as_str(&self) -> &str {
        match self {
            ErrorCode::Malformed => "malformed",
            ErrorCode::UnknownGroup => "unknown-group",
            ErrorCode::Unavailable => "unavailable",
            ErrorCode::Rejected => "rejected",
            ErrorCode::TooLarge => "too-large",
            ErrorCode::SubInUse => "sub-in-use",
            ErrorCode::UnknownSub => "unknown-sub",
            ErrorCode::Lagged => "lagged",
            ErrorCode::WrongKind => "wrong-kind",
            ErrorCode::Internal => "internal",
            ErrorCode::Other(code) => code,
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An event of a system kind.
pub type SystemEvent = LogEvent<SystemKind>;

/// An event of an application's own kind.
pub type UserEvent = LogEvent<UserKind>;

/// An event that is, or will be, in a group's log: a [`SystemEvent`] or a [`UserEvent`].
///
/// It is either delivered by a subscription or made by an [`EventBuilder`]. A delivered event
/// carries where it sits in the log ([`LogEvent::log_index`], [`LogEvent::part`],
/// [`LogEvent::ingested_at`]) and its `es-positions`; a built one carries none of them. A row
/// that a projection type's subscription delivers has no log position either, because it is the
/// row as it stands, not an event read from the log.
///
/// Publishing a delivered event again sends all of its headers, `es-positions` and
/// `es-hop-count` included, so that a replicator can forward it under its own `es-id`.
#[derive(Clone, Debug, PartialEq)]
pub struct LogEvent<K> {
    kind: K,
    id: Uuid,
    headers: Headers<'static>,
    body: Vec<u8>,
    log: LogFields,
}

/// Where a delivered event sits in the log, from its `es-meta-` headers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct LogFields {
    pub log_index: Option<u64>,
    pub part: Option<u32>,
    pub ingested_at: Option<i64>,
    pub delete_after: Option<i64>,
}

impl<K: LogKind> LogEvent<K> {
    /// A delivered event. `headers` must hold `es-event-kind`, `es-id` and `es-topic`, and no
    /// `es-meta-` header.
    pub(crate) fn delivered(
        kind: K,
        id: Uuid,
        headers: Headers<'static>,
        body: Vec<u8>,
        log: LogFields,
    ) -> LogEvent<K> {
        LogEvent {
            kind,
            id,
            headers,
            body,
            log,
        }
    }

    /// The event with `entry` appended to its `es-positions`. Fails, rather than replace the
    /// header, if the event already has one that does not parse.
    #[cfg(feature = "apprentice")]
    pub(crate) fn with_position(
        mut self,
        entry: PositionEntry,
    ) -> Result<LogEvent<K>, crate::PublishError> {
        let mut positions: Vec<PositionEntry> = match self.headers.get(wire::ES_POSITIONS) {
            None => Vec::new(),
            Some(json) => serde_json::from_str(json)
                .map_err(|e| crate::PublishError::MalformedPositions(e.to_string()))?,
        };
        positions.push(entry);
        let json = serde_json::to_string(&positions).expect("position entries serialize");
        self.headers.set(wire::ES_POSITIONS, json);
        Ok(self)
    }

    /// The event with the header `name` set to `value`, for tests.
    #[cfg(all(test, feature = "apprentice"))]
    pub(crate) fn with_header(mut self, name: &str, value: &str) -> LogEvent<K> {
        self.headers.set(name.to_string(), value.to_string());
        self
    }

    /// The event's kind.
    pub fn kind(&self) -> &K {
        &self.kind
    }

    /// The event's `es-id`.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// The event's `es-topic`.
    pub fn topic(&self) -> &str {
        self.headers.get(wire::ES_TOPIC).unwrap_or_default()
    }

    /// The event's `es-links`: link name to linked event id. Empty when it has none.
    pub fn links(&self) -> BTreeMap<String, String> {
        self.headers
            .get(wire::ES_LINKS)
            .and_then(|links| serde_json::from_str(links).ok())
            .unwrap_or_default()
    }

    /// The event's payload.
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// Every header of the event, as it is published: `es-event-kind`, `es-id`, `es-topic`,
    /// and any others, such as `es-links`, `es-positions` or `Content-Type`. No `es-meta-`
    /// header is among them.
    pub fn headers(&self) -> &Headers<'static> {
        &self.headers
    }

    /// The event's `es-positions`, ending with its own position in the group that delivered it.
    /// `None` on a built event that has none, and on one whose `es-positions` does not parse.
    pub fn positions(&self) -> Option<Vec<PositionEntry>> {
        serde_json::from_str(self.headers.get(wire::ES_POSITIONS)?).ok()
    }

    /// The log index of the entry that holds the event. `None` on a built event and on a
    /// projection row.
    pub fn log_index(&self) -> Option<u64> {
        self.log.log_index
    }

    /// The event's part within its entry. `None` when [`LogEvent::log_index`] is.
    pub fn part(&self) -> Option<u32> {
        self.log.part
    }

    /// When the group ingested the event, in milliseconds since the Unix epoch. `None` when
    /// [`LogEvent::log_index`] is.
    pub fn ingested_at(&self) -> Option<i64> {
        self.log.ingested_at
    }

    /// When the event is due for eviction, in milliseconds since the Unix epoch. `None` when it
    /// is never evicted, and when [`LogEvent::log_index`] is `None`.
    pub fn delete_after(&self) -> Option<i64> {
        self.log.delete_after
    }
}

/// An event that a client may publish: a [`SystemEvent`] or a [`UserEvent`], never a
/// [`MetaEvent`]. Every publishing call takes these, so a meta event cannot be sent back.
#[derive(Clone, Debug, PartialEq)]
pub enum Publishable {
    /// An event of a system kind, such as a projection write.
    System(SystemEvent),
    /// An event of an application's own kind.
    User(UserEvent),
}

impl Publishable {
    /// The event's kind, as its name.
    pub fn kind(&self) -> &str {
        match self {
            Publishable::System(event) => event.kind().name(),
            Publishable::User(event) => event.kind().name(),
        }
    }

    /// The event's `es-id`.
    pub fn id(&self) -> Uuid {
        match self {
            Publishable::System(event) => event.id(),
            Publishable::User(event) => event.id(),
        }
    }

    /// The event's `es-topic`.
    pub fn topic(&self) -> &str {
        match self {
            Publishable::System(event) => event.topic(),
            Publishable::User(event) => event.topic(),
        }
    }

    /// The event with `entry` appended to its `es-positions`.
    #[cfg(feature = "apprentice")]
    pub(crate) fn with_position(
        self,
        entry: PositionEntry,
    ) -> Result<Publishable, crate::PublishError> {
        Ok(match self {
            Publishable::System(event) => Publishable::System(event.with_position(entry)?),
            Publishable::User(event) => Publishable::User(event.with_position(entry)?),
        })
    }

    /// Every header of the event, as it is published.
    #[cfg(feature = "apprentice")]
    pub fn headers(&self) -> &Headers<'static> {
        match self {
            Publishable::System(event) => &event.headers,
            Publishable::User(event) => &event.headers,
        }
    }

    /// The event's payload.
    #[cfg(feature = "apprentice")]
    pub fn body(&self) -> &[u8] {
        match self {
            Publishable::System(event) => &event.body,
            Publishable::User(event) => &event.body,
        }
    }

    /// The event that has `headers` and `body`, such as [`Publishable::headers`] and
    /// [`Publishable::body`] gave, to read a stored event back. `headers` must hold
    /// `es-event-kind`, `es-id` and `es-topic`.
    #[cfg(feature = "apprentice")]
    pub fn from_parts(headers: Headers<'static>, body: Vec<u8>) -> Result<Publishable, PartsError> {
        let required = |name: &'static str| {
            headers
                .get(name)
                .map(str::to_string)
                .ok_or(PartsError::MissingHeader(name))
        };
        let kind = required(wire::ES_EVENT_KIND)?;
        let id = required(wire::ES_ID)?;
        let id = Uuid::parse_str(&id).map_err(|_| PartsError::BadId(id))?;
        headers
            .get(wire::ES_TOPIC)
            .ok_or(PartsError::MissingHeader(wire::ES_TOPIC))?;
        let log = LogFields::default();
        Ok(match SystemKind::parse(&kind) {
            Some(system) => {
                Publishable::System(LogEvent::delivered(system, id, headers, body, log))
            }
            None => {
                let user = UserKind::new(kind).map_err(PartsError::BadKind)?;
                Publishable::User(LogEvent::delivered(user, id, headers, body, log))
            }
        })
    }

    /// The event as one part of a bundle.
    pub(crate) fn part(&self) -> Part<'_> {
        let (headers, body) = match self {
            Publishable::System(event) => (&event.headers, &event.body),
            Publishable::User(event) => (&event.headers, &event.body),
        };
        Part::new(headers.clone(), body.as_slice())
    }
}

impl From<SystemEvent> for Publishable {
    fn from(event: SystemEvent) -> Publishable {
        Publishable::System(event)
    }
}

impl From<UserEvent> for Publishable {
    fn from(event: UserEvent) -> Publishable {
        Publishable::User(event)
    }
}

/// Builds a [`LogEvent`]. Start from [`event`], [`system_event`], [`project_event`] or
/// [`delete_projection_entry`], then finish with [`EventBuilder::build`].
#[derive(Clone, Debug)]
pub struct EventBuilder<K> {
    kind: K,
    topic: String,
    id: Option<Uuid>,
    extra: Headers<'static>,
    links: BTreeMap<String, String>,
    body: Vec<u8>,
    /// `None` until [`EventBuilder::ttl`] is called; then `Some(None)` for never, or
    /// `Some(Some(duration))`.
    ttl: Option<Option<Duration>>,
}

/// [`EventBuilder::build`] was called on an event that needs an `es-ttl`, before the builder was
/// given one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissingTtl;

impl fmt::Display for MissingTtl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the event has no ttl: call `ttl(Some(duration))`, or `ttl(None)` for never")
    }
}

impl std::error::Error for MissingTtl {}

impl<K: LogKind> EventBuilder<K> {
    fn new(kind: K, topic: String) -> EventBuilder<K> {
        EventBuilder {
            kind,
            topic,
            id: None,
            extra: Headers::new(),
            links: BTreeMap::new(),
            body: Vec::new(),
            ttl: None,
        }
    }

    /// Sets the retention that the event asks for, from its ingestion, which is sent as the
    /// `es-ttl` header in ISO 8601 form. `None` asks for no retention limit ("never") and is
    /// sent as the text `null`; the group's governing TTL and the topic's TTL still apply. The
    /// server requires the header on every event, so [`EventBuilder::build`] returns
    /// [`MissingTtl`] if this was never called. A projection write needs no ttl, because it may
    /// not carry `es-ttl`, and any value given to it is ignored.
    pub fn ttl(mut self, ttl: Option<Duration>) -> EventBuilder<K> {
        self.ttl = Some(ttl);
        self
    }

    /// Sets the event's `es-id`. Without it, [`EventBuilder::build`] mints a fresh UUIDv7.
    ///
    /// The server keeps the first event that it receives with a given `es-id` and reports any
    /// later one as a duplicate, so publishing the same built event again is safe. A projection
    /// write is the exception: see [`Connection::send_events`](crate::Connection::send_events).
    ///
    /// On a builder from [`project_event`] or [`delete_projection_entry`], the `es-id` is the
    /// entity whose row the write replaces, so setting it here writes a different row.
    pub fn id(mut self, id: Uuid) -> EventBuilder<K> {
        self.id = Some(id);
        self
    }

    /// Adds an `es-links` entry: this event links to event `target` under `name`. Adding the
    /// same name again replaces its target.
    pub fn link(mut self, name: impl Into<String>, target: Uuid) -> EventBuilder<K> {
        self.links.insert(name.into(), target.to_string());
        self
    }

    /// Sets the event's payload. Without it, the payload is empty.
    pub fn body(mut self, body: impl Into<Vec<u8>>) -> EventBuilder<K> {
        self.body = body.into();
        self
    }

    /// The event. Its `es-id` is the one given to [`EventBuilder::id`], or else a fresh UUIDv7.
    ///
    /// Fails with [`MissingTtl`] if [`EventBuilder::ttl`] was never called, except on a
    /// projection write.
    pub fn build(self) -> Result<LogEvent<K>, MissingTtl> {
        let id = self.id.unwrap_or_else(Uuid::now_v7);
        let mut headers = Headers::new();
        headers.push(wire::ES_EVENT_KIND, self.kind.name().to_string());
        headers.push(wire::ES_ID, id.to_string());
        headers.push(wire::ES_TOPIC, self.topic);
        if !wire::topic::is_projection_entry(self.kind.name()) {
            let ttl = self.ttl.ok_or(MissingTtl)?;
            headers.push(wire::ES_TTL, wire::duration::format_nullable(ttl));
        }
        for (name, value) in self.extra.iter() {
            headers.push(name.to_string(), value.to_string());
        }
        if !self.links.is_empty() {
            let links = serde_json::to_string(&self.links).expect("a string map serializes");
            headers.push(wire::ES_LINKS, links);
        }
        Ok(LogEvent {
            kind: self.kind,
            id,
            headers,
            body: self.body,
            log: LogFields::default(),
        })
    }
}

/// Starts an event of an application's own kind, on `topic`.
pub fn event(kind: UserKind, topic: impl Into<String>) -> EventBuilder<UserKind> {
    EventBuilder::new(kind, topic.into())
}

/// Starts an event of a system kind, on `topic`.
///
/// Do not use it for [`SystemKind::ProjectionEntryUpserted`] or
/// [`SystemKind::ProjectionEntryDeleted`]: the server rejects those without the headers that
/// [`project_event`] and [`delete_projection_entry`] fill in, and this builder cannot add them.
pub fn system_event(kind: SystemKind, topic: impl Into<String>) -> EventBuilder<SystemKind> {
    EventBuilder::new(kind, topic.into())
}

/// Starts a `projection-entry.upserted`: it replaces the row for `entity` in projection type
/// `projection_type` with this event's headers and body.
///
/// `source_index` is the log index of the source event that the write was derived from. The
/// server ignores a write whose source index is at or below that of the row it holds, so writes
/// to one entity apply in source order whatever order they arrive in, and only the first write
/// for an entity from one source index takes effect.
pub fn project_event(
    projection_type: impl Into<String>,
    entity: Uuid,
    source_index: u64,
) -> EventBuilder<SystemKind> {
    let mut builder = system_event(SystemKind::ProjectionEntryUpserted, projection_type).id(entity);
    builder
        .extra
        .push(wire::ES_SOURCE_INDEX, source_index.to_string());
    builder
}

/// Starts a `projection-entry.deleted`: it replaces the row for `entity` in projection type
/// `projection_type` with a tombstone. `source_index` orders it as on [`project_event`], and
/// `deleted_by` is the id of the source event that triggered the delete.
pub fn delete_projection_entry(
    projection_type: impl Into<String>,
    entity: Uuid,
    source_index: u64,
    deleted_by: Uuid,
) -> EventBuilder<SystemKind> {
    let mut builder = system_event(SystemKind::ProjectionEntryDeleted, projection_type).id(entity);
    builder
        .extra
        .push(wire::ES_SOURCE_INDEX, source_index.to_string());
    builder
        .extra
        .push(wire::ES_DELETED_BY, deleted_by.to_string());
    builder
}

/// What a subscriber reports about a delivered event: [`AckOrNack::Ack`] for "handled",
/// [`AckOrNack::Nack`] for "not handled".
///
/// On the wire, either one is a [`SystemEvent`] of kind [`SystemKind::Ack`] or
/// [`SystemKind::Nack`], on the group's reserved topic [`ACKS_TOPIC`] (`es.acks`), linking to the
/// delivered event under [`ACKED_LINK`], naming the subscription's consumer in the header
/// `es-consumer`, with an empty body. Follow-on events travel in the same bundle, after it, on
/// their own topics, so that they commit with it or not at all. When the server applies an ack, it
/// raises the consumer's position to the acked event's if that is higher, so that the consumer's
/// next subscription starts after it. A nack does not move the position, and nothing redelivers
/// a nacked event.
///
/// The server accepts an ack or a nack only on `es.acks`, and nothing else there, so a
/// subscription to the acked event's topic never delivers the ack. A subscription to `es.acks`,
/// or to the whole group, does. An ack or nack cannot itself be acked
/// ([`PublishError::AckOfAck`](crate::PublishError::AckOfAck)), so a subscriber that acks
/// everything it receives does not loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AckOrNack {
    /// The event was handled.
    Ack,
    /// The event was not handled.
    Nack,
}

pub use wire::kinds::ACKED_LINK;
pub use wire::kinds::ACKS_TOPIC;

impl AckOrNack {
    /// The ack or nack event from `consumer` about the event `acked`, on [`ACKS_TOPIC`].
    pub(crate) fn event(self, consumer: Uuid, acked: Uuid) -> Publishable {
        let kind = match self {
            AckOrNack::Ack => SystemKind::Ack,
            AckOrNack::Nack => SystemKind::Nack,
        };
        let mut builder = system_event(kind, ACKS_TOPIC)
            .ttl(None)
            .link(ACKED_LINK, acked);
        builder.extra.push(wire::ES_CONSUMER, consumer.to_string());
        builder.build().expect("an ack has its ttl").into()
    }
}

/// Why [`Publishable::from_parts`] could not make an event from stored headers.
#[cfg(feature = "apprentice")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartsError {
    /// The headers lack this required header.
    MissingHeader(&'static str),
    /// The `es-id` is not a UUID.
    BadId(String),
    /// The `es-event-kind` is not a kind that a user event can have.
    BadKind(crate::kind::KindError),
}

#[cfg(feature = "apprentice")]
impl fmt::Display for PartsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PartsError::MissingHeader(name) => write!(f, "the headers have no {name}"),
            PartsError::BadId(id) => write!(f, "the es-id {id:?} is not a UUID"),
            PartsError::BadKind(error) => write!(f, "the es-event-kind is bad: {error}"),
        }
    }
}

#[cfg(feature = "apprentice")]
impl std::error::Error for PartsError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn kind(name: &str) -> UserKind {
        UserKind::new(name).expect("a user kind")
    }

    #[test]
    fn a_built_event_carries_its_headers_and_no_log_position() {
        let target = Uuid::now_v7();
        let id = Uuid::now_v7();
        let built = event(kind("order.placed"), "orders")
            .id(id)
            .link("cause", target)
            .body(b"{}".to_vec())
            .ttl(None)
            .build()
            .expect("a built event");
        assert_eq!(built.kind().as_str(), "order.placed");
        assert_eq!(built.id(), id);
        assert_eq!(built.topic(), "orders");
        assert_eq!(built.body(), b"{}");
        assert_eq!(
            built.links(),
            BTreeMap::from([("cause".to_string(), target.to_string())])
        );
        let headers: Vec<_> = built.headers().iter().map(|(name, _)| name).collect();
        assert_eq!(
            headers,
            ["es-event-kind", "es-id", "es-topic", "es-ttl", "es-links"]
        );
        assert_eq!(built.headers().get(wire::ES_TTL), Some("null"));
        assert_eq!(built.log_index(), None);
        assert_eq!(built.part(), None);
        assert_eq!(built.ingested_at(), None);
        assert_eq!(built.positions(), None);
    }

    #[test]
    fn a_built_event_asks_for_its_ttl_as_an_iso_8601_duration() {
        let built = event(kind("k"), "t")
            .ttl(Some(Duration::from_secs(90)))
            .build()
            .expect("a built event");
        assert_eq!(built.headers().get(wire::ES_TTL), Some("PT1M30S"));
    }

    #[test]
    fn an_event_whose_ttl_was_never_set_does_not_build() {
        assert_eq!(event(kind("k"), "t").build().unwrap_err(), MissingTtl);
        assert_eq!(
            system_event(SystemKind::Ack, "t").build().unwrap_err(),
            MissingTtl
        );
    }

    #[test]
    fn a_projection_write_carries_no_es_ttl() {
        let upsert = project_event("p", Uuid::now_v7(), 1)
            .ttl(Some(Duration::from_secs(1)))
            .build()
            .expect("a projection write");
        assert!(!upsert.headers().contains(wire::ES_TTL));
        let delete = delete_projection_entry("p", Uuid::now_v7(), 1, Uuid::now_v7())
            .build()
            .expect("a projection write");
        assert!(!delete.headers().contains(wire::ES_TTL));
    }

    #[test]
    fn a_built_event_without_an_id_gets_a_fresh_one() {
        let first = event(kind("k"), "t").ttl(None).build().expect("built");
        let second = event(kind("k"), "t").ttl(None).build().expect("built");
        assert_ne!(first.id(), second.id());
        assert_eq!(first.id().get_version_num(), 7);
        assert!(!first.headers().contains(wire::ES_LINKS));
    }

    #[test]
    fn projection_writes_carry_the_headers_that_gate_one_needs() {
        let entity = Uuid::now_v7();
        let upsert = project_event("widgets", entity, 7)
            .body("{}")
            .build()
            .expect("a projection write");
        assert_eq!(*upsert.kind(), SystemKind::ProjectionEntryUpserted);
        assert_eq!(upsert.id(), entity);
        assert_eq!(upsert.topic(), "widgets");
        assert_eq!(upsert.headers().get(wire::ES_SOURCE_INDEX), Some("7"));

        let cause = Uuid::now_v7();
        let delete = delete_projection_entry("widgets", entity, 9, cause)
            .build()
            .expect("a projection write");
        assert_eq!(*delete.kind(), SystemKind::ProjectionEntryDeleted);
        assert_eq!(delete.headers().get(wire::ES_SOURCE_INDEX), Some("9"));
        let cause = cause.to_string();
        assert_eq!(
            delete.headers().get(wire::ES_DELETED_BY),
            Some(cause.as_str())
        );

        for built in [upsert, delete] {
            let built = Publishable::from(built);
            let bundle = wire::Bundle::single(built.part());
            let checked = wire::validate::gate_one(&bundle, &Default::default(), &[]);
            assert!(checked.is_ok(), "{checked:?}");
        }
    }

    #[test]
    fn an_ack_links_to_the_acked_event_on_the_acks_topic_and_names_its_consumer() {
        let acked = Uuid::now_v7();
        let consumer = Uuid::now_v7();
        for (ack_or_nack, kind) in [
            (AckOrNack::Ack, SystemKind::Ack),
            (AckOrNack::Nack, SystemKind::Nack),
        ] {
            let ack = ack_or_nack.event(consumer, acked);
            assert_eq!(ack.topic(), ACKS_TOPIC);
            let consumer = consumer.to_string();
            assert_eq!(
                ack.part().headers.get(wire::ES_CONSUMER),
                Some(consumer.as_str())
            );
            let bundle = wire::Bundle::single(ack.part());
            let checked = wire::validate::gate_one(&bundle, &Default::default(), &[]);
            assert!(checked.is_ok(), "{checked:?}");
            let Publishable::System(ack) = ack else {
                panic!("an ack is a system event");
            };
            assert_eq!(*ack.kind(), kind);
            assert_eq!(
                ack.links(),
                BTreeMap::from([(ACKED_LINK.to_string(), acked.to_string())])
            );
        }
    }

    #[test]
    fn only_a_meta_event_fails_to_become_publishable() {
        let user = event(kind("k"), "t").ttl(None).build().expect("built");
        assert_eq!(
            Publishable::try_from(Event::User(user.clone())),
            Ok(Publishable::User(user))
        );
        assert_eq!(
            Publishable::try_from(Event::Meta(MetaEvent::End)),
            Err(MetaEvent::End)
        );
    }

    #[cfg(feature = "apprentice")]
    mod with_position {
        use super::*;

        fn entry(index: u64) -> PositionEntry {
            PositionEntry {
                group: Uuid::now_v7(),
                index,
                part: 0,
                topic: "orders".to_string(),
                observed_at: 1,
                group_observed_at: 1,
            }
        }

        fn built() -> LogEvent<UserKind> {
            event(kind("order.placed"), "orders")
                .ttl(None)
                .build()
                .expect("a built event")
        }

        #[test]
        fn an_event_without_positions_gets_one_entry() {
            let positioned = built().with_position(entry(0)).expect("positioned");
            assert_eq!(positioned.positions().expect("positions").len(), 1);
        }

        #[test]
        fn an_existing_entry_is_kept_and_the_new_one_follows_it() {
            let first = built().with_position(entry(0)).expect("positioned");
            let second = first.with_position(entry(1)).expect("positioned");
            let indexes: Vec<u64> = second
                .positions()
                .expect("positions")
                .iter()
                .map(|p| p.index)
                .collect();
            assert_eq!(indexes, [0, 1]);
        }

        #[test]
        fn a_malformed_header_is_an_error_and_is_not_replaced() {
            let event = built().with_header(wire::ES_POSITIONS, "not json");
            assert!(matches!(
                event.with_position(entry(0)),
                Err(crate::PublishError::MalformedPositions(_))
            ));
        }
    }
}
