//! The names that the client WebSocket, `GET /ws/v1`, uses: its `es-meta-` control headers and
//! its `es-meta-op` values. `api`'s `routes::ws` module documents the protocol, and
//! `docs/adr/0012-one-multiplexed-websocket-per-client.md` records why it has this shape. Both
//! ends of the socket take the names from here.

/// Names the operation of a control document.
pub const OP: &str = "es-meta-op";
/// A subscription id, chosen by the client.
pub const SUB: &str = "es-meta-sub";
/// A publish request id, chosen by the client.
pub const REQ: &str = "es-meta-req";
/// The group that a request is for.
pub const GROUP: &str = "es-meta-group";
/// The advertised base URL of the group's leader. A response omits it when no leader, or no
/// address for the leader, is known.
pub const LEADER: &str = "es-meta-leader";
/// The advertised base URLs of the group's voting members, leader included, separated by `, `.
pub const VOTERS: &str = "es-meta-voters";
/// What a subscription is for: [`KIND_EVENTS`] or [`KIND_PROJECTIONS`]. Every subscribe carries
/// it (ADR 0017).
pub const KIND: &str = "es-meta-kind";
/// The [`KIND`] of a subscription to events: of one topic, or of every topic in the group.
pub const KIND_EVENTS: &str = "events";
/// The [`KIND`] of a subscription to the rows of the projection type that [`TOPIC`] names. It
/// needs [`TOPIC`].
pub const KIND_PROJECTIONS: &str = "projections";
/// The topic that a subscription is for. Without it, the subscription covers the whole group.
pub const TOPIC: &str = "es-meta-topic";
/// The consumer, a UUID, that a subscription to events reads as. Every [`KIND_EVENTS`]
/// subscription carries it, and the subscription starts after the consumer's position unless
/// [`SINCE`] says otherwise. A [`KIND_PROJECTIONS`] subscription does not use it.
pub const CONSUMER: &str = "es-meta-consumer";
/// Where a subscription to events starts: after this log index, at the first event ingested at
/// or after this RFC 3339 time, that far back from now for an ISO 8601 duration, or with no
/// history for `now`.
pub const SINCE: &str = "es-meta-since";
/// With [`SINCE`], starts a subscription after this part of that entry.
pub const SINCE_PART: &str = "es-meta-since-part";
/// Ends a subscription at this log index (inclusive), or at the first event ingested after this
/// RFC 3339 time.
pub const UNTIL: &str = "es-meta-until";
/// Ends a subscription after this many events.
pub const LENGTH: &str = "es-meta-length";
/// A `subscribe`'s query: the raw query string (`name=value&name=value`, percent-encoded as in a
/// URL) that the installed query language reads its own parameters from, for filtering and
/// selecting fields. It is the same string that follows `?` on `GET /topics/v1/{group}/{topic}`.
pub const QUERY: &str = "es-meta-query";
/// On a `subscribe` to events, `true` asks for an [`OP_EVENT_EXPIRED`] document for each event
/// of the subscription's topic, or group, that expires while it is open.
pub const EXPIRIES: &str = "es-meta-expiries";
/// On a `subscribe` to events, an ISO 8601 duration that asks for batched delivery: the server
/// collects events for that long, drops superseded ones, and sends the rest.
pub const INTERVAL: &str = "es-meta-interval";
/// What batched delivery does with history: [`HISTORY_COMPACTED`], the default, or
/// [`HISTORY_FULL`]. Without [`INTERVAL`] it has no effect.
pub const HISTORY: &str = "es-meta-history";
/// The [`HISTORY`] that treats the whole history as one batch.
pub const HISTORY_COMPACTED: &str = "compacted";
/// The [`HISTORY`] that sends the history as it is, and batches what follows.
pub const HISTORY_FULL: &str = "full";
/// The code of an `error` document.
pub const CODE: &str = "es-meta-code";
/// A delivered or expired event's log index, and on a `lagged` error the index to resume after.
pub const LOG_INDEX: &str = "es-meta-log-index";
/// A delivered or expired event's part within its entry, and on a `lagged` error
/// the part to resume after.
pub const PART: &str = "es-meta-part";
/// A delivered event's ingestion time, in milliseconds since the Unix epoch.
pub const INGESTED_AT: &str = "es-meta-ingested-at";
/// When a delivered event is due for eviction, in milliseconds since the Unix epoch. Absent when
/// it is never evicted.
pub const DELETE_AFTER: &str = "es-meta-delete-after";

/// Client to server: open a subscription.
pub const OP_SUBSCRIBE: &str = "subscribe";
/// Client to server: close a subscription. The server answers with [`OP_END`].
pub const OP_UNSUBSCRIBE: &str = "unsubscribe";
/// Client to server: publish a bundle.
pub const OP_PUBLISH: &str = "publish";
/// Server to client: the answer to a publish, carrying the `POST /events/v1/{group}` response.
pub const OP_PUBLISHED: &str = "published";
/// Server to client: a subscription in a read mode other than `local` has passed its check and
/// opened. It comes before anything else that the subscription delivers.
pub const OP_SUBSCRIBED: &str = "subscribed";
/// Server to client: a pass of a projection type's current rows starts.
pub const OP_CURRENT_ROWS: &str = "current-rows";
/// Server to client: the subscription's history is done, and live events follow.
pub const OP_CAUGHT_UP: &str = "caught-up";
/// Server to client: an event expired. Sent only to a subscription that set [`EXPIRIES`], and
/// never recorded.
pub const OP_EVENT_EXPIRED: &str = "event-expired";
/// Server to client: the subscription has ended, and nothing more is sent for it.
pub const OP_END: &str = "end";
/// Server to client: a request or subscription failed, and has ended.
pub const OP_ERROR: &str = "error";
/// Server to client: this member will not serve the subscription, which has ended. The client
/// subscribes again on a new connection to [`LOCATION`].
pub const OP_REDIRECT: &str = "redirect";

/// The `location` of an [`OP_REDIRECT`] document is the URL of the leader's WebSocket, such as
/// `http://host:8080/ws/v1`.
pub const LOCATION: &str = "location";
