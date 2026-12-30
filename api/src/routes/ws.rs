//! `GET /ws/v1`: one WebSocket per client, carrying publishes and subscriptions for every group
//! that this instance holds. See `docs/adr/0012-one-multiplexed-websocket-per-client.md`.
//!
//! # Wire format
//!
//! Each binary message is exactly one MIME document of
//! `docs/adr/0011-checkpoints-stream-as-mime-documents.md` (`event_sorcerer_wire::document`),
//! `Content-Length` included. A text message is answered with an `error` and otherwise ignored,
//! because event bodies can be arbitrary bytes. Control travels in `es-meta-` headers:
//!
//! - `es-meta-op` names the operation.
//! - `es-meta-sub` is a subscription id, and `es-meta-req` a publish request id. The client
//!   chooses both.
//! - `es-meta-group` is the group that a request is for.
//! - `es-meta-kind` says what a subscription is for: `events` or `projections` (ADR 0017).
//! - `es-meta-topic` is the topic that a subscription is for. Without it, the subscription covers
//!   the events of every topic in the group. A projection type's rows come only from a
//!   `projections` subscription that names the type.
//! - `es-meta-consumer` is the **consumer**, a UUID that the client chooses, that an `events`
//!   subscription reads as (CONTEXT.md, Consumer). A `projections` subscription does not use it.
//! - `es-meta-since`, `es-meta-until` and `es-meta-length` bound a subscription, with the values
//!   that `GET /topics/v1/{group}/{topic}` takes as `?since=`, `?until=` and `?length=`.
//!   `es-meta-since` also takes an RFC 3339 time, an ISO 8601 duration or `now`; see
//!   "Subscriptions" below.
//! - `es-meta-interval`, on an `events` subscription, is an ISO 8601 duration longer than zero
//!   that asks for batched delivery, and `es-meta-history` is `compacted`, the default, or
//!   `full`. See "Batched delivery" below.
//! - `es-meta-since-part`, which needs `es-meta-since` to be a log index, starts a subscription
//!   after that part of entry `since`, rather than after the whole entry.
//! - `es-meta-expiries`, on an `events` subscription, is `true` to ask for expiry notices, or
//!   `false`, the default. See Expiry notices below.
//! - `es-meta-query` is the subscription's query for the installed query language
//!   (`crate::query`): the raw query string that follows `?` on `GET /topics/v1/{group}/{topic}`,
//!   such as `q=%28where%3A%20%7Bstatus%3A%20%22open%22%7D%29`. The language reads its own
//!   parameters from it, so this header carries no name that belongs to one language. See
//!   "Queries" below.
//!
//! The client sends:
//!
//! - `subscribe`, with `es-meta-sub`, `es-meta-group`, `es-meta-kind`, `es-meta-consumer` when
//!   the kind is `events`, and optionally `es-meta-topic`, the bounds, and `es-read-mode`,
//!   `es-read-idle-check` and `es-read-catchup-timeout` (see "Read modes" below). A subscribe
//!   without `es-meta-kind`, with a value other than `events` or `projections` in it, with `events`
//!   and no `es-meta-consumer` or one that is not a UUID, with `projections` and no
//!   `es-meta-topic`, or with `projections` and a topic that the registry does not list and that
//!   cannot name a projection type, is `malformed`, as is one with a bad value in an `es-read-`
//!   header.
//! - `unsubscribe`, with `es-meta-sub`. The server answers with `end`.
//! - `publish`, with `es-meta-req` and `es-meta-group`. Its other headers and its body are what a
//!   `POST /events/v1/{group}` request carries: one event's `es-*` headers, or a `Content-Type`
//!   that names the bundle envelope and its boundary. The body may be at most `max_bundle_bytes`.
//!
//! The server sends:
//!
//! - `subscribed`, with `es-meta-sub`, only on a subscription whose read mode is not `local`: it
//!   has passed its check and opened. It comes before anything else for the subscription. See
//!   "Read modes" below.
//! - One document per delivered event: the envelope headers that the topic reads return, with
//!   the event's own position appended to `es-positions` and `es-hop-count` set (to `0` when the
//!   publisher set none); then `es-meta-log-index`, `es-meta-part`, `es-meta-ingested-at`,
//!   `es-meta-delete-after` (absent when the event is never evicted) and `es-meta-sub`; then the
//!   event's body.
//! - `event-expired`, to an `events` subscription that asked for it; see "Expiry notices".
//! - `published`, with `es-meta-req` and `es-meta-group`, whose `Content-Type` and body are those
//!   of the `POST /events/v1/{group}` response. It also carries `es-meta-leader` and
//!   `es-meta-voters`, the origins of the advertised base URLs of the group's leader (absent while
//!   none is known) and of its voting members, as the HTTP responses of a group's routes do
//!   (CONTEXT.md, `es-meta-` headers).
//! - `current-rows`, with `es-meta-sub`, on a projection subscription only: a pass of the current
//!   rows starts, ending at the next `caught-up` (or cut short by another `current-rows`); see
//!   below for how the client applies it.
//! - `caught-up`, with `es-meta-sub`: the history is done, and live events follow.
//! - `end`, with `es-meta-sub`: the subscription reached a bound, or the client unsubscribed.
//!   Nothing more is sent for it.
//! - `redirect`, with `es-meta-sub`, `location`, `es-meta-group`, `es-meta-leader` and
//!   `es-meta-voters`: this member will not serve the subscription, which has ended. See "Read
//!   modes" below.
//! - `error`, with `es-meta-code`, the `es-meta-sub` or `es-meta-req` that it is about (if the
//!   request carried one), and a `text/plain` message as its body. It ends that subscription or
//!   request only; the connection stays open. The codes are listed on [`Code`]. An `error` that
//!   answers a publish for a group that this instance runs also carries `es-meta-group`,
//!   `es-meta-leader` and `es-meta-voters`. Delivered events do not carry them, and neither does
//!   the 101 response that opens the connection.
//!
//! A message larger than `max_bundle_bytes` plus [`document::MAX_HEADER_BYTES`] closes the
//! connection with close code 1009, because the WebSocket layer refuses it before any document is
//! read. If the connection's publish task fails, the connection is closed with close code 1011.
//!
//! # Subscriptions
//!
//! Connecting delivers nothing; only the events of the subscriptions that a client opens are sent.
//! A subscription's cursor is a position in the group log, so it moves past events of other topics
//! too. History is read from the store a page at a time, only as fast as the socket takes it. When
//! a read returns less than a full page, the server sends `caught-up`, and from then on reads again
//! whenever `last_applied` moves in the group's openraft metrics. Which events are delivered, and
//! when, is decided by the subscription's delivery stage ([`stage`]).
//!
//! A subscription to events starts after its consumer's position: the row for `es-meta-consumer`
//! in the reserved projection type `es.consumers`, as this member has applied it, read as if it
//! had been sent as `es-meta-since` and `es-meta-since-part`. A consumer with no row starts at
//! the start of the log. `apply()` raises the row to the position of each event that the
//! consumer acks, and only ever raises it
//! (`docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md`). An `es-meta-since`
//! overrides where this one subscription starts, and does not move the stored position. `until`
//! and `length` bound the subscription as usual. Several subscriptions may share a consumer, and
//! the server does not lock it. Delivery is at least once: when the serving member has not yet
//! applied the consumer's latest acks, the subscription starts before events that the consumer
//! has already acked.
//!
//! An `es-meta-since` that is a time starts at the first event of the subscription's topic, or
//! group, that was ingested at or after it (`es-ingested-at`), and sends every event from there
//! in log order, as an `until` time ends at the first event past it. A duration is that far back
//! from this instance's clock. `now` starts after what this member has applied, so there is no
//! history.
//!
//! The first bound reached ends the subscription with `end`: `until` (a log index, inclusive, or
//! an RFC 3339 time), or `length` events delivered. A time `until` is compared with each event's
//! `es-ingested-at`, which the leader stamps before the entry commits. It ends the subscription
//! at the first event stamped after it, or at its deadline, whichever comes first. The deadline
//! is when this instance's clock passes `until` plus `until_grace` (`--ws-until-grace`).
//! At the deadline, the server reads once more, at least up to the `last_applied` of that moment,
//! sends the events stamped at or before `until`, and then sends `end`. Without the deadline, a
//! subscription on a quiet topic would wait for an event that never comes. The grace period gives
//! an event that was stamped just before `until` time to commit, and covers a leader clock that
//! runs behind this one; an event that takes longer, or a larger clock difference, can still be
//! missed. A grace of zero ends the subscription as soon as the clock passes `until`. A
//! subscription whose deadline has already passed when it starts ends right after its history,
//! with no `caught-up`. The server turns the deadline into a timer once, when the subscription
//! starts, so a change to the wall clock after that does not move it.
//!
//! A subscription that falls more than `subscription_lag_limit` events behind after `caught-up`
//! is sent `error` with code `lagged`, and is dropped. The error carries an `es-meta-log-index`
//! and `es-meta-part`: those of the last event delivered or, if none was, where the subscription
//! started (a `since` without `es-meta-since-part` gives part 4294967295, which means after the
//! whole entry). Both are absent only when the subscription started at the start of the log and
//! delivered nothing. The client resumes by subscribing with those values as `es-meta-since` and
//! `es-meta-since-part`, because the last event delivered can be partway through an entry. Lag is
//! measured only when a live read returns a full page of [`PAGE`] events, so a subscription fewer
//! than [`PAGE`] events behind is never dropped, whatever the limit. A batching subscription
//! differs; see "Batched delivery".
//!
//! # Batched delivery
//!
//! An `events` subscription with `es-meta-interval` gets its events in batches
//! (`docs/adr/0037-superseded-events-are-dropped-from-batches.md`). The server collects events for
//! the interval, counted from the first of them, drops the superseded ones, sends the rest in log
//! order, and starts again. An interval too long to add to the clock never comes due, so such a
//! batch is sent only when it is full, or at `caught-up` or `until`. A newer event with the same
//! topic, `es-event-kind` and `es-compaction-key` supersedes an older one in its batch
//! (`docs/adr/0036-publishers-name-what-supersedes-with-es-compaction-key.md`), unless the newer
//! one is due to expire before the older one. An event with no key, or an empty one, is never
//! superseded, and an event that `es-meta-query` leaves out supersedes nothing. The log keeps every
//! event. Since a dropped event always has a later one in the same batch, and a batch is sent in
//! log order, a client that resubscribes from the last position that it received loses no key.
//!
//! With `es-meta-history: compacted`, the whole history is one batch, which is sent before
//! `caught-up`. It ends at the first read that returns less than a full page. With `full`, the
//! history is sent as it is, and batching starts after `caught-up`. Without `es-meta-interval`,
//! `es-meta-history` does nothing.
//!
//! A batch holds at most 10,000 events, or about 8 MiB of headers and bodies, and a full one is
//! sent early, so a key can be sent more than once, history included. While a batch is being
//! sent, the next one is collected, so a slow subscriber gets fewer superseded events instead of
//! being dropped. Only when the next batch is full and the last is still being sent does the
//! server stop reading, and then the subscription is dropped with `lagged` if it is more than
//! `subscription_lag_limit` events behind after `caught-up`.
//!
//! `es-meta-length` counts the events sent. A subscription that reaches `until` sends the batch
//! that it holds before `end`. `unsubscribe` discards it. An event that expires while it is held
//! is still sent, and a notice of its expiry follows it.
//!
//! # Expiry notices
//!
//! An `events` subscription with `es-meta-expiries: true` is also told when an event of its
//! topic, or of any topic in the group, expires. Each expired event is one document:
//! `es-meta-op: event-expired`, `es-meta-sub`, the event's `es-id` and `es-topic`, and
//! `es-meta-log-index` and `es-meta-part`, the event's own position. It is sent when a TTL chunk
//! expires an event, whether the chunk leaves a tombstone or, on a topic whose `tombstoneTtl` is
//! `PT0S`, deletes the event. Removing an old tombstone later sends nothing.
//!
//! The notice is best-effort and is never recorded
//! (`docs/adr/0034-event-expiry-notices-are-ephemeral.md`). Each member tells its own
//! subscribers when it applies the chunk, so a member that is behind tells them late. A
//! subscriber hears nothing of what expired while it had no subscription open, nor of the chunks
//! that its member skipped by installing a checkpoint, nor of batches that the feed dropped
//! because the subscription fell more than `EXPIRY_FEED_CAPACITY` batches behind.
//!
//! A notice ignores `es-meta-query`, because the event's headers and body are gone. It also
//! ignores `since`, `until` and `length`: a notice can be about any position, including an event
//! that the subscription never sent, and it does not count against `es-meta-length`. None is sent
//! once the subscription has ended.
//!
//! # Projection types
//!
//! A `subscribe` with `es-meta-kind: projections` sets up a subscription to the rows of the
//! projection type that `es-meta-topic` names (ADR 0010 decision 3), which may be `es.consumers`.
//! It takes no bounds: `since`, `since-part`, `until` or `length` on it is `malformed`, and so is
//! `es-meta-expiries`, `es-meta-interval` or `es-meta-history`. The server attaches the
//! subscription to the group's live feed of applied projection writes first, then sends
//! `current-rows`, then the current rows in `es-id` order, a page at a time. After each page it
//! sends the writes that the feed holds for rows already sent, and drops those for rows still to
//! come, which a later page reads. Then it sends `caught-up`, then each write as it is applied. A
//! row or an upsert is sent as a document shaped like the `projection-entry.upserted` that wrote it
//! (`topics::upserted_part`), and a delete as `es-id`, `es-topic`, `es-event-kind:
//! projection-entry.deleted`, `es-source-index` and `es-deleted-by` with no body; each carries
//! `es-meta-sub`. Documents for a bypassed write also carry `es-consensus: bypass`
//! (`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`). For a row or an upsert it
//! is one of the stored headers; for a delete it is added as its own header. The leader announces a
//! bypassed write after it stores it, and each follower announces it after storing the leader's
//! push. A row can arrive more than once, from the current rows and from the feed. The client
//! applies each document in the order it arrives, and skips an upsert whose `es-source-index` is
//! lower than that of the row it holds; a write of equal index is applied. The registry type,
//! `es.topics`, works the same way: each `topic.created`, `topic.changed` and topic auto-create is
//! sent as an upsert of the topic's row, at the index of the entry that made it, so two such writes
//! in one entry share an index.
//!
//! The documents from a `current-rows` to the next `caught-up` replace the client's copy, by mark
//! and sweep. On `current-rows`, the client marks every row it holds as unconfirmed, but keeps
//! them. Every upsert confirms its row, including one that the client skips because its
//! `es-source-index` is lower; a delete removes its row. On `caught-up`, the client drops every row
//! that is still unconfirmed. A second `current-rows` before `caught-up` marks every row again,
//! because the server has started the current rows over. A row that the server never sends again,
//! such as one deleted while the subscriber was behind, or one whose delete the server dropped
//! because it came before that row's page, stays unconfirmed and is dropped. If an `error` or `end`
//! arrives before `caught-up`, the pass is abandoned: the client must not sweep, and a new
//! subscription's `current-rows` marks every row again.
//!
//! A delete leaves a tombstone in the type's table, which keeps the delete's `es-source-index`,
//! so the server refuses a stale upsert that arrives after it. The current rows leave tombstones
//! out, so a subscriber hears of a delete from the feed, or else from the row's absence from the
//! next current rows. A delete is sent even for an entity that the subscriber never received,
//! because a delete of an id with no row leaves a tombstone too. A type whose tombstone TTL is
//! `PT0S` keeps no tombstones: a delete that wins the guard removes the row, and is sent all the
//! same.
//!
//! A row that passes its type's TTL becomes a tombstone when a projection TTL chunk runs, or is
//! deleted when the type keeps no tombstones. Either way it is sent as an ordinary delete, with
//! the row's own `es-source-index` and `es-deleted-by` set to `bundle::ES_TTL_TIME_CHECK`
//! (ADR 0018, ADR 0023). A tombstone that passes the type's tombstone TTL is deleted and not
//! sent, because a subscriber never holds tombstones.
//!
//! A subscriber that misses a delete because the feed overflowed, whether the delete came from a
//! projector or from expiry, is sent the current rows again, and drops the deleted row then,
//! because that row is not among the current rows.
//!
//! A `projections` subscribe sets up a row subscription even when the member does not know the
//! type yet (it has not applied the type's `topic.created`, or no one has created the type). It
//! sends `current-rows`, no rows, then `caught-up`, then the type's writes once they apply (ADR
//! 0017). In a group whose first application entry did not declare the topic registry, no
//! projection type can ever be created, so such a subscription sends `current-rows`,
//! `caught-up`, and then nothing, and never ends by itself.
//!
//! The feed carries the group's projection writes of every type. The server reads it after each
//! page of current rows, and then as writes arrive. A subscription that falls more than
//! `PROJECTION_FEED_CAPACITY` of them behind between two of those reads, or whose member
//! installs a checkpoint, is sent `current-rows`, the current rows again, then `caught-up` again.
//! If that happens while the current rows are being sent, the `caught-up` of the pass that was
//! cut short is never sent. There is no upsert history to replay instead (ADR 0010 decision 2).
//!
//! A `subscribe` that reuses the id of a subscription still open ends both, with one `error` of
//! code `sub-in-use`, so that an `error` always ends what it names.
//!
//! Each connection submits its publishes one at a time, in the order that they arrive, on a task
//! of its own, so a slow commit does not hold up deliveries. Publishes on one connection therefore
//! commit in the order sent. A client that needs more throughput can bundle events into one
//! publish, open another connection, or use `POST /events/v1/{group}`, which runs requests in
//! parallel. There is no ordering between connections, nor between `POST` requests.
//!
//! # Queries
//!
//! A `subscribe` may carry `es-meta-query`. The server compiles it once, when the `subscribe`
//! arrives, and a query that the language refuses ends the request with an `error` of code
//! `rejected` before any entry is evaluated. The query then applies to the subscription's history
//! and to its live stream.
//!
//! - **Events.** An event that the filter does not match is not sent. Reading moves past it,
//!   so it is not read again, and it does not count against `es-meta-length`. The position that a
//!   `lagged` error gives for resubscribing is the last event that was sent, so a resubscribe
//!   reads the skipped events again and filters them again. A selection replaces the
//!   body of each event that is sent with JSON, and its `Content-Type` with `application/json`.
//! - **Projection types.** The filter is compared before and after each write, as `vision.md`
//!   describes (Subscribing to a projection type, "A filter on a projection subscription is
//!   compared before and after each write"): a new row that matches is sent as
//!   `projection-entry.upserted`; a new row that does not match, whose old row the subscriber
//!   has in view, is sent as `projection-entry.left-view`, which has the `es-id`, `es-topic`,
//!   `es-event-kind` and `es-source-index` of the write and no body; a delete is sent only if
//!   the old row was in view. The live feed carries the new row and not the old one, so the
//!   subscription tracks the old row itself: the ids of the rows that it sent as upserts and has
//!   not since sent as `left-view` or `deleted`. A pass of current rows that starts again (see
//!   above) starts that set again too. The filter applies to the current rows as well.
//! - **Warnings.** Each document that carries an entry has an `es-query-warning` header for each
//!   distinct warning from evaluating it. An event that the filter does not match has no document
//!   to carry its warnings, so they are not reported.
//!
//! # Read modes
//!
//! A `subscribe` may carry `es-read-mode`: `local` (the default), `near-linear-redirect`,
//! `linear-redirect` or `linear-catchup` (`event_sorcerer_wire::read::ReadMode`,
//! `docs/adr/0033-es-read-mode-covers-subscriptions-and-keeps-confirming.md`). In every mode but
//! `local`, the member checks the leader, and waits to catch up, before it reads anything for the
//! subscription, on a task of its own, so that the connection's other work goes on. The check and
//! the wait take at most `es-read-catchup-timeout` (`PT1S` to `PT120S`, `PT5S` by default). A
//! follower has two exceptions: in `linear-redirect` it redirects at once, and in
//! `near-linear-redirect` it redirects rather than wait when it is behind. A follower that knows
//! of no other member that leads cannot redirect, and gives an `error`.
//!
//! A subscription that opens after its check is sent `subscribed` at once, before any event,
//! row, `caught-up` or `end`. A client can then tell a member that is serving it from one that
//! says nothing, even when nothing matches its query for a long time. One that does not open is
//! sent only its `redirect` or `error`, or `end` if the client unsubscribes while it is still
//! pending. A `local` subscription is never sent `subscribed`.
//!
//! It repeats the check whenever the subscription has been silent for `es-read-idle-check`
//! (`PT1S` to `PT120S`, `PT30S` by default). The subscriptions of a group share a successful
//! check that started during their silence and less than that long ago, so that many quiet
//! topics do not each contact the quorum, while a member that was cut off is noticed within
//! about that time. Any event or expiry notice that is sent ends a silence. For a projection
//! subscription, only a live write through consensus does: a cut-off member can still send
//! bypassed writes and current rows.
//!
//! A check that does not pass ends the subscription with a `redirect` or with an `error`. The
//! `location` of a `redirect` document is the URL of the leader's WebSocket, such as
//! `http://host:8080/ws/v1`; the client opens a new connection there and subscribes again, from
//! the last event that it received. An `error` of code `unavailable` carries `es-meta-group`,
//! `es-meta-leader` and `es-meta-voters`.
//!
//! When the leader check fails, because no leader is known or no quorum answers,
//! `linear-catchup` gives the `error`. The two redirect modes give the `redirect` if another
//! member is known to lead, and otherwise the `error`. A follower also gives the `redirect`
//! when it can in `linear-redirect`, and in `near-linear-redirect` when it is behind. A member
//! that waits and does not catch up in time gives the `error`.
//!
//! These modes promise linearizability for writes through consensus only. A follower can lack a
//! bypassed row in any mode.
//!
//! # Wrong kind
//!
//! A subscription whose stated kind contradicts its topic ends with an `error` of code
//! `wrong-kind`: an `events` subscription to a projection type, or a `projections` subscription
//! to an event topic. A `subscribe` is refused that way when the member's registry already lists
//! the topic as the other kind; a topic that the registry does not list contradicts neither kind.
//! An open subscription ends that way when the member applies a registry write that makes its
//! topic the other kind, such as a `topic.created`, or a topic auto-create when an event is
//! published to a topic that the registry does not list.
//!
//! Each connection attaches to the live feed of each group that it has topic subscriptions in,
//! and passes each registry write on it to those subscriptions; each checks the write against
//! its own topic and kind. A checkpoint install, a connection that falls more than
//! `PROJECTION_FEED_CAPACITY` writes behind the feed, or a registry write that cannot be read,
//! can hide registry writes, so after any of them every topic subscription of the group looks
//! its topic up in the registry again.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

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
use event_sorcerer_sdk::bundle::read::ReadMode;
use event_sorcerer_sdk::bundle::read::ReadOptions;
use event_sorcerer_sdk::bundle::socket::CODE;
use event_sorcerer_sdk::bundle::socket::CONSUMER;
use event_sorcerer_sdk::bundle::socket::DELETE_AFTER;
use event_sorcerer_sdk::bundle::socket::EXPIRIES;
use event_sorcerer_sdk::bundle::socket::GROUP;
use event_sorcerer_sdk::bundle::socket::HISTORY;
use event_sorcerer_sdk::bundle::socket::HISTORY_COMPACTED;
use event_sorcerer_sdk::bundle::socket::HISTORY_FULL;
use event_sorcerer_sdk::bundle::socket::INGESTED_AT;
use event_sorcerer_sdk::bundle::socket::INTERVAL;
use event_sorcerer_sdk::bundle::socket::KIND;
use event_sorcerer_sdk::bundle::socket::KIND_EVENTS;
use event_sorcerer_sdk::bundle::socket::KIND_PROJECTIONS;
use event_sorcerer_sdk::bundle::socket::LENGTH;
use event_sorcerer_sdk::bundle::socket::LOCATION;
use event_sorcerer_sdk::bundle::socket::LOG_INDEX;
use event_sorcerer_sdk::bundle::socket::OP;
use event_sorcerer_sdk::bundle::socket::OP_CAUGHT_UP;
use event_sorcerer_sdk::bundle::socket::OP_CURRENT_ROWS;
use event_sorcerer_sdk::bundle::socket::OP_END;
use event_sorcerer_sdk::bundle::socket::OP_ERROR;
use event_sorcerer_sdk::bundle::socket::OP_EVENT_EXPIRED;
use event_sorcerer_sdk::bundle::socket::OP_PUBLISH;
use event_sorcerer_sdk::bundle::socket::OP_PUBLISHED;
use event_sorcerer_sdk::bundle::socket::OP_REDIRECT;
use event_sorcerer_sdk::bundle::socket::OP_SUBSCRIBE;
use event_sorcerer_sdk::bundle::socket::OP_SUBSCRIBED;
use event_sorcerer_sdk::bundle::socket::OP_UNSUBSCRIBE;
use event_sorcerer_sdk::bundle::socket::PART;
use event_sorcerer_sdk::bundle::socket::QUERY;
use event_sorcerer_sdk::bundle::socket::REQ;
use event_sorcerer_sdk::bundle::socket::SINCE;
use event_sorcerer_sdk::bundle::socket::SINCE_PART;
use event_sorcerer_sdk::bundle::socket::SUB;
use event_sorcerer_sdk::bundle::socket::TOPIC;
use event_sorcerer_sdk::bundle::socket::UNTIL;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::storage::event_store::end_of;
use event_sorcerer_sdk::storage::event_store::Position;
use event_sorcerer_sdk::storage::event_store::Until;
use event_sorcerer_sdk::storage::projection::mark_bypassed;
use event_sorcerer_sdk::storage::projection::ProjectionRow;
use event_sorcerer_sdk::storage::projection::ProjectionWrite;
use event_sorcerer_sdk::storage::registry;
use event_sorcerer_sdk::storage::registry::TopicEntry;
use event_sorcerer_sdk::storage::ExpiredEvent;
use event_sorcerer_sdk::storage::StoredEvent;
use event_sorcerer_sdk::topic::ConsumerPosition;
use event_sorcerer_sdk::topic::ProjectionType;
use event_sorcerer_sdk::topic::PROJECTION_ENTRY_DELETED;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::EventSorcererNode;
use event_sorcerer_sdk::ReadRefusal;
use futures::stream::SplitSink;
use futures::stream::SplitStream;
use futures::SinkExt;
use futures::StreamExt;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::error::TryRecvError;
use tokio::sync::mpsc;
use tokio::sync::Notify;
use tokio::task::AbortHandle;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::admin;
use super::events;
use super::topics;
use super::EventKindAllowList;
use super::Groups;
use crate::query::refine;
use crate::query::CompiledQuery;
use crate::query::QueryLanguage;
use crate::query::Refined;
use crate::query::Warnings;

mod stage;

use stage::DeliveryStage;
use stage::History;

/// The default for `subscription_lag_limit`: how many events a live subscription may fall behind
/// before it is dropped with `lagged`.
pub const DEFAULT_SUBSCRIPTION_LAG_LIMIT: u64 = 10_000;

/// The default for `--ws-until-grace` (`PT5S`): how long past a time `until` a subscription waits
/// for an event stamped after it before it ends anyway.
pub const DEFAULT_WS_UNTIL_GRACE: Duration = Duration::from_secs(5);

/// The `es-event-kind` of a document that tells a filtered projection subscriber that a row it
/// holds no longer matches. Delivery-only: the server makes it for each subscriber it applies to,
/// it is never written to the log, and `apply()` never sees it.
pub const PROJECTION_ENTRY_LEFT_VIEW: &str = "projection-entry.left-view";

/// Events, or rows, per store read for one subscription.
const PAGE: u64 = 64;

/// Pages that one step of a batching subscription reads into its batch. It is more than the one
/// page that a step sends, so that the next batch is collected while this one is being sent.
const COLLECT_PAGES: usize = 16;

/// Publishes that may wait for the connection's publish task before the connection stops reading.
const PUBLISH_QUEUE: usize = 16;

/// How long a connection that the server closes waits for the client's close frame.
const CLOSE_GRACE: Duration = Duration::from_secs(1);

/// The `es-meta-code` values of an `error` document.
#[derive(Clone, Copy)]
enum Code {
    /// The message is not a document, is a text message, lacks a required header, or has a bad
    /// value in one.
    Malformed,
    /// This instance does not hold the group.
    UnknownGroup,
    /// The group is refused on this instance, this member is not its leader, the group's raft
    /// has stopped, or a read mode other than `local` could not be satisfied.
    Unavailable,
    /// The bundle was refused before it was proposed, as `POST /events/v1/{group}` answers 400.
    Rejected,
    /// The publish body is over `max_bundle_bytes`.
    TooLarge,
    /// A `subscribe` reused an open subscription's id; both have ended.
    SubInUse,
    /// An `unsubscribe` named no open subscription.
    UnknownSub,
    /// The subscription fell more than `subscription_lag_limit` events behind.
    Lagged,
    /// The subscription's `es-meta-kind` contradicts its topic: `events` for a projection type,
    /// or `projections` for an event topic.
    WrongKind,
    /// The server failed.
    Internal,
}

impl Code {
    fn as_str(self) -> &'static str {
        match self {
            Code::Malformed => "malformed",
            Code::UnknownGroup => "unknown-group",
            Code::Unavailable => "unavailable",
            Code::Rejected => "rejected",
            Code::TooLarge => "too-large",
            Code::SubInUse => "sub-in-use",
            Code::UnknownSub => "unknown-sub",
            Code::Lagged => "lagged",
            Code::WrongKind => "wrong-kind",
            Code::Internal => "internal",
        }
    }
}

/// The subscription or publish request that an `error` is about.
#[derive(Clone, Copy)]
enum About<'a> {
    Sub(&'a str),
    Req(&'a str),
}

/// The code for an error status from a route's shared function or from [`Groups::node`].
fn code_for(status: StatusCode) -> Code {
    match status {
        StatusCode::NOT_FOUND => Code::UnknownGroup,
        StatusCode::BAD_REQUEST => Code::Rejected,
        StatusCode::SERVICE_UNAVAILABLE => Code::Unavailable,
        _ => Code::Internal,
    }
}

#[derive(Clone)]
struct Settings {
    query_language: Arc<dyn QueryLanguage>,
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<Arc<EventKindAllowList>>,
    lag_limit: u64,
    until_grace: Duration,
}

pub fn router(
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<Arc<EventKindAllowList>>,
    subscription_lag_limit: u64,
    until_grace: Duration,
    query_language: Arc<dyn QueryLanguage>,
) -> Router<Groups> {
    let settings = Settings {
        query_language,
        max_bundle_bytes,
        event_kinds,
        lag_limit: subscription_lag_limit,
        until_grace,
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
    // wait here than the publishes that were queued, in flight, or being queued when the loop last
    // read input.
    let (reply_tx, mut replies) = mpsc::unbounded_channel();
    // Unbounded, but each subscription has at most one check running.
    let (check_tx, mut checks) = mpsc::unbounded_channel();
    let mut connection = Connection {
        publisher: tokio::spawn(publish_in_order(
            publish_rx,
            reply_tx,
            settings.event_kinds.clone(),
        )),
        groups,
        settings,
        pending: Vec::new(),
        subs: Vec::new(),
        row_subs: Vec::new(),
        check_tx,
        next_check: 0,
        turn: 0,
        applied: Arc::new(Notify::new()),
        watchers: BTreeMap::new(),
        feeds: BTreeMap::new(),
    };
    loop {
        let wake_at = connection.wake_at();
        let has_work = connection.has_work();
        let applied = connection.applied.clone();
        let out = tokio::select! {
            biased;
            reply = replies.recv() => match reply {
                Some(reply) => vec![reply],
                None => {
                    tracing::error!("the connection's publish task has stopped");
                    close(&mut sink, &mut incoming, close_code::ERROR, "the server failed").await;
                    break;
                }
            },
            message = incoming.next() => match message {
                Some(Ok(Message::Close(_))) | None => break,
                Some(Err(e)) => {
                    tracing::debug!(error = %e, "WebSocket read failed");
                    if is_too_large(e) {
                        close(
                            &mut sink,
                            &mut incoming,
                            close_code::SIZE,
                            "the message is over the size limit",
                        )
                        .await;
                    }
                    break;
                }
                Some(Ok(message)) => connection.receive(message, &publish_tx).await,
            },
            // The connection holds a sender, so the channel does not close.
            Some(checked) = checks.recv() => connection.checked(checked).await,
            () = applied.notified() => Vec::new(),
            () = tokio::time::sleep_until(wake_at.unwrap_or_else(Instant::now)),
                if wake_at.is_some() => {
                    connection.wake(Instant::now());
                    Vec::new()
                }
            out = connection.step(), if has_work => out,
        };
        for document in out {
            if sink.send(Message::Binary(document)).await.is_err() {
                return;
            }
        }
    }
}

/// Sends a close frame, then discards input until the client's close frame arrives or
/// [`CLOSE_GRACE`] passes. Dropping the socket with input unread can make the OS reset the
/// connection, and the reset can lose the close frame. After a read error the stream yields
/// nothing more, so the wait then lasts the whole grace period.
async fn close(
    sink: &mut SplitSink<WebSocket, Message>,
    incoming: &mut SplitStream<WebSocket>,
    code: u16,
    reason: &'static str,
) {
    let frame = CloseFrame {
        code,
        reason: reason.into(),
    };
    if sink.send(Message::Close(Some(frame))).await.is_err() {
        return;
    }
    let _ = tokio::time::timeout(CLOSE_GRACE, async {
        while let Some(message) = incoming.next().await {
            if matches!(message, Ok(Message::Close(_))) {
                return;
            }
        }
        std::future::pending::<()>().await;
    })
    .await;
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
    /// The subscribes whose read mode has not let this member serve them yet.
    pending: Vec<PendingSubscribe>,
    subs: Vec<Subscription>,
    row_subs: Vec<RowSubscription>,
    /// Where each read-mode check sends its result.
    check_tx: mpsc::UnboundedSender<Checked>,
    /// The token of the next read-mode check.
    next_check: u64,
    /// Where [`Self::step`] starts looking for a subscription with work, so that each gets a turn.
    /// It counts [`Self::subs`] first, then [`Self::row_subs`].
    turn: usize,
    /// Notified when `last_applied` moves in any watched group, or when a watched group's live
    /// feed of projection writes receives a write.
    applied: Arc<Notify>,
    /// One task per group that a subscription has named, forwarding `last_applied` changes and
    /// projection writes to [`Self::applied`].
    watchers: BTreeMap<GroupId, JoinHandle<()>>,
    /// The live feed of each group that a topic subscription is in, from which
    /// [`Self::pass_registry_writes`] passes registry writes to the group's topic subscriptions.
    feeds: BTreeMap<GroupId, broadcast::Receiver<Arc<ProjectionWrite>>>,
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

/// A `subscribe` that has been read and found well formed, apart from what depends on the store.
struct SubscribeRequest {
    id: String,
    doc: Document,
    kind: Kind,
    node: Arc<EventSorcererNode>,
    query: Option<Arc<dyn CompiledQuery>>,
    read: ReadOptions,
}

/// A subscribe that waits for its read mode's first check.
struct PendingSubscribe {
    request: SubscribeRequest,
    check: CheckTask,
}

/// The result of a read-mode check: when the leader check that it used started, or why the
/// member will not serve.
struct Checked {
    token: u64,
    outcome: Result<Instant, ReadRefusal>,
}

/// A read-mode check running on a task of its own, which stops when this is dropped.
struct CheckTask {
    /// Tells this check's [`Checked`] apart from that of an earlier subscription with the same id.
    token: u64,
    task: AbortHandle,
}

impl Drop for CheckTask {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn spawn_check(
    results: &mpsc::UnboundedSender<Checked>,
    next_token: &mut u64,
    check: impl std::future::Future<Output = Result<Instant, ReadRefusal>> + Send + 'static,
) -> CheckTask {
    let token = *next_token;
    *next_token += 1;
    let results = results.clone();
    let task = tokio::spawn(async move {
        let outcome = check.await;
        // Fails only when the connection is gone.
        let _ = results.send(Checked { token, outcome });
    })
    .abort_handle();
    CheckTask { token, task }
}

/// What an open subscription in a read mode other than `local` keeps, to repeat its check.
struct ReadWatch {
    options: ReadOptions,
    /// When the last leader check that passed started.
    confirmed: Instant,
    /// When a document that ends a silence was last sent for the subscription; see "Read
    /// modes" in the module doc.
    sent: Instant,
    /// The idle check that is running, if one is.
    check: Option<CheckTask>,
}

impl ReadWatch {
    fn new(options: ReadOptions, confirmed: Instant) -> Self {
        ReadWatch {
            options,
            confirmed,
            sent: Instant::now(),
            check: None,
        }
    }

    /// When the current silence began, or the last check that passed started, if later.
    fn silent_since(&self) -> Instant {
        self.confirmed.max(self.sent)
    }

    /// When the next idle check is due, unless one is running.
    fn due(&self) -> Option<Instant> {
        self.check
            .is_none()
            .then(|| self.silent_since() + self.options.idle_check)
    }

    /// Takes the result of the check `token`, if that is the one running here. Returns why the
    /// subscription has to end, if that check did not pass.
    fn settle(
        &mut self,
        token: u64,
        outcome: &Result<Instant, ReadRefusal>,
    ) -> Option<ReadRefusal> {
        self.check.as_ref().filter(|check| check.token == token)?;
        self.check = None;
        match outcome {
            Ok(confirmed) => {
                self.confirmed = *confirmed;
                None
            }
            Err(refusal) => Some(refusal.clone()),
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
                Code::Malformed,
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
                    Code::Malformed,
                    None,
                    &format!("the message is not one MIME document: {e}"),
                )]
            }
        };
        let op = doc.headers.get(OP).map(str::to_string);
        let result = match op.as_deref() {
            Some(OP_SUBSCRIBE) => self.subscribe(doc).await,
            Some(OP_UNSUBSCRIBE) => self.unsubscribe(&doc),
            Some(OP_PUBLISH) => self.publish(&doc, publish_tx).await,
            Some(other) => Err(error_document(
                Code::Malformed,
                None,
                &format!("unknown {OP} {other:?}"),
            )),
            None => Err(error_document(
                Code::Malformed,
                None,
                &format!("the document has no {OP}"),
            )),
        };
        result.unwrap_or_else(|error| vec![error])
    }

    async fn subscribe(&mut self, doc: Document) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        let id = required(&doc, SUB, None)?;
        let about = Some(About::Sub(id));
        if self.remove_sub(id) {
            return Err(error_document(
                Code::SubInUse,
                about,
                &format!("subscription {id:?} was already open; both have ended"),
            ));
        }
        let value = required(&doc, KIND, about)?;
        let kind = Kind::parse(value).ok_or_else(|| {
            error_document(
                Code::Malformed,
                about,
                &format!(
                    "{KIND} {value:?} is neither {:?} nor {:?}",
                    Kind::Events.as_str(),
                    Kind::Projections.as_str(),
                ),
            )
        })?;
        let node = self.node(&doc, about)?;
        let query = self.build_query(&doc, about)?;
        if kind == Kind::Projections && !doc.headers.contains(TOPIC) {
            return Err(error_document(
                Code::Malformed,
                about,
                &format!("{KIND} projections needs {TOPIC}"),
            ));
        }
        let read = ReadOptions::parse(
            doc.headers.get(bundle::ES_READ_MODE),
            doc.headers.get(bundle::ES_READ_IDLE_CHECK),
            doc.headers.get(bundle::ES_READ_CATCHUP_TIMEOUT),
        )
        .map_err(|e| error_document(Code::Malformed, about, &e))?;
        let request = SubscribeRequest {
            id: id.to_string(),
            doc,
            kind,
            node,
            query,
            read,
        };
        if read.mode == ReadMode::Local {
            return self.open(request, None).await;
        }
        let node = request.node.clone();
        let started = Instant::now();
        let check = spawn_check(&self.check_tx, &mut self.next_check, async move {
            node.prepare_read(read.mode, read.catchup_timeout)
                .await
                .map(|()| started)
        });
        self.pending.push(PendingSubscribe { request, check });
        Ok(Vec::new())
    }

    /// Opens a subscription that this member may serve. Everything that a subscribe reads from
    /// the store, it reads from here on.
    async fn open(
        &mut self,
        request: SubscribeRequest,
        read: Option<ReadWatch>,
    ) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        let SubscribeRequest {
            id,
            doc,
            kind,
            node,
            query,
            read: _,
        } = request;
        let (id, doc) = (id.as_str(), &doc);
        let about = Some(About::Sub(id));
        let Some(topic) = doc.headers.get(TOPIC) else {
            return self
                .subscribe_to_events(doc, id, node, None, query, read)
                .await;
        };
        // Attached before the lookup, so that a registry write that the lookup misses is still
        // passed to the subscription.
        self.attach_feed(&node);
        let entry = node.lookup_topic(topic).await.map_err(|e| {
            tracing::warn!(
                subscription = id,
                group = %node.group_id,
                topic,
                error = %e,
                "subscribe could not look up its topic"
            );
            error_document(Code::Internal, about, &format!("looking up {topic:?}: {e}"))
        })?;
        if kind.contradicted_by_entry(entry.as_ref()) {
            return Err(wrong_kind_error(id, &node, topic, kind));
        }
        match kind {
            Kind::Events => {
                self.subscribe_to_events(doc, id, node, Some(topic), query, read)
                    .await
            }
            Kind::Projections => {
                let projection_type = match entry.and_then(|entry| entry.projection_type) {
                    Some(projection_type) => projection_type,
                    None => ProjectionType::new_or_reserved(topic).map_err(|e| {
                        error_document(
                            Code::Malformed,
                            about,
                            &format!("{topic:?} cannot be a projection type: {e}"),
                        )
                    })?,
                };
                self.subscribe_to_rows(doc, id, node, projection_type, query, read)
            }
        }
    }

    /// The subscription's query, compiled from its `es-meta-query`, or an `error` if the query
    /// language refuses it. A subscribe without `es-meta-query` has no query.
    fn build_query(
        &self,
        doc: &Document,
        about: Option<About>,
    ) -> Result<Option<Arc<dyn CompiledQuery>>, Vec<u8>> {
        let Some(raw) = doc.headers.get(QUERY) else {
            return Ok(None);
        };
        self.settings
            .query_language
            .build_query(raw)
            .map_err(|e| error_document(Code::Rejected, about, &format!("bad query: {e}")))
    }

    /// Subscribes to the events of `topic`, or of every topic in the group when it is `None`, as
    /// the consumer that `es-meta-consumer` names; see the module doc.
    async fn subscribe_to_events(
        &mut self,
        doc: &Document,
        id: &str,
        node: Arc<EventSorcererNode>,
        topic: Option<&str>,
        query: Option<Arc<dyn CompiledQuery>>,
        read: Option<ReadWatch>,
    ) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        let about = Some(About::Sub(id));
        let consumer = required(doc, CONSUMER, about)?;
        let consumer = bundle::parse_consumer(consumer).ok_or_else(|| {
            error_document(
                Code::Malformed,
                about,
                &format!("{CONSUMER} {consumer:?} is not a UUID"),
            )
        })?;
        // `since` takes more here than on the topic reads, so it is parsed separately.
        let since = doc
            .headers
            .get(SINCE)
            .map(|raw| parse_since(raw, now_millis()))
            .transpose()
            .map_err(|e| error_document(Code::Malformed, about, &e))?;
        let range = topics::parse_range(&topics::RangeQuery {
            since: None,
            until: doc.headers.get(UNTIL).map(str::to_string),
            length: doc.headers.get(LENGTH).map(str::to_string),
        })
        .map_err(|e| error_document(Code::Malformed, about, &format!("es-meta-{e}")))?;
        let since_part = doc
            .headers
            .get(SINCE_PART)
            .map(|raw| {
                raw.parse::<u32>().map_err(|_| {
                    error_document(
                        Code::Malformed,
                        about,
                        &format!("{SINCE_PART} {raw:?} is not a part number"),
                    )
                })
            })
            .transpose()?;
        // The time that `since` gave, when no event stored so far is that new.
        let mut skip_before = None;
        let cursor = match (since, since_part) {
            (Some(Since::Index(since)), Some(part)) => Some((since, part)),
            (Some(Since::Index(since)), None) => Some(end_of(since)),
            (_, Some(_)) => {
                return Err(error_document(
                    Code::Malformed,
                    about,
                    &format!("{SINCE_PART} needs {SINCE} with a log index"),
                ))
            }
            (Some(Since::Now), None) => {
                let applied = applied_index(&node);
                if applied.is_none() {
                    // A cursor of `None` reads from the start, so skip events ingested before now.
                    skip_before = Some(now_millis());
                }
                applied.map(end_of)
            }
            (Some(Since::IngestedAt(at)), None) => {
                // Get the applied index before the lookup, so that an entry applied during the
                // lookup is read and checked.
                let applied = applied_index(&node);
                let first = node
                    .first_ingested_at_or_after(topic, at, applied)
                    .await
                    .map_err(|e| {
                        tracing::warn!(
                            subscription = id,
                            group = %node.group_id,
                            error = %e,
                            "subscribe could not find where its since time starts"
                        );
                        error_document(Code::Internal, about, &format!("finding {SINCE}: {e}"))
                    })?;
                match first {
                    Some(first) => position_before(first),
                    None => {
                        skip_before = Some(at);
                        applied.map(end_of)
                    }
                }
            }
            (None, None) => consumer_position(&node, consumer).await.map_err(|e| {
                tracing::warn!(
                    subscription = id,
                    group = %node.group_id,
                    %consumer,
                    error = %e,
                    "subscribe could not read its consumer's position"
                );
                error_document(
                    Code::Internal,
                    about,
                    &format!("reading the position of consumer {consumer}: {e}"),
                )
            })?,
        };
        let interval = doc
            .headers
            .get(INTERVAL)
            .map(parse_interval)
            .transpose()
            .map_err(|e| error_document(Code::Malformed, about, &e))?;
        let history = match doc.headers.get(HISTORY) {
            None | Some(HISTORY_COMPACTED) => History::Compacted,
            Some(HISTORY_FULL) => History::Full,
            Some(raw) => {
                return Err(error_document(
                    Code::Malformed,
                    about,
                    &format!(
                        "{HISTORY} {raw:?} is neither {HISTORY_COMPACTED:?} nor {HISTORY_FULL:?}"
                    ),
                ))
            }
        };
        let expiries = match doc.headers.get(EXPIRIES) {
            None | Some("false") => false,
            Some("true") => true,
            Some(raw) => {
                return Err(error_document(
                    Code::Malformed,
                    about,
                    &format!("{EXPIRIES} {raw:?} is neither true nor false"),
                ))
            }
        };
        if range.length == Some(0) {
            return Ok(vec![end_document(id)]);
        }
        let stage: Box<dyn DeliveryStage> = match (interval, topic) {
            (Some(interval), topic) => Box::new(stage::Batched::new(
                topic.map(str::to_string),
                interval,
                history,
            )),
            (None, Some(topic)) => Box::new(stage::Topic(topic.to_string())),
            (None, None) => Box::new(stage::WholeGroup),
        };
        let deadline = match range.until {
            Some(Until::IngestedAt(until)) => {
                let wait = time_to_deadline(until, self.settings.until_grace, now_millis());
                if wait.is_zero() {
                    Some(Deadline::Reached(applied_index(&node)))
                } else {
                    // Guards against overflow; the wait is capped at `i64::MAX` milliseconds, so
                    // on common platforms this is always `Some`.
                    Instant::now().checked_add(wait).map(Deadline::At)
                }
            }
            Some(Until::Index(_)) | None => None,
        };
        self.watch(&node);
        self.subs.push(Subscription {
            id: id.to_string(),
            expiries: expiries.then(|| node.event_expiries()),
            node,
            stage,
            until: range.until,
            deadline,
            remaining: range.length,
            cursor,
            resume_after: cursor,
            skip_before,
            outbox: VecDeque::new(),
            caught_up: false,
            owes_caught_up: false,
            parked: BTreeMap::new(),
            kind_guard: topic.map(|topic| KindGuard::new(Kind::Events, topic)),
            query,
            read,
        });
        Ok(Vec::new())
    }

    /// Subscribes to `projection_type`'s rows; see the module doc. The subscription attaches to
    /// the live feed here, before any row is read.
    fn subscribe_to_rows(
        &mut self,
        doc: &Document,
        id: &str,
        node: Arc<EventSorcererNode>,
        projection_type: ProjectionType,
        query: Option<Arc<dyn CompiledQuery>>,
        read: Option<ReadWatch>,
    ) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        if let Some(bound) = [
            SINCE, SINCE_PART, UNTIL, LENGTH, EXPIRIES, INTERVAL, HISTORY,
        ]
        .into_iter()
        .find(|name| doc.headers.contains(name))
        {
            return Err(error_document(
                Code::Malformed,
                Some(About::Sub(id)),
                &format!(
                    "{bound} does not apply to projection type {projection_type}, whose \
                     subscription sends its current rows and then its live writes"
                ),
            ));
        }
        self.watch(&node);
        self.row_subs.push(RowSubscription {
            kind_guard: KindGuard::new(Kind::Projections, projection_type.name()),
            rows: RowStream::new(
                id.to_string(),
                node.group_id,
                projection_type,
                node.projection_writes(),
                query,
            ),
            node,
            read,
        });
        Ok(Vec::new())
    }

    fn unsubscribe(&mut self, doc: &Document) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        let id = required(doc, SUB, None)?;
        if !self.remove_sub(id) {
            return Err(error_document(
                Code::UnknownSub,
                Some(About::Sub(id)),
                &format!("no subscription {id:?} is open"),
            ));
        }
        Ok(vec![end_document(id)])
    }

    /// Takes the result of a read-mode check: opens the subscribe that waited for it, or ends
    /// the subscription whose idle check did not pass. A result for a subscription that has
    /// since ended is dropped.
    async fn checked(&mut self, Checked { token, outcome }: Checked) -> Vec<Vec<u8>> {
        if let Some(index) = self
            .pending
            .iter()
            .position(|pending| pending.check.token == token)
        {
            let PendingSubscribe { request, .. } = self.pending.remove(index);
            return match outcome {
                Ok(confirmed) => {
                    let read = ReadWatch::new(request.read, confirmed);
                    let subscribed = sub_document(OP_SUBSCRIBED, &request.id);
                    match self.open(request, Some(read)).await {
                        Ok(documents) => std::iter::once(subscribed).chain(documents).collect(),
                        Err(error) => vec![error],
                    }
                }
                Err(refusal) => vec![refusal_document(&request.id, &request.node, refusal)],
            };
        }
        let mut out = Vec::new();
        self.subs.retain_mut(|sub| {
            let settled = sub
                .read
                .as_mut()
                .and_then(|read| read.settle(token, &outcome));
            let Some(refusal) = settled else {
                return true;
            };
            out.push(refusal_document(&sub.id, &sub.node, refusal));
            false
        });
        self.row_subs.retain_mut(|sub| {
            let settled = sub
                .read
                .as_mut()
                .and_then(|read| read.settle(token, &outcome));
            let Some(refusal) = settled else {
                return true;
            };
            out.push(refusal_document(&sub.rows.id, &sub.node, refusal));
            false
        });
        out
    }

    /// Starts the idle check of each subscription whose topic has been silent for long enough.
    fn start_idle_checks(&mut self, now: Instant) {
        let Self {
            subs,
            row_subs,
            check_tx,
            next_check,
            ..
        } = self;
        let watched = subs
            .iter_mut()
            .map(|sub| (&sub.node, &mut sub.read))
            .chain(row_subs.iter_mut().map(|sub| (&sub.node, &mut sub.read)));
        for (node, read) in watched {
            let Some(read) = read else {
                continue;
            };
            if read.due().is_none_or(|due| due > now) {
                continue;
            }
            let node = node.clone();
            let options = read.options;
            let silent_since = read.silent_since().into_std();
            read.check = Some(spawn_check(check_tx, next_check, async move {
                node.recheck_read(
                    options.mode,
                    silent_since,
                    options.idle_check,
                    options.catchup_timeout,
                )
                .await
            }));
        }
    }

    /// Removes the subscription `id`, open or pending. Returns whether there was one.
    fn remove_sub(&mut self, id: &str) -> bool {
        if let Some(waiting) = self
            .pending
            .iter()
            .position(|pending| pending.request.id == id)
        {
            self.pending.remove(waiting);
            return true;
        }
        if let Some(open) = self.subs.iter().position(|sub| sub.id == id) {
            self.subs.remove(open);
            return true;
        }
        if let Some(open) = self.row_subs.iter().position(|sub| sub.rows.id == id) {
            self.row_subs.remove(open);
            return true;
        }
        false
    }

    async fn publish(
        &mut self,
        doc: &Document,
        publish_tx: &mpsc::Sender<Publish>,
    ) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        let req = required(doc, REQ, None)?;
        let about = Some(About::Req(req));
        let node = self.node(doc, about)?;
        if let Some(max) = self.settings.max_bundle_bytes {
            if doc.body.len() > max {
                return Err(error_document_with(
                    Code::TooLarge,
                    about,
                    &format!(
                        "the publish body is {} bytes, over the {max}-byte limit",
                        doc.body.len()
                    ),
                    super::node_meta(&node),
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
            node: node.clone(),
            message: bundle::compose_message(&headers, &doc.body),
        };
        if publish_tx.send(publish).await.is_err() {
            tracing::error!(request = req, "the connection's publish task has stopped");
            return Err(error_document_with(
                Code::Internal,
                about,
                "the connection's publish task has stopped",
                super::node_meta(&node),
            ));
        }
        Ok(Vec::new())
    }

    /// The node for the document's `es-meta-group`.
    fn node(
        &self,
        doc: &Document,
        about: Option<About>,
    ) -> Result<Arc<EventSorcererNode>, Vec<u8>> {
        let raw = required(doc, GROUP, about)?;
        let group: GroupId = raw.parse().map_err(|_| {
            error_document(
                Code::UnknownGroup,
                about,
                &format!("this instance does not hold group {raw:?}, which is not a uuid"),
            )
        })?;
        self.groups
            .node(group)
            .map_err(|(status, message)| error_document(code_for(status), about, &message))
    }

    /// Starts forwarding `last_applied` changes in `node`'s group, unless that is already done.
    /// It also notifies when the group's raft stops, and once more when its metrics channel
    /// closes, so that the group's subscriptions see that it has stopped. It also notifies on
    /// each write to the group's live feed of projection writes: a bypassed write
    /// (`docs/adr/0020-bypassed-projection-writes-go-through-the-leader.md`) is stored without
    /// moving `last_applied`, and a row subscription must still wake to send it.
    fn watch(&mut self, node: &EventSorcererNode) {
        self.watchers.entry(node.group_id).or_insert_with(|| {
            let notify = self.applied.clone();
            let mut metrics = node.raft.metrics();
            let mut writes = node.projection_writes();
            tokio::spawn(async move {
                let mut last = metrics.borrow_and_update().last_applied;
                let mut writes_open = true;
                loop {
                    tokio::select! {
                        changed = metrics.changed() => {
                            if changed.is_err() {
                                break;
                            }
                            let current = metrics.borrow_and_update();
                            if current.last_applied != last || current.running_state.is_err() {
                                last = current.last_applied;
                                notify.notify_one();
                            }
                        }
                        write = writes.recv(), if writes_open => match write {
                            Ok(_) | Err(RecvError::Lagged(_)) => notify.notify_one(),
                            Err(RecvError::Closed) => writes_open = false,
                        },
                    }
                }
                notify.notify_one();
            })
        });
    }

    /// Attaches to `node`'s live feed for [`Self::pass_registry_writes`], unless that is already
    /// done.
    fn attach_feed(&mut self, node: &EventSorcererNode) {
        self.feeds
            .entry(node.group_id)
            .or_insert_with(|| node.projection_writes());
    }

    /// For each group: drops its feed if the group has no topic subscription left, and otherwise
    /// hands what the feed holds to [`pass_feed`] with the kind guards of the group's topic
    /// subscriptions.
    fn pass_registry_writes(&mut self) {
        let Self {
            feeds,
            subs,
            row_subs,
            ..
        } = self;
        feeds.retain(|group, feed| {
            let mut guards = subs
                .iter_mut()
                .filter(|sub| sub.node.group_id == *group)
                .filter_map(|sub| sub.kind_guard.as_mut())
                .chain(
                    row_subs
                        .iter_mut()
                        .filter(|sub| sub.node.group_id == *group)
                        .map(|sub| &mut sub.kind_guard),
                )
                .peekable();
            if guards.peek().is_none() {
                return false;
            }
            if !feed.is_empty() {
                pass_feed(*group, feed, &mut guards.collect::<Vec<_>>());
            }
            true
        });
    }

    fn has_work(&self) -> bool {
        self.subs.iter().any(Subscription::has_work)
            || self.row_subs.iter().any(RowSubscription::has_work)
            || self.feeds.values().any(|feed| !feed.is_empty())
    }

    fn wake_at(&self) -> Option<Instant> {
        let idle_checks = self
            .subs
            .iter()
            .filter_map(|sub| sub.read.as_ref())
            .chain(self.row_subs.iter().filter_map(|sub| sub.read.as_ref()))
            .filter_map(ReadWatch::due);
        self.subs
            .iter()
            .filter_map(Subscription::wake_at)
            .chain(idle_checks)
            .min()
    }

    /// One step of one subscription that has work, taking turns. Cancel-safe: until the store
    /// reads finish, it only drains the connection's feeds into the kind guards, both of which
    /// live in `self`, so a cancel loses nothing.
    async fn step(&mut self) -> Vec<Vec<u8>> {
        self.pass_registry_writes();
        let events = self.subs.len();
        let count = events + self.row_subs.len();
        let Some(index) = (0..count)
            .map(|offset| (self.turn + offset) % count)
            .find(|&index| match index.checked_sub(events) {
                None => self.subs[index].has_work(),
                Some(rows) => self.row_subs[rows].has_work(),
            })
        else {
            return Vec::new();
        };
        // `Some` for a row subscription, with its index in `row_subs`.
        let row_index = index.checked_sub(events);
        let (out, ended) = match row_index {
            None => {
                let lag_limit = self.settings.lag_limit;
                self.subs[index].step(lag_limit, Instant::now()).await
            }
            Some(rows) => self.row_subs[rows].step().await,
        };
        self.turn = index + 1;
        let (read, ends_silence) = match row_index {
            None => (self.subs[index].read.as_mut(), !out.is_empty()),
            Some(rows) => {
                let sub = &mut self.row_subs[rows];
                (sub.read.as_mut(), std::mem::take(&mut sub.rows.heard))
            }
        };
        if let Some(read) = read.filter(|_| ends_silence) {
            read.sent = Instant::now();
        }
        if ended {
            match row_index {
                None => drop(self.subs.remove(index)),
                Some(rows) => drop(self.row_subs.remove(rows)),
            }
        }
        out
    }

    /// Marks each deadline that has come as reached, releases the batch of every stage whose
    /// wake-up time has come, and starts every idle check that is due. [`Self::step`] sends what
    /// this releases.
    fn wake(&mut self, now: Instant) {
        for sub in &mut self.subs {
            if matches!(sub.deadline, Some(Deadline::At(at)) if at <= now) {
                let applied = sub.applied();
                tracing::debug!(
                    subscription = %sub.id,
                    group = %sub.node.group_id,
                    ?applied,
                    "time `until` deadline reached; the subscription ends after this index"
                );
                sub.deadline = Some(Deadline::Reached(applied));
            }
            sub.release_due(now);
        }
        self.start_idle_checks(now);
    }
}

/// The notices of the next batch of expired events that `feed` holds, leaving out topics other
/// than `topic`. One batch for each step, so that a backlog does not pile up in one reply.
fn next_expiries(
    feed: &mut broadcast::Receiver<Arc<[ExpiredEvent]>>,
    sub: &str,
    group: GroupId,
    topic: Option<&str>,
) -> Vec<(Position, Vec<u8>)> {
    loop {
        match feed.try_recv() {
            Ok(batch) => {
                return batch
                    .iter()
                    .filter(|event| topic.is_none_or(|topic| topic == event.topic))
                    .map(|event| {
                        let position = (event.log_index, event.part);
                        (position, expired_document(sub, event))
                    })
                    .collect();
            }
            Err(TryRecvError::Lagged(missed)) => tracing::info!(
                subscription = %sub,
                group = %group,
                missed,
                "subscription fell behind the expiry feed; those notices are lost"
            ),
            Err(TryRecvError::Empty | TryRecvError::Closed) => return Vec::new(),
        }
    }
}

struct Subscription {
    id: String,
    node: Arc<EventSorcererNode>,
    stage: Box<dyn DeliveryStage>,
    until: Option<Until>,
    /// When a time `until` ends the subscription if no event stamped after it has arrived first.
    deadline: Option<Deadline>,
    /// How many more events `length` allows, if it was given. Never zero: a `length` of zero is
    /// answered with `end` at once, and the subscription ends when the count reaches zero.
    remaining: Option<u64>,
    /// Where reads continue from: the start that `since` gave, the last position offered to the
    /// stage, or the position a read reached when it found nothing more.
    cursor: Option<Position>,
    /// Where a resubscribe continues from: the last position delivered or, before any event is,
    /// the start that `since` gave.
    resume_after: Option<Position>,
    /// Events ingested before this time are skipped, until one that is not arrives. Set when a
    /// `since` time is newer than every event stored at the subscribe.
    skip_before: Option<i64>,
    /// The events that the stage has released and that are not sent yet, in log order. Only a
    /// batching subscription keeps any between two steps.
    outbox: VecDeque<StoredEvent>,
    /// Has all of the history been read?
    caught_up: bool,
    /// Whether `caught-up` is still to be sent, after what is in the outbox.
    owes_caught_up: bool,
    /// Expiry notices about events that are released or held and not sent yet, so that a notice
    /// follows its event.
    parked: BTreeMap<Position, Vec<u8>>,
    /// `Some` exactly for a topic subscription; `None` for a subscription to the whole group,
    /// which has no topic to check.
    kind_guard: Option<KindGuard>,
    /// Filters and selects the events that the stage releases, if the subscribe had a query.
    query: Option<Arc<dyn CompiledQuery>>,
    /// The live feed of expired events, if the subscribe asked for expiry notices.
    expiries: Option<broadcast::Receiver<Arc<[ExpiredEvent]>>>,
    /// `Some` in a read mode other than `local`.
    read: Option<ReadWatch>,
}

/// The deadline of a subscription with a time `until`: the local clock passing `until` plus the
/// grace period. See the module doc.
#[derive(Clone, Copy)]
enum Deadline {
    /// Not reached yet. The connection wakes at this instant.
    At(Instant),
    /// Reached when `last_applied` was this index (`None` if nothing was applied yet). The
    /// subscription reads at least up to this index, then ends.
    Reached(Option<u64>),
}

/// How long from `now` until the deadline of a time `until`, or zero if the deadline has passed.
/// `until` and `now` are milliseconds since the epoch.
fn time_to_deadline(until: i64, grace: Duration, now: i64) -> Duration {
    let grace = i64::try_from(grace.as_millis()).unwrap_or(i64::MAX);
    let wait = until.saturating_add(grace).saturating_sub(now);
    Duration::from_millis(u64::try_from(wait).unwrap_or(0))
}

/// Where `es-meta-since` starts a subscription.
#[derive(Debug, PartialEq, Eq)]
enum Since {
    /// After this log index.
    Index(u64),
    /// At the first event ingested at or after this time, in milliseconds since the epoch.
    IngestedAt(i64),
    /// With no history.
    Now,
}

/// A log index, an RFC 3339 time, an ISO 8601 duration back from `now`, or `now`.
fn parse_since(raw: &str, now: i64) -> Result<Since, String> {
    if raw == "now" {
        return Ok(Since::Now);
    }
    if let Ok(index) = raw.parse() {
        return Ok(Since::Index(index));
    }
    if raw.starts_with('P') {
        let back = bundle::duration::parse(raw).map_err(|e| format!("{SINCE} {raw:?}: {e}"))?;
        let back = bundle::duration::as_millis_i64(back);
        return Ok(Since::IngestedAt(now.saturating_sub(back)));
    }
    chrono::DateTime::parse_from_rfc3339(raw)
        .map(|at| Since::IngestedAt(at.timestamp_millis()))
        .map_err(|_| {
            format!(
                "{SINCE} must be a log index, an RFC 3339 timestamp, an ISO 8601 duration or \
                 \"now\", got {raw:?}"
            )
        })
}

/// An `es-meta-interval`: an ISO 8601 duration longer than zero.
fn parse_interval(raw: &str) -> Result<Duration, String> {
    match bundle::duration::parse(raw) {
        Ok(interval) if !interval.is_zero() => Ok(interval),
        Ok(_) => Err(format!("{INTERVAL} must be longer than zero, got {raw:?}")),
        Err(e) => Err(format!("{INTERVAL} {raw:?}: {e}")),
    }
}

/// The position to read after so that the event at `position` is read first.
fn position_before((index, part): Position) -> Option<Position> {
    match part.checked_sub(1) {
        Some(part) => Some((index, part)),
        None => index.checked_sub(1).map(end_of),
    }
}

/// The local wall clock, in milliseconds since the epoch, as `es-ingested-at` is stamped.
fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
        })
}

/// The index of the last entry that `node` has applied.
fn applied_index(node: &EventSorcererNode) -> Option<u64> {
    node.raft
        .metrics()
        .borrow()
        .last_applied
        .map(|log_id| log_id.index)
}

impl Subscription {
    fn applied(&self) -> Option<u64> {
        applied_index(&self.node)
    }

    /// When the connection must next call [`Connection::wake`] for this subscription: the
    /// earlier of its stage's wake-up time and its deadline.
    fn wake_at(&self) -> Option<Instant> {
        let deadline = match self.deadline {
            Some(Deadline::At(at)) => Some(at),
            Some(Deadline::Reached(_)) | None => None,
        };
        // A batch waits for the one before it to be sent, however late that makes it.
        let stage = self.stage.wake_at().filter(|_| self.sent_all());
        stage.into_iter().chain(deadline).min()
    }

    /// Is everything that the stage released sent, `caught-up` included?
    fn sent_all(&self) -> bool {
        self.outbox.is_empty() && !self.owes_caught_up
    }

    /// Releases the stage's batch into the outbox, if it is due and the last one is sent.
    fn release_due(&mut self, now: Instant) {
        if self.sent_all() && self.stage.wake_at().is_some_and(|at| at <= now) {
            self.outbox.extend(self.stage.wake(now));
        }
    }

    /// Has the group's raft stopped?
    fn stopped(&self) -> bool {
        group_stopped(&self.node)
    }

    /// Is there an applied log entry past the cursor?
    fn behind(&self, applied: Option<u64>) -> bool {
        applied.is_some_and(|applied| self.cursor < Some(end_of(applied)))
    }

    /// Has the cursor passed an index `until` without an event to show it, or the index that
    /// `last_applied` had when the deadline was reached?
    fn bounded(&self) -> bool {
        matches!(self.until, Some(Until::Index(until)) if self.cursor >= Some(end_of(until)))
            || matches!(
                self.deadline,
                Some(Deadline::Reached(applied)) if self.cursor >= applied.map(end_of)
            )
    }

    fn has_work(&self) -> bool {
        !self.sent_all()
            || self.bounded()
            || self.stopped()
            || self.expiries.as_ref().is_some_and(|feed| !feed.is_empty())
            || self.kind_guard.as_ref().is_some_and(KindGuard::has_work)
            // A full stage takes no more until it is woken.
            || (!self.stage.full() && (!self.caught_up || self.behind(self.applied())))
    }

    /// Reads past the cursor and offers what it reads to the stage: one page, or up to
    /// [`COLLECT_PAGES`] pages for a stage that is collecting a batch. Then sends up to a page of
    /// what the stage has released. Returns the documents to send, and whether the subscription
    /// has ended. Cancel-safe: everything read is kept in `self`, and documents are made only
    /// after the last await.
    async fn step(&mut self, lag_limit: u64, now: Instant) -> (Vec<Vec<u8>>, bool) {
        let mut out = Vec::new();
        if self.bounded() {
            self.finish(&mut out);
            return (out, true);
        }
        if self.stopped() {
            return (vec![stopped_error(&self.id, &self.node)], true);
        }
        if let Some(guard) = self.kind_guard.as_mut() {
            if let Some(error) = guard.settle(&self.id, &self.node).await {
                return (vec![error], true);
            }
        }
        let applied = self.applied();
        // Only `end_history` changes this, and the loop ends after it.
        let holds = self.stage.holds();
        let pages = if holds { COLLECT_PAGES } else { 1 };
        'pages: for _ in 0..pages {
            if holds && self.stage.full() {
                // The batch before is still being sent, so this one cannot go, and the
                // subscription can fall behind like any other.
                if self.caught_up && !self.owes_caught_up && !self.outbox.is_empty() {
                    match self.lags(lag_limit).await {
                        Ok(false) => {}
                        Ok(true) => return (vec![self.lagged(lag_limit)], true),
                        Err(e) => return (vec![self.internal(e)], true),
                    }
                }
                break;
            }
            // What passes through is sent before more is read.
            if !holds && !self.outbox.is_empty() {
                break;
            }
            if !self.behind(applied) {
                self.end_history();
                break;
            }
            let topic = self.stage.topic();
            let page = match self.node.read_after(topic, self.cursor, PAGE).await {
                Ok(page) => page,
                Err(e) => return (vec![self.internal(e)], true),
            };
            let full_page = page.len() as u64 == PAGE;
            if !holds && self.caught_up && full_page {
                match self.lags(lag_limit).await {
                    Ok(false) => {}
                    Ok(true) => return (vec![self.lagged(lag_limit)], true),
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
                if holds && self.stage.full() {
                    break 'pages;
                }
                self.cursor = Some((event.log_index, event.part));
                if self.skip_before.is_some_and(|at| event.ingested_at < at) {
                    continue;
                }
                self.skip_before = None;
                // An event that the query leaves out must not supersede one that it sends.
                if holds && self.query.is_some() {
                    let query = self.query.as_deref();
                    match event_document(&self.id, self.node.group_id, &event, query) {
                        Ok(Some(_)) => {}
                        Ok(None) => continue,
                        Err(e) => return (vec![self.internal(e)], true),
                    }
                }
                self.outbox.extend(self.stage.offer(event, now));
            }
            if !full_page {
                self.cursor = self.cursor.max(applied.map(end_of));
                // A compacted history ends here, not at a later read, which new publishes could
                // keep from ever finding nothing.
                if holds && !self.bounded() {
                    self.end_history();
                }
                break;
            }
        }
        self.release_due(now);
        if self.drain(PAGE as usize, &mut out) {
            return (out, true);
        }
        // Sent after the events. If an event that is sent has since expired, the subscriber
        // then gets the event before its notice.
        self.send_expiries(&mut out);
        (out, false)
    }

    /// Is the subscription more than `lag_limit` events behind?
    async fn lags(&mut self, lag_limit: u64) -> anyhow::Result<bool> {
        let behind = self
            .node
            .count_after(self.stage.topic(), self.cursor, lag_limit.saturating_add(1))
            .await?;
        Ok(behind > lag_limit)
    }

    /// The first time that a read returns less than a full page, or there is nothing to read:
    /// releases what the stage held of the history, to be followed by `caught-up`.
    fn end_history(&mut self) {
        if !self.caught_up {
            self.caught_up = true;
            self.owes_caught_up = true;
            self.outbox.extend(self.stage.caught_up());
        }
    }

    /// Appends what [`next_expiries`] finds in the subscription's feed, if it has one, parking
    /// the notices about events that are still to be sent.
    fn send_expiries(&mut self, out: &mut Vec<Vec<u8>>) {
        let Some(feed) = self.expiries.as_mut() else {
            return;
        };
        let group = self.node.group_id;
        let unsent = self
            .outbox
            .front()
            .map(|event| (event.log_index, event.part))
            .or_else(|| self.stage.first_held());
        for (position, notice) in next_expiries(feed, &self.id, group, self.stage.topic()) {
            let pending = unsent.is_some_and(|unsent| unsent <= position)
                && self.cursor.is_some_and(|cursor| position <= cursor);
            if pending {
                self.parked.insert(position, notice);
            } else {
                out.push(notice);
            }
        }
    }

    /// Delivers what is released and what the stage still holds, then ends the subscription.
    fn finish(&mut self, out: &mut Vec<Vec<u8>>) {
        if self.drain(usize::MAX, out) {
            return;
        }
        self.outbox.extend(self.stage.finish());
        if !self.drain(usize::MAX, out) {
            out.push(end_document(&self.id));
        }
    }

    /// Sends up to `limit` events from the outbox, each followed by the parked notices that it
    /// passes, and `caught-up` if it is owed and the outbox empties. Returns whether the
    /// subscription has ended, in which case its last document is already in `out`.
    fn drain(&mut self, limit: usize, out: &mut Vec<Vec<u8>>) -> bool {
        for _ in 0..limit {
            let Some(event) = self.outbox.pop_front() else {
                break;
            };
            if self.deliver(&event, out) {
                return true;
            }
            let sent = (event.log_index, event.part);
            while self
                .parked
                .first_key_value()
                .is_some_and(|(position, _)| *position <= sent)
            {
                out.extend(self.parked.pop_first().map(|(_, notice)| notice));
            }
        }
        // A notice can be parked for a position that nothing sent will pass, such as that of
        // an event that the query left out.
        if self.outbox.is_empty() {
            if self.stage.first_held().is_none() {
                out.extend(std::mem::take(&mut self.parked).into_values());
            }
            if std::mem::take(&mut self.owes_caught_up) {
                out.push(sub_document(OP_CAUGHT_UP, &self.id));
            }
        }
        false
    }

    /// Appends a document for the event, unless the query leaves it out. Returns whether the
    /// subscription has ended, in which case its last document is already in `out`.
    fn deliver(&mut self, event: &StoredEvent, out: &mut Vec<Vec<u8>>) -> bool {
        match event_document(&self.id, self.node.group_id, event, self.query.as_deref()) {
            Ok(Some(document)) => out.push(document),
            // The event does not match the query: nothing is sent, and it is not counted
            // against `length`.
            Ok(None) => return false,
            Err(e) => {
                out.push(self.internal(e));
                return true;
            }
        }
        self.resume_after = Some((event.log_index, event.part));
        if let Some(remaining) = self.remaining.as_mut() {
            *remaining -= 1;
            if *remaining == 0 {
                out.push(end_document(&self.id));
                return true;
            }
        }
        false
    }

    fn lagged(&self, lag_limit: u64) -> Vec<u8> {
        let mut meta = Headers::new();
        meta.push(OP, OP_ERROR);
        meta.push(CODE, Code::Lagged.as_str());
        meta.push(SUB, self.id.clone());
        if let Some((index, part)) = self.resume_after {
            meta.push(LOG_INDEX, index.to_string());
            meta.push(PART, part.to_string());
        }
        let message = format!(
            "subscription {:?} fell more than {lag_limit} events behind; resubscribe with {SINCE} \
             and {SINCE_PART} set to this error's {} and {}, or without them if it has none",
            self.id, LOG_INDEX, PART,
        );
        text_document(meta, &message)
    }

    fn internal(&self, e: impl std::fmt::Display) -> Vec<u8> {
        internal_error(&self.id, &self.node, e)
    }
}

/// A subscription to a projection type's rows; see the module doc.
struct RowSubscription {
    node: Arc<EventSorcererNode>,
    rows: RowStream,
    kind_guard: KindGuard,
    /// `Some` in a read mode other than `local`.
    read: Option<ReadWatch>,
}

/// The part of a [`RowSubscription`] that needs no node: its feed and its place in the current
/// rows. Tests drive it directly.
struct RowStream {
    id: String,
    /// The group, for logs.
    group: GroupId,
    projection_type: ProjectionType,
    /// The live feed, attached before the current rows are read, so that no write that commits
    /// while they are being sent is missed.
    writes: broadcast::Receiver<Arc<ProjectionWrite>>,
    phase: RowPhase,
    /// The subscription's query, if its subscribe had one.
    query: Option<Arc<dyn CompiledQuery>>,
    /// With a query, the ids of the rows that the subscriber currently has in its view: each row
    /// that was sent as an upsert and has not since been sent as `projection-entry.left-view` or
    /// `projection-entry.deleted`. It stands for "the old row matched" in the rule that decides
    /// what an upsert or a delete sends ([`Self::send_row`] and [`Self::drain`]), because the
    /// live feed carries the new row only, and what the subscriber was sent is exactly what
    /// matched. Empty without a query, which never consults it.
    in_view: BTreeSet<String>,
    /// Whether a document has been sent for a live write through consensus since the connection
    /// last took this. It ends the silence that a read mode's idle check waits for.
    heard: bool,
}

/// Where a [`RowSubscription`] is.
enum RowPhase {
    /// Sending the current rows. `after` is the id of the last row sent, or `None` before the
    /// first. `None` also means that this pass's `current-rows` is not sent yet.
    Rows { after: Option<String> },
    /// The current rows are sent; sending each write as it is applied.
    Live,
}

impl RowSubscription {
    fn stopped(&self) -> bool {
        group_stopped(&self.node)
    }

    fn has_work(&self) -> bool {
        self.rows.has_work() || self.stopped() || self.kind_guard.has_work()
    }

    /// Reads the next page of current rows, if they are not all sent yet, and passes it to
    /// [`RowStream::advance`]. Returns the documents to send, and whether the subscription has
    /// ended. Cancel-safe: the await comes first.
    async fn step(&mut self) -> (Vec<Vec<u8>>, bool) {
        if self.stopped() {
            return (vec![stopped_error(&self.rows.id, &self.node)], true);
        }
        if let Some(error) = self.kind_guard.settle(&self.rows.id, &self.node).await {
            return (vec![error], true);
        }
        let page = match self.rows.next_page() {
            Some(after) => match self
                .node
                .read_projection_page(&self.rows.projection_type, after, PAGE)
                .await
            {
                Ok(page) => Some(page),
                Err(e) => return (vec![self.internal(e)], true),
            },
            None => None,
        };
        let mut out = Vec::new();
        match self.rows.advance(page.as_deref(), &mut out) {
            Ok(()) => (out, false),
            Err(e) => {
                out.push(self.internal(e));
                (out, true)
            }
        }
    }

    fn internal(&self, e: impl std::fmt::Display) -> Vec<u8> {
        internal_error(&self.rows.id, &self.node, e)
    }
}

impl RowStream {
    /// A stream that has not started its first pass of current rows.
    fn new(
        id: String,
        group: GroupId,
        projection_type: ProjectionType,
        writes: broadcast::Receiver<Arc<ProjectionWrite>>,
        query: Option<Arc<dyn CompiledQuery>>,
    ) -> Self {
        RowStream {
            id,
            group,
            projection_type,
            writes,
            phase: RowPhase::Rows { after: None },
            query,
            in_view: BTreeSet::new(),
            heard: false,
        }
    }

    /// Appends what `row`, as this write or this page of current rows has it, sends the
    /// subscriber:
    ///
    /// - the row matches the query, or there is no query: the upsert, with the query's
    ///   selection applied to its body;
    /// - the row does not match, and the subscriber has the old row in view:
    ///   `projection-entry.left-view`;
    /// - otherwise nothing.
    ///
    /// Returns whether it appended a document for a row that was written through consensus.
    fn send_row(&mut self, row: &ProjectionRow, out: &mut Vec<Vec<u8>>) -> anyhow::Result<bool> {
        let mut part = topics::upserted_part(&self.projection_type, row)?;
        let consensus = part.headers.get(bundle::ES_CONSENSUS) != Some(bundle::ES_CONSENSUS_BYPASS);
        let before = out.len();
        let Some(query) = self.query.clone() else {
            out.push(entry_document(&self.id, &part.headers, &part.body));
            return Ok(consensus);
        };
        let mut warnings = Warnings::default();
        match refine(&*query, &part.headers, &part.body, &mut warnings) {
            Refined::Skipped => {
                if self.in_view.remove(&row.id) {
                    let mut headers = topics::projection_entry_headers(
                        &self.projection_type,
                        PROJECTION_ENTRY_LEFT_VIEW,
                        &row.id,
                        row.source_index,
                    );
                    warnings.write_to_headers(&mut headers);
                    out.push(entry_document(&self.id, &headers, &[]));
                }
            }
            Refined::Unchanged => {
                self.in_view.insert(row.id.clone());
                warnings.write_to_headers(&mut part.headers);
                out.push(entry_document(&self.id, &part.headers, &part.body));
            }
            Refined::Replaced(mut headers, body) => {
                self.in_view.insert(row.id.clone());
                warnings.write_to_headers(&mut headers);
                out.push(entry_document(&self.id, &headers, &body));
            }
        }
        Ok(consensus && out.len() > before)
    }

    fn has_work(&self) -> bool {
        matches!(self.phase, RowPhase::Rows { .. }) || !self.writes.is_empty()
    }

    /// Where the next page of current rows starts: `Some(after)` while they are being sent, where
    /// `after` is the id of the last row sent (`None` before the first), or `None` once they are
    /// all sent.
    fn next_page(&self) -> Option<Option<&str>> {
        match &self.phase {
            RowPhase::Rows { after } => Some(after.as_deref()),
            RowPhase::Live => None,
        }
    }

    /// Appends the documents for `page`, the next page of current rows (`None` once they are all
    /// sent), then what the feed holds ([`Self::drain`]). The first page of each pass of current
    /// rows is preceded by `current-rows`, and the last is followed by `caught-up`, unless the
    /// feed has started the current rows again.
    fn advance(
        &mut self,
        page: Option<&[ProjectionRow]>,
        out: &mut Vec<Vec<u8>>,
    ) -> anyhow::Result<()> {
        debug_assert_eq!(page.is_some(), matches!(self.phase, RowPhase::Rows { .. }));
        let mut finished_rows = false;
        if let Some(page) = page {
            if matches!(self.phase, RowPhase::Rows { after: None }) {
                out.push(sub_document(OP_CURRENT_ROWS, &self.id));
            }
            for row in page {
                self.send_row(row, out)?;
            }
            if page.len() as u64 == PAGE {
                self.phase = RowPhase::Rows {
                    after: page.last().map(|row| row.id.clone()),
                };
            } else {
                self.phase = RowPhase::Live;
                finished_rows = true;
            }
        }
        self.drain(out)?;
        // When `drain` has started the rows again, that pass sends its own `current-rows` and
        // `caught-up`.
        if finished_rows && matches!(self.phase, RowPhase::Live) {
            out.push(sub_document(OP_CAUGHT_UP, &self.id));
        }
        Ok(())
    }

    /// Appends a document for each write to this type that the feed holds. If the feed
    /// overflowed, or a checkpoint replaced the tables, it starts sending the current rows again
    /// instead.
    ///
    /// While the current rows are being sent, a write to a row after the last one sent is
    /// dropped ([`row_sent`]), because a later page reads that row. That page shows the write: the
    /// write was announced only after it committed, and the page is read after this step
    /// received the write. So a page must be a fresh read of the table, not a snapshot taken
    /// earlier. The feed then has to hold only the writes made between two reads of it.
    fn drain(&mut self, out: &mut Vec<Vec<u8>>) -> anyhow::Result<()> {
        loop {
            let write = match self.writes.try_recv() {
                Ok(write) => write,
                Err(TryRecvError::Lagged(missed)) => {
                    tracing::info!(
                        subscription = %self.id,
                        group = %self.group,
                        missed,
                        "projection subscription fell behind the feed; sending the current rows again"
                    );
                    self.send_rows_again();
                    return Ok(());
                }
                Err(TryRecvError::Empty | TryRecvError::Closed) => return Ok(()),
            };
            match &*write {
                ProjectionWrite::Upserted {
                    projection_type,
                    row,
                } if *projection_type == self.projection_type && row_sent(&self.phase, &row.id) => {
                    let heard = self.send_row(row, out)?;
                    self.heard |= heard;
                }
                ProjectionWrite::Deleted {
                    projection_type,
                    id,
                    source_index,
                    deleted_by,
                    bypassed,
                } if *projection_type == self.projection_type
                    && row_sent(&self.phase, id)
                    // With a query, a delete is sent only if the old row was in view.
                    && (self.query.is_none() || self.in_view.remove(id)) =>
                {
                    let mut headers = topics::projection_entry_headers(
                        projection_type,
                        PROJECTION_ENTRY_DELETED,
                        id,
                        *source_index,
                    );
                    headers.push(bundle::ES_DELETED_BY, deleted_by.clone());
                    if *bypassed {
                        mark_bypassed(&mut headers);
                    }
                    out.push(entry_document(&self.id, &headers, &[]));
                    self.heard |= !*bypassed;
                }
                ProjectionWrite::Replaced => {
                    tracing::info!(
                        subscription = %self.id,
                        group = %self.group,
                        "checkpoint installed; sending the current rows again"
                    );
                    self.send_rows_again();
                    return Ok(());
                }
                ProjectionWrite::Upserted { .. } | ProjectionWrite::Deleted { .. } => {}
            }
        }
    }

    /// Attaches to the feed afresh, discarding what it held, and starts the current rows again,
    /// which [`Self::advance`] begins with `current-rows`. The fresh attachment comes first, so
    /// that it holds every write the rows might miss.
    fn send_rows_again(&mut self) {
        self.writes = self.writes.resubscribe();
        self.phase = RowPhase::Rows { after: None };
        // The new pass sends only the current rows that match, and the subscriber drops the rest
        // when it sweeps, so nothing is in view until the pass sends it.
        self.in_view.clear();
    }
}

/// Has row `id` been sent, or does it sort before the last current row sent? Every row has, once
/// the current rows are all sent.
///
/// `<=` on `str` compares bytes, the order of `read_rows`' `ORDER BY id` under the column's
/// default BINARY collation. The two must agree, or a write that `drain` drops is never sent.
fn row_sent(phase: &RowPhase, id: &str) -> bool {
    match phase {
        RowPhase::Live => true,
        RowPhase::Rows { after } => after.as_deref().is_some_and(|after| id <= after),
    }
}

/// What a `subscribe` says it is for, in `es-meta-kind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Events,
    Projections,
}

impl Kind {
    fn parse(value: &str) -> Option<Kind> {
        [Kind::Events, Kind::Projections]
            .into_iter()
            .find(|kind| kind.as_str() == value)
    }

    fn as_str(self) -> &'static str {
        match self {
            Kind::Events => KIND_EVENTS,
            Kind::Projections => KIND_PROJECTIONS,
        }
    }

    /// Whether a topic contradicts this kind. `is_projection` says whether the topic is a
    /// projection type.
    fn contradicted_by(self, is_projection: bool) -> bool {
        is_projection != (self == Kind::Projections)
    }

    /// Whether a topic with registry entry `entry` contradicts this kind. A topic that the
    /// registry does not list contradicts neither kind.
    fn contradicted_by_entry(self, entry: Option<&TopicEntry>) -> bool {
        entry.is_some_and(|entry| self.contradicted_by(entry.projection_type.is_some()))
    }
}

/// Whether a topic subscription's stated kind still holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KindCheck {
    Holds,
    /// The registry writes since the last check may have been missed: look the topic up again.
    Recheck,
    /// A registry write made the topic the other kind.
    Contradicted,
}

/// A topic subscription's topic and stated kind, which it checks against each registry write
/// that the connection passes it; see the module doc.
struct KindGuard {
    kind: Kind,
    topic: String,
    check: KindCheck,
}

impl KindGuard {
    fn new(kind: Kind, topic: &str) -> Self {
        Self {
            kind,
            topic: topic.to_string(),
            check: KindCheck::Holds,
        }
    }

    /// Records a registry write to `topic`. `is_projection` says whether the write made it a
    /// projection type.
    fn registry_write(&mut self, topic: &str, is_projection: bool) {
        if topic == self.topic && self.kind.contradicted_by(is_projection) {
            self.check = KindCheck::Contradicted;
        }
    }

    /// Registry writes may have been missed.
    fn recheck(&mut self) {
        if self.check == KindCheck::Holds {
            self.check = KindCheck::Recheck;
        }
    }

    fn has_work(&self) -> bool {
        self.check != KindCheck::Holds
    }

    /// Looks the topic up again if a check is due. Returns the error that ends subscription
    /// `sub`: `wrong-kind` if the kind is contradicted, or `internal` if the lookup failed.
    /// Cancel-safe: the await comes first.
    async fn settle(&mut self, sub: &str, node: &EventSorcererNode) -> Option<Vec<u8>> {
        if self.check == KindCheck::Recheck {
            let entry = match node.lookup_topic(&self.topic).await {
                Ok(entry) => entry,
                Err(e) => return Some(internal_error(sub, node, e)),
            };
            self.check = if self.kind.contradicted_by_entry(entry.as_ref()) {
                KindCheck::Contradicted
            } else {
                KindCheck::Holds
            };
        }
        if self.check != KindCheck::Contradicted {
            return None;
        }
        tracing::info!(
            subscription = %sub,
            group = %node.group_id,
            topic = %self.topic,
            kind = self.kind.as_str(),
            "ending a subscription because its topic became the other kind"
        );
        Some(wrong_kind_error(sub, node, &self.topic, self.kind))
    }
}

/// Drains `feed` into `guards`, the kind guards of `group`'s topic subscriptions. Each guard
/// checks each registry write against its own topic and kind. After a checkpoint install, a lag,
/// or a registry write that cannot be read, every guard is told to look its topic up again.
fn pass_feed(
    group: GroupId,
    feed: &mut broadcast::Receiver<Arc<ProjectionWrite>>,
    guards: &mut [&mut KindGuard],
) {
    loop {
        let write = match feed.try_recv() {
            Ok(write) => write,
            Err(TryRecvError::Lagged(missed)) => {
                tracing::info!(
                    %group,
                    missed,
                    "connection fell behind the projection feed; checking each topic \
                     subscription's kind again"
                );
                guards.iter_mut().for_each(|guard| guard.recheck());
                continue;
            }
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
        };
        match &*write {
            ProjectionWrite::Upserted {
                projection_type,
                row,
            } if projection_type.is_registry() => match registry::row_is_projection(row) {
                Ok(is_projection) => guards
                    .iter_mut()
                    .for_each(|guard| guard.registry_write(&row.id, is_projection)),
                Err(e) => {
                    tracing::warn!(
                        %group,
                        error = %e,
                        "could not read a registry write; checking each topic subscription's \
                         kind again"
                    );
                    guards.iter_mut().for_each(|guard| guard.recheck());
                }
            },
            ProjectionWrite::Replaced => {
                guards.iter_mut().for_each(|guard| guard.recheck());
            }
            ProjectionWrite::Upserted { .. } | ProjectionWrite::Deleted { .. } => {}
        }
    }
}

/// The `wrong-kind` error that ends subscription `sub`, whose stated `kind` contradicts `topic`.
fn wrong_kind_error(sub: &str, node: &EventSorcererNode, topic: &str, kind: Kind) -> Vec<u8> {
    let group = node.group_id;
    let (is, other) = match kind {
        Kind::Events => ("a projection type", Kind::Projections),
        Kind::Projections => ("an event topic", Kind::Events),
    };
    let message = format!(
        "{topic:?} is {is} in group {group}, but subscription {sub:?} has {KIND} {}; subscribe \
         with {KIND} {} instead",
        kind.as_str(),
        other.as_str(),
    );
    error_document(Code::WrongKind, Some(About::Sub(sub)), &message)
}

/// Has `node`'s group stopped on this instance?
fn group_stopped(node: &EventSorcererNode) -> bool {
    node.raft.metrics().borrow().running_state.is_err()
}

/// The `unavailable` error that ends subscription `sub` when its group has stopped.
fn stopped_error(sub: &str, node: &EventSorcererNode) -> Vec<u8> {
    let message = format!("group {} has stopped on this instance", node.group_id);
    error_document(Code::Unavailable, Some(About::Sub(sub)), &message)
}

/// The `internal` error that ends subscription `sub`, logged.
fn internal_error(sub: &str, node: &EventSorcererNode, e: impl std::fmt::Display) -> Vec<u8> {
    tracing::warn!(subscription = %sub, group = %node.group_id, error = %e, "subscription failed");
    error_document(Code::Internal, Some(About::Sub(sub)), &e.to_string())
}

/// What ends subscription `sub` when its read mode keeps `node` from serving it: a `redirect` to
/// the leader, or an `unavailable` error. Both name the leader, if one is known.
fn refusal_document(sub: &str, node: &EventSorcererNode, refusal: ReadRefusal) -> Vec<u8> {
    let why = match refusal {
        ReadRefusal::Unavailable(why) => why,
        ReadRefusal::Redirect(leader) => match admin::leader_url(&leader, "/ws/v1") {
            Some(url) => {
                tracing::info!(
                    subscription = %sub,
                    group = %node.group_id,
                    location = %url,
                    "subscription redirected to the leader"
                );
                let mut meta = Headers::new();
                meta.push(OP, OP_REDIRECT);
                meta.push(SUB, sub.to_string());
                meta.push(LOCATION, url.to_string());
                for (name, value) in super::node_meta(node) {
                    meta.push(name, value);
                }
                return text_document(meta, "this subscription is served by the leader");
            }
            None => "cannot build the leader's URL".to_string(),
        },
    };
    tracing::info!(subscription = %sub, group = %node.group_id, why, "subscription unavailable");
    error_document_with(
        Code::Unavailable,
        Some(About::Sub(sub)),
        &why,
        super::node_meta(node),
    )
}

/// A projection entry sent to the row subscription `sub`.
fn entry_document(sub: &str, headers: &Headers, body: &[u8]) -> Vec<u8> {
    let mut meta = Headers::new();
    meta.push(SUB, sub.to_string());
    let mut out = Vec::new();
    write_document(&mut out, headers, &meta, body);
    out
}

/// The `event-expired` notice for `event` on subscription `sub`.
fn expired_document(sub: &str, event: &ExpiredEvent) -> Vec<u8> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_ID, event.id.clone());
    headers.push(bundle::ES_TOPIC, event.topic.clone());
    let mut meta = Headers::new();
    meta.push(OP, OP_EVENT_EXPIRED);
    meta.push(SUB, sub.to_string());
    meta.push(LOG_INDEX, event.log_index.to_string());
    meta.push(PART, event.part.to_string());
    let mut out = Vec::new();
    write_document(&mut out, &headers, &meta, &[]);
    out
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
            Ok(parts) => published_document(&req, &node, &parts),
            Err((status, message)) => error_document_with(
                code_for(status),
                Some(About::Req(&req)),
                &message,
                super::node_meta(&node),
            ),
        };
        if replies.send(document).is_err() {
            return;
        }
    }
}

/// The value of the document's `name` header, or an `error` about `about`.
fn required<'d>(doc: &'d Document, name: &str, about: Option<About>) -> Result<&'d str, Vec<u8>> {
    doc.headers.get(name).ok_or_else(|| {
        let op = doc.headers.get(OP).unwrap_or_default();
        error_document(Code::Malformed, about, &format!("{op} needs {name}"))
    })
}

/// Where `consumer`'s subscriptions start: after its row in `es.consumers`, as this member
/// has applied it, or at the start of the log when it has none.
async fn consumer_position(
    node: &EventSorcererNode,
    consumer: uuid::Uuid,
) -> anyhow::Result<Option<Position>> {
    let Some(row) = node
        .read_projection_row(&ProjectionType::consumers(), &consumer.to_string())
        .await?
    else {
        return Ok(None);
    };
    let position: ConsumerPosition = serde_json::from_slice(&row.body)?;
    Ok(Some(position.into()))
}

/// One delivered event; see the module doc.
///
/// With a `query`, the event is filtered and its body selected, as the module doc says. `None` is
/// an event that the query's filter does not match.
fn event_document(
    sub: &str,
    group: GroupId,
    event: &StoredEvent,
    query: Option<&dyn CompiledQuery>,
) -> anyhow::Result<Option<Vec<u8>>> {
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
    meta.push(LOG_INDEX, event.log_index.to_string());
    meta.push(PART, event.part.to_string());
    meta.push(INGESTED_AT, event.ingested_at.to_string());
    if let Some(delete_after) = event.delete_after {
        meta.push(DELETE_AFTER, delete_after.to_string());
    }
    meta.push(SUB, sub.to_string());
    let mut warnings = Warnings::default();
    let refined = match query {
        Some(query) => refine(query, &headers, &event.body, &mut warnings),
        None => Refined::Unchanged,
    };
    let (mut headers, body) = match refined {
        Refined::Skipped => return Ok(None),
        Refined::Unchanged => (headers, std::borrow::Cow::Borrowed(event.body.as_slice())),
        Refined::Replaced(headers, body) => (headers, std::borrow::Cow::Owned(body)),
    };
    warnings.write_to_headers(&mut headers);
    let mut out = Vec::new();
    write_document(&mut out, &headers, &meta, &body);
    Ok(Some(out))
}

fn published_document(req: &str, node: &EventSorcererNode, parts: &[Part]) -> Vec<u8> {
    let (content_type, body) = bundle::encode_mixed(parts);
    let mut headers = Headers::new();
    headers.push(bundle::CONTENT_TYPE, content_type);
    let mut meta = Headers::new();
    meta.push(OP, OP_PUBLISHED);
    meta.push(REQ, req.to_string());
    for (name, value) in super::node_meta(node) {
        meta.push(name, value);
    }
    let mut out = Vec::new();
    write_document(&mut out, &headers, &meta, &body);
    out
}

fn end_document(sub: &str) -> Vec<u8> {
    sub_document(OP_END, sub)
}

fn error_document(code: Code, about: Option<About>, message: &str) -> Vec<u8> {
    error_document_with(code, about, message, Vec::new())
}

/// An `error` document that also carries the `extra` `es-meta-` headers.
fn error_document_with(
    code: Code,
    about: Option<About>,
    message: &str,
    extra: Vec<(&'static str, String)>,
) -> Vec<u8> {
    let mut meta = Headers::new();
    meta.push(OP, OP_ERROR);
    meta.push(CODE, code.as_str());
    match about {
        Some(About::Sub(sub)) => meta.push(SUB, sub.to_string()),
        Some(About::Req(req)) => meta.push(REQ, req.to_string()),
        None => {}
    }
    for (name, value) in extra {
        meta.push(name, value);
    }
    text_document(meta, message)
}

/// A document with no body about one subscription: `subscribed`, `current-rows`, `caught-up` or
/// `end`.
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

#[cfg(test)]
mod tests {
    use super::*;

    fn rows_after(after: Option<&str>) -> RowPhase {
        RowPhase::Rows {
            after: after.map(str::to_string),
        }
    }

    /// A lagged feed carries on with what it still holds, one batch at a time, and only the
    /// subscription's topic is sent.
    #[test]
    fn expiry_notices_survive_lag_and_leave_out_other_topics() {
        let expired = |id: &str, topic: &str| ExpiredEvent {
            id: id.to_string(),
            topic: topic.to_string(),
            log_index: 1,
            part: 0,
        };
        let (sender, mut feed) = broadcast::channel::<Arc<[ExpiredEvent]>>(2);
        for batch in [
            expired("dropped", "orders"),
            expired("other", "other"),
            expired("kept", "orders"),
        ] {
            sender.send(vec![batch].into()).expect("a receiver");
        }
        let mut next = || next_expiries(&mut feed, "s", GroupId::nil(), Some("orders"));

        assert!(next().is_empty());
        assert_eq!(
            next(),
            vec![((1, 0), expired_document("s", &expired("kept", "orders")))]
        );
        assert!(next().is_empty());
    }

    /// A caught-up subscription has work until it has drained every queued batch of expiry
    /// notices, though no log entry wakes it.
    #[tokio::test]
    async fn queued_expiry_batches_keep_a_caught_up_subscription_working() {
        let dir = tempfile::tempdir().expect("tempdir");
        let group = GroupId::nil();
        let node = event_sorcerer_sdk::EventSorcererNode::new(event_sorcerer_sdk::NodeConfig {
            group_id: group,
            instance_id: uuid::Uuid::now_v7(),
            base_url: event_sorcerer_sdk::types::Node::new(
                "http://127.0.0.1:1".parse().expect("URL"),
            )
            .expect("valid RAFT URL"),
            storage: crate::platform_storage(dir.path(), group).expect("storage"),
            raft_timeouts: Default::default(),
            checkpoints: Default::default(),
        })
        .await
        .expect("open node");
        let expired = |id: &str, topic: &str| ExpiredEvent {
            id: id.to_string(),
            topic: topic.to_string(),
            log_index: 1,
            part: 0,
        };
        let (sender, feed) = broadcast::channel::<Arc<[ExpiredEvent]>>(2);
        let mut subscription = Subscription {
            id: "s".to_string(),
            node: Arc::new(node),
            stage: Box::new(stage::Topic("orders".to_string())),
            until: None,
            deadline: None,
            remaining: None,
            cursor: None,
            resume_after: None,
            skip_before: None,
            outbox: VecDeque::new(),
            caught_up: true,
            owes_caught_up: false,
            parked: BTreeMap::new(),
            kind_guard: None,
            query: None,
            expiries: Some(feed),
            read: None,
        };
        assert!(!subscription.has_work());
        for batch in [expired("other", "other"), expired("kept", "orders")] {
            sender.send(vec![batch].into()).expect("a receiver");
        }

        assert!(subscription.has_work());
        let (out, ended) = subscription.step(1, Instant::now()).await;
        assert!(out.is_empty() && !ended);
        assert!(subscription.has_work());
        let (out, ended) = subscription.step(1, Instant::now()).await;
        assert_eq!(out, vec![expired_document("s", &expired("kept", "orders"))]);
        assert!(!ended && !subscription.has_work());
    }

    /// A node that leads a group of one, with `count` unkeyed events published to `orders`.
    /// The directory holds its store.
    async fn node_with_orders(
        count: usize,
    ) -> (tempfile::TempDir, event_sorcerer_sdk::EventSorcererNode) {
        let dir = tempfile::tempdir().expect("tempdir");
        let group = GroupId::nil();
        let node = event_sorcerer_sdk::EventSorcererNode::new(event_sorcerer_sdk::NodeConfig {
            group_id: group,
            instance_id: uuid::Uuid::now_v7(),
            base_url: event_sorcerer_sdk::types::Node::new(
                "http://127.0.0.1:1".parse().expect("URL"),
            )
            .expect("valid RAFT URL"),
            storage: crate::platform_storage(dir.path(), group).expect("storage"),
            raft_timeouts: Default::default(),
            checkpoints: Default::default(),
        })
        .await
        .expect("open node");
        node.bootstrap(BTreeMap::from([node.self_as_member()]))
            .await
            .expect("bootstrap");
        tokio::time::timeout(Duration::from_secs(10), async {
            while node.metrics().current_leader.is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a leader");
        for _ in 0..count {
            let mut headers = Headers::new();
            headers.push(bundle::ES_EVENT_KIND, "test.happened");
            headers.push(bundle::ES_TTL, "null");
            headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
            headers.push(bundle::ES_TOPIC, "orders");
            let message = bundle::compose_message(&headers, b"x");
            events::publish(&node, None, &message, "test")
                .await
                .expect("publish");
        }
        (dir, node)
    }

    /// A batch that fills partway through a page leaves the rest of the page to be read again, so
    /// no event is skipped or sent twice.
    #[tokio::test]
    async fn a_batch_that_fills_partway_through_a_page_loses_nothing() {
        let (_dir, node) = node_with_orders(5).await;
        let events = node.read_after(None, None, 5).await.expect("read");
        let mut expected: Vec<Vec<u8>> = events
            .iter()
            .map(|event| {
                event_document("s", node.group_id, event, None)
                    .expect("document")
                    .expect("no query leaves it out")
            })
            .collect();
        expected.push(sub_document(OP_CAUGHT_UP, "s"));
        let stage = stage::Batched::with_limit(
            None,
            Duration::from_secs(3600),
            History::Compacted,
            2,
            1 << 20,
        );
        let mut subscription = Subscription {
            id: "s".to_string(),
            node: Arc::new(node),
            stage: Box::new(stage),
            until: None,
            deadline: None,
            remaining: None,
            cursor: None,
            resume_after: None,
            skip_before: None,
            outbox: VecDeque::new(),
            caught_up: false,
            owes_caught_up: false,
            parked: BTreeMap::new(),
            kind_guard: None,
            query: None,
            expiries: None,
            read: None,
        };

        let mut sent = Vec::new();
        for _ in 0..10 {
            if !subscription.has_work() {
                break;
            }
            let (out, ended) = subscription.step(10, Instant::now()).await;
            assert!(!ended);
            sent.extend(out);
        }

        assert_eq!(sent, expected);
    }

    /// A batching subscription whose batch is full while the last one is still unsent is
    /// dropped with `lagged`, like any other that is too far behind.
    #[tokio::test]
    async fn a_full_batch_behind_an_unsent_one_is_lagged() {
        let (_dir, node) = node_with_orders(3).await;

        let mut events = node.read_after(None, None, 3).await.expect("read");
        let mut stage = stage::Batched::with_limit(
            None,
            Duration::from_secs(3600),
            History::Compacted,
            2,
            1 << 20,
        );
        stage.caught_up();
        for event in events.split_off(1) {
            stage.offer(event, Instant::now());
        }
        assert!(stage.full());
        let mut subscription = Subscription {
            id: "s".to_string(),
            node: Arc::new(node),
            stage: Box::new(stage),
            until: None,
            deadline: None,
            remaining: None,
            cursor: None,
            resume_after: None,
            skip_before: None,
            outbox: events.into(),
            caught_up: true,
            owes_caught_up: false,
            parked: BTreeMap::new(),
            kind_guard: None,
            query: None,
            expiries: None,
            read: None,
        };

        let (out, ended) = subscription.step(1, Instant::now()).await;

        assert!(ended);
        assert_eq!(out, vec![subscription.lagged(1)]);
    }

    /// Before the first page, no row has been sent; after a page, every row up to and including
    /// its last has been, and none after it; once live, every row has.
    #[test]
    fn row_sent_follows_the_last_row_sent() {
        assert!(!row_sent(&rows_after(None), "a"));
        let after_m = rows_after(Some("m"));
        assert!(row_sent(&after_m, "a"));
        assert!(row_sent(&after_m, "m"));
        assert!(!row_sent(&after_m, "m0"));
        assert!(!row_sent(&after_m, "z"));
        assert!(row_sent(&RowPhase::Live, "z"));
    }

    /// The deadline is `until` plus the grace period; once it has passed, the wait is zero, and
    /// values at the ends of the range do not overflow.
    #[test]
    fn time_to_deadline_is_until_plus_grace_from_now() {
        let grace = Duration::from_millis(500);
        assert_eq!(
            time_to_deadline(10_000, grace, 9_000),
            Duration::from_millis(1_500)
        );
        assert_eq!(
            time_to_deadline(10_000, grace, 10_400),
            Duration::from_millis(100)
        );
        assert_eq!(time_to_deadline(10_000, grace, 10_500), Duration::ZERO);
        assert_eq!(time_to_deadline(10_000, grace, 20_000), Duration::ZERO);
        assert_eq!(
            time_to_deadline(10_000, Duration::ZERO, 10_000),
            Duration::ZERO
        );
        assert_eq!(
            time_to_deadline(i64::MAX, Duration::MAX, 0),
            Duration::from_millis(i64::MAX as u64)
        );
        assert_eq!(time_to_deadline(i64::MIN, grace, i64::MAX), Duration::ZERO);
    }

    #[test]
    fn since_takes_an_index_a_time_a_duration_or_now() {
        assert_eq!(parse_since("7", 0), Ok(Since::Index(7)));
        assert_eq!(parse_since("now", 0), Ok(Since::Now));
        assert_eq!(
            parse_since("1970-01-01T00:00:01Z", 0),
            Ok(Since::IngestedAt(1_000))
        );
        assert_eq!(parse_since("PT10S", 15_000), Ok(Since::IngestedAt(5_000)));
        for bad in ["", "-1", "Now", "yesterday", "P"] {
            assert!(parse_since(bad, 0).is_err(), "{bad:?}");
        }
        // A bad duration is refused for its own reason.
        let why = bundle::duration::parse("P1M").expect_err("months");
        let error = parse_since("P1M", 0).expect_err("months");
        assert!(error.ends_with(&why.to_string()), "{error}");
    }

    #[test]
    fn an_interval_is_a_duration_longer_than_zero() {
        assert_eq!(parse_interval("PT2S"), Ok(Duration::from_secs(2)));
        for bad in ["PT0S", "2", ""] {
            assert!(parse_interval(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_position_before_an_event_reads_it_first() {
        assert_eq!(position_before((5, 2)), Some((5, 1)));
        assert_eq!(position_before((5, 0)), Some((4, u32::MAX)));
        assert_eq!(position_before((0, 0)), None);
    }

    /// `es-meta-kind` takes exactly `events` and `projections`.
    #[test]
    fn kind_parses_its_two_values() {
        assert_eq!(Kind::parse("events"), Some(Kind::Events));
        assert_eq!(Kind::parse("projections"), Some(Kind::Projections));
        assert!(Kind::parse("Events").is_none());
        assert!(Kind::parse("").is_none());
    }

    /// A projection type contradicts `events`, and an event topic contradicts `projections`.
    #[test]
    fn each_kind_is_contradicted_by_the_other_kind_of_topic() {
        assert!(Kind::Events.contradicted_by(true));
        assert!(!Kind::Events.contradicted_by(false));
        assert!(Kind::Projections.contradicted_by(false));
        assert!(!Kind::Projections.contradicted_by(true));
        assert!(!Kind::Events.contradicted_by_entry(None));
        assert!(!Kind::Projections.contradicted_by_entry(None));
    }

    /// Only a registry write to the guard's own topic that makes it the other kind contradicts
    /// the guard.
    #[test]
    fn a_kind_guard_is_contradicted_only_by_its_own_topic_becoming_the_other_kind() {
        let mut guard = KindGuard::new(Kind::Events, "orders");
        guard.registry_write("orders", false);
        guard.registry_write("widgets", true);
        assert_eq!(guard.check, KindCheck::Holds);
        assert!(!guard.has_work());
        guard.registry_write("orders", true);
        assert_eq!(guard.check, KindCheck::Contradicted);
        assert!(guard.has_work());
    }

    fn registry_upserted(
        projection_type: ProjectionType,
        id: &str,
        body: &[u8],
    ) -> ProjectionWrite {
        ProjectionWrite::Upserted {
            projection_type,
            row: ProjectionRow {
                id: id.to_string(),
                source_index: 1,
                headers: Vec::new(),
                body: body.to_vec(),
                delete_after: None,
                deleted_by: None,
                upserted_at: 0,
                upserted_log_index: 1,
                upserted_part: 0,
            },
        }
    }

    /// Drains `writes` through `pass_feed` into one guard of kind `events` on topic `orders`,
    /// and returns its check.
    fn check_after(writes: Vec<ProjectionWrite>, capacity: usize) -> KindCheck {
        let (sender, mut feed) = broadcast::channel(capacity);
        for write in writes {
            sender.send(Arc::new(write)).expect("send");
        }
        let mut guard = KindGuard::new(Kind::Events, "orders");
        pass_feed(GroupId::nil(), &mut feed, &mut [&mut guard]);
        guard.check
    }

    /// `pass_feed` contradicts a guard only with a registry write to its own topic that makes it
    /// the other kind; it ignores a row of another type with the same id, a delete, and a
    /// registry write to another topic. A registry write that cannot be read, a checkpoint
    /// install, and a lag each ask the guard to look its topic up again.
    #[test]
    fn pass_feed_passes_registry_writes_and_asks_for_rechecks() {
        let registry = ProjectionType::registry;
        let widgets = || ProjectionType::new("widgets").expect("name");
        let projection =
            br#"{"name":"orders","asProjection":true,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#;
        let events =
            br#"{"name":"orders","asProjection":false,"ttl":"PT0.001S","tombstoneTtl":"PT0.001S"}"#;
        assert_eq!(
            check_after(
                vec![
                    registry_upserted(widgets(), "orders", projection),
                    ProjectionWrite::Deleted {
                        projection_type: registry(),
                        id: "orders".to_string(),
                        source_index: 1,
                        deleted_by: "x".to_string(),
                        bypassed: false,
                    },
                    registry_upserted(registry(), "other", projection),
                    registry_upserted(registry(), "orders", events),
                ],
                16
            ),
            KindCheck::Holds
        );
        assert_eq!(
            check_after(
                vec![registry_upserted(registry(), "orders", projection)],
                16
            ),
            KindCheck::Contradicted
        );
        assert_eq!(
            check_after(
                vec![registry_upserted(registry(), "orders", b"not json")],
                16
            ),
            KindCheck::Recheck
        );
        assert_eq!(
            check_after(vec![ProjectionWrite::Replaced], 16),
            KindCheck::Recheck
        );
        let overflow = (0..4)
            .map(|n| registry_upserted(widgets(), &n.to_string(), b"x"))
            .collect();
        assert_eq!(check_after(overflow, 2), KindCheck::Recheck);
    }

    /// A recheck asks a guard that holds to look its topic up again, and does not undo a
    /// contradiction.
    #[test]
    fn a_recheck_does_not_undo_a_contradiction() {
        let mut guard = KindGuard::new(Kind::Projections, "widgets");
        guard.recheck();
        assert_eq!(guard.check, KindCheck::Recheck);
        assert!(guard.has_work());
        guard.registry_write("widgets", false);
        assert_eq!(guard.check, KindCheck::Contradicted);
        guard.recheck();
        assert_eq!(guard.check, KindCheck::Contradicted);
    }

    fn stream(writes: broadcast::Receiver<Arc<ProjectionWrite>>) -> RowStream {
        RowStream::new(
            "s".to_string(),
            GroupId::nil(),
            ProjectionType::new("orders").unwrap(),
            writes,
            None,
        )
    }

    fn row(id: &str) -> ProjectionRow {
        ProjectionRow {
            id: id.to_string(),
            source_index: 1,
            headers: serde_json::to_vec(&Headers::new()).unwrap(),
            body: Vec::new(),
            delete_after: None,
            deleted_by: None,
            upserted_at: 0,
            upserted_log_index: 1,
            upserted_part: 0,
        }
    }

    fn upserted(id: &str) -> Arc<ProjectionWrite> {
        Arc::new(ProjectionWrite::Upserted {
            projection_type: ProjectionType::new("orders").unwrap(),
            row: row(id),
        })
    }

    /// Each document's `es-meta-op`, or its `es-id` if it is a row.
    fn sent(out: &[Vec<u8>]) -> Vec<String> {
        out.iter()
            .map(|bytes| {
                let doc = Document::parse(bytes).unwrap();
                let headers = &doc.headers;
                headers
                    .get(OP)
                    .or_else(|| headers.get(bundle::ES_ID))
                    .unwrap()
                    .to_string()
            })
            .collect()
    }

    /// A subscription that falls behind the feed after `caught-up` is sent `current-rows`,
    /// the current rows, and `caught-up` again.
    #[test]
    fn a_lag_after_caught_up_sends_the_current_rows_again() {
        let (feed, writes) = broadcast::channel(2);
        let mut rows = stream(writes);
        let mut out = Vec::new();
        rows.advance(Some(&[row("a")]), &mut out).unwrap();
        assert_eq!(sent(&out), ["current-rows", "a", "caught-up"]);

        // Three writes overflow a feed that holds two.
        for id in ["b", "c", "d"] {
            feed.send(upserted(id)).unwrap();
        }
        let mut out = Vec::new();
        rows.advance(None, &mut out).unwrap();
        assert!(out.is_empty());
        assert!(rows.has_work());

        let mut out = Vec::new();
        let current = [row("a"), row("b"), row("c"), row("d")];
        rows.advance(Some(&current), &mut out).unwrap();
        assert_eq!(
            sent(&out),
            ["current-rows", "a", "b", "c", "d", "caught-up"]
        );
    }

    /// A lag during the first pass of current rows means that pass gets no `caught-up`; the
    /// second pass starts with `current-rows` and ends with `caught-up`.
    #[test]
    fn a_lag_during_the_current_rows_starts_them_again() {
        let (feed, writes) = broadcast::channel(2);
        let mut rows = stream(writes);
        for id in ["b", "c", "d"] {
            feed.send(upserted(id)).unwrap();
        }
        let mut out = Vec::new();
        rows.advance(Some(&[row("a")]), &mut out).unwrap();
        assert_eq!(sent(&out), ["current-rows", "a"]);

        let mut out = Vec::new();
        let current = [row("a"), row("b"), row("c"), row("d")];
        rows.advance(Some(&current), &mut out).unwrap();
        assert_eq!(
            sent(&out),
            ["current-rows", "a", "b", "c", "d", "caught-up"]
        );
    }

    /// Only a live write through consensus ends the silence that a read mode's idle check
    /// waits for: a cut-off leader still accepts bypassed writes and has its current rows.
    #[test]
    fn only_a_live_consensus_write_ends_a_silence() {
        let (feed, writes) = broadcast::channel(8);
        let mut rows = stream(writes);
        let mut out = Vec::new();
        rows.advance(Some(&[row("a")]), &mut out).unwrap();
        assert!(!rows.heard);

        let mut headers = Headers::new();
        mark_bypassed(&mut headers);
        let bypassed_row = ProjectionRow {
            headers: serde_json::to_vec(&headers).unwrap(),
            ..row("b")
        };
        feed.send(Arc::new(ProjectionWrite::Upserted {
            projection_type: ProjectionType::new("orders").unwrap(),
            row: bypassed_row,
        }))
        .unwrap();
        feed.send(Arc::new(ProjectionWrite::Deleted {
            projection_type: ProjectionType::new("orders").unwrap(),
            id: "a".to_string(),
            source_index: 2,
            deleted_by: "d".to_string(),
            bypassed: true,
        }))
        .unwrap();
        let mut out = Vec::new();
        rows.advance(None, &mut out).unwrap();
        assert_eq!(out.len(), 2);
        assert!(!rows.heard);

        for write in [upserted("c"), deleted("c", 2)] {
            rows.heard = false;
            feed.send(write).unwrap();
            rows.advance(None, &mut Vec::new()).unwrap();
            assert!(rows.heard);
        }
    }

    /// A query for the tests: matches an entry whose `status` is `open`, and selects nothing.
    struct Open;

    impl CompiledQuery for Open {
        fn filters(&self) -> bool {
            true
        }
        fn selects(&self) -> bool {
            false
        }
        fn matches(&self, entry: &serde_json::Value) -> (bool, Vec<String>) {
            (entry["status"] == "open", Vec::new())
        }
        fn select(&self, entry: &serde_json::Value) -> (serde_json::Value, Vec<String>) {
            (entry.clone(), Vec::new())
        }
    }

    fn filtered_stream(writes: broadcast::Receiver<Arc<ProjectionWrite>>) -> RowStream {
        RowStream::new(
            "s".to_string(),
            GroupId::nil(),
            ProjectionType::new("orders").unwrap(),
            writes,
            Some(Arc::new(Open)),
        )
    }

    fn row_with(id: &str, source_index: u64, status: &str) -> ProjectionRow {
        ProjectionRow {
            source_index,
            body: format!(r#"{{"status":"{status}"}}"#).into_bytes(),
            ..row(id)
        }
    }

    fn upserted_with(id: &str, source_index: u64, status: &str) -> Arc<ProjectionWrite> {
        Arc::new(ProjectionWrite::Upserted {
            projection_type: ProjectionType::new("orders").unwrap(),
            row: row_with(id, source_index, status),
        })
    }

    fn deleted(id: &str, source_index: u64) -> Arc<ProjectionWrite> {
        Arc::new(ProjectionWrite::Deleted {
            projection_type: ProjectionType::new("orders").unwrap(),
            id: id.to_string(),
            source_index,
            deleted_by: "d".to_string(),
            bypassed: false,
        })
    }

    /// Each document's `es-meta-op`, or its `es-id` and `es-event-kind` if it is an entry.
    fn kinds(out: &[Vec<u8>]) -> Vec<String> {
        out.iter()
            .map(|bytes| {
                let doc = Document::parse(bytes).unwrap();
                match doc.headers.get(OP) {
                    Some(op) => op.to_string(),
                    None => format!(
                        "{} {}",
                        doc.headers.get(bundle::ES_ID).unwrap(),
                        doc.headers.get(bundle::ES_EVENT_KIND).unwrap()
                    ),
                }
            })
            .collect()
    }

    /// The current rows leave out a row that does not match.
    #[test]
    fn a_filter_leaves_non_matching_rows_out_of_the_current_rows() {
        let (_feed, writes) = broadcast::channel(8);
        let mut rows = filtered_stream(writes);
        let mut out = Vec::new();
        let current = [
            row_with("a", 1, "open"),
            row_with("b", 1, "closed"),
            row_with("c", 1, "open"),
        ];
        rows.advance(Some(&current), &mut out).unwrap();
        assert_eq!(
            kinds(&out),
            [
                "current-rows",
                "a projection-entry.upserted",
                "c projection-entry.upserted",
                "caught-up"
            ]
        );
    }

    /// Entering the filter's view sends an upsert, leaving it sends `left-view` once, and a delete
    /// is sent only for a row that the subscriber has in view.
    #[test]
    fn a_filter_compares_the_old_and_new_row_of_each_write() {
        let (feed, writes) = broadcast::channel(16);
        let mut rows = filtered_stream(writes);
        let mut out = Vec::new();
        rows.advance(Some(&[]), &mut out).unwrap();
        assert_eq!(kinds(&out), ["current-rows", "caught-up"]);

        for write in [
            // Neither the old row nor the new one matches: nothing.
            upserted_with("a", 1, "closed"),
            // Enters the view: an upsert.
            upserted_with("a", 2, "open"),
            // Still matches: another upsert.
            upserted_with("a", 3, "open"),
            // Leaves the view: left-view.
            upserted_with("a", 4, "closed"),
            // Neither matches again: nothing.
            upserted_with("a", 5, "closed"),
            // A delete of a row that is not in view: nothing.
            deleted("a", 6),
            // A delete of a row that is in view: sent.
            upserted_with("b", 1, "open"),
            deleted("b", 2),
        ] {
            feed.send(write).unwrap();
        }
        let mut out = Vec::new();
        rows.advance(None, &mut out).unwrap();
        assert_eq!(
            kinds(&out),
            [
                "a projection-entry.upserted",
                "a projection-entry.upserted",
                "a projection-entry.left-view",
                "b projection-entry.upserted",
                "b projection-entry.deleted",
            ]
        );
        let left_view = Document::parse(&out[2]).unwrap();
        assert_eq!(left_view.headers.get(bundle::ES_SOURCE_INDEX), Some("4"));
        assert!(left_view.body.is_empty());
    }

    /// Without a query, a delete is sent whether or not the subscriber ever saw the row.
    #[test]
    fn without_a_query_every_delete_is_sent() {
        let (feed, writes) = broadcast::channel(16);
        let mut rows = stream(writes);
        let mut out = Vec::new();
        rows.advance(Some(&[]), &mut out).unwrap();
        feed.send(deleted("a", 1)).unwrap();
        let mut out = Vec::new();
        rows.advance(None, &mut out).unwrap();
        assert_eq!(kinds(&out), ["a projection-entry.deleted"]);
    }

    /// A new pass of current rows forgets which rows were in view: the pass sends the matching
    /// rows again, and the subscriber's sweep drops the rest.
    #[test]
    fn a_pass_that_starts_again_forgets_the_rows_in_view() {
        let (feed, writes) = broadcast::channel(2);
        let mut rows = filtered_stream(writes);
        let mut out = Vec::new();
        rows.advance(Some(&[row_with("a", 1, "open")]), &mut out)
            .unwrap();
        assert!(rows.in_view.contains("a"));
        for id in ["x", "y", "z"] {
            feed.send(upserted_with(id, 1, "closed")).unwrap();
        }
        let mut out = Vec::new();
        rows.advance(None, &mut out).unwrap();
        assert!(rows.in_view.is_empty());
        // The row left the view while the subscriber was behind; the new pass does not send it,
        // and no left-view follows.
        let mut out = Vec::new();
        rows.advance(Some(&[row_with("a", 2, "closed")]), &mut out)
            .unwrap();
        assert_eq!(kinds(&out), ["current-rows", "caught-up"]);
    }
}
