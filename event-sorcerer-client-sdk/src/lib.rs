//! A thin client for a remote event-sorcerer instance, over the instance's one multiplexed
//! WebSocket, `GET /ws/v1` (`docs/adr/0012-one-multiplexed-websocket-per-client.md`).
//!
//! [`Connection`] is the thin tier: the wire protocol and nothing more. It keeps no local log,
//! supplies no `es-positions` entry of its own, and its publishes fail when the connection is
//! down. With the `apprentice` cargo feature (on by default), `Connection::apprentice` makes an
//! `Apprentice`, the apprentice tier described under "Apprentice" below, which is ephemeral by
//! default and durable when it is given a journal. The crate depends on `event-sorcerer-wire`
//! for the codec, and never on the engine. This crate's documentation is the reference for its
//! API; clients in other languages follow it.
//!
//! # Connecting
//!
//! [`connect`] opens one [`Connection`] to an instance. It covers every group on the instance, so
//! each call names its group.
//!
//! # Events
//!
//! Every event has a kind, and the kind decides which of three families it is in:
//!
//! - [`MetaKind`]: the `es.subscription.*` kinds of the control documents that the server
//!   sends about a subscription. A [`MetaEvent`] is not in any log, so it has no `es-id`, log
//!   index, `es-positions` or ingestion time of its own. [`MetaEvent::EventExpired`] names the
//!   id and position of the event that expired. Nothing can publish a meta event: the server
//!   rejects every published kind under `es.subscription.`, and this crate's publishing calls
//!   take only a [`Publishable`].
//! - [`SystemKind`]: the closed list of kinds that event-sorcerer defines, such as projection
//!   writes and topic declarations. A [`SystemEvent`] is in the log. Clients may publish some of
//!   them.
//! - [`UserKind`]: every other kind, which applications make up. A [`UserEvent`] is in the log.
//!
//! [`Event`] is the union of the three, and is what a subscription delivers. [`Publishable`] is the
//! union of the last two, and is what the publishing calls take.
//!
//! A system kind that the server gains after this crate was built is delivered as a
//! [`UserEvent`], because this crate cannot tell it from an application's kind.
//!
//! # Building events
//!
//! Start from [`event`] for a user kind, [`system_event`] for a system kind, or [`project_event`]
//! and [`delete_projection_entry`] for projection writes; add [`EventBuilder::link`]s and an
//! [`EventBuilder::body`]; set its retention with [`EventBuilder::ttl`], where `None` means never
//! and leaving it unset is an error; then [`EventBuilder::build`]. A projection write needs no
//! ttl. A built event gets a fresh UUIDv7 `es-id` unless [`EventBuilder::id`] gives one.
//!
//! # Publishing
//!
//! [`Connection::send_events`] publishes one event, or several as one atomic bundle, and returns
//! what became of each. A bundle that the group rejects still returns `Ok`;
//! [`Published::into_result`] turns it into an error.
//!
//! # Subscribing
//!
//! [`Connection::subscribe`] opens a [`Subscription`] to one topic or a whole group, as a
//! **consumer**: a UUID that the caller chooses, whose position the server remembers across
//! connections. A subscription starts after the highest event that its consumer acked. Delivery is
//! at least once: the serving instance may not have applied the latest acks yet.
//! [`Connection::subscribe_rows`] opens one to the rows of a projection type, with no consumer.
//! Read a subscription as a [`futures::Stream`], with a callback through
//! [`Subscription::notify_to`], or by polling [`Subscription::pending_event`].
//! [`Subscription::ack`] and [`Subscription::nack`] report whether a delivered event was handled,
//! with follow-on events committed in the same bundle.
//!
//! A subscription is a local read unless [`SubscribeOptions::read`], or
//! [`Connection::subscribe_rows_with`], asks for a stronger [`ReadMode`]. The instance can then
//! redirect the subscription to the group's leader, and this crate follows.
//!
//! # Acks
//!
//! An ack or nack is a [`SystemEvent`] of kind [`SystemKind::Ack`] or [`SystemKind::Nack`], on
//! the group's reserved topic [`ACKS_TOPIC`] (`es.acks`), which links to the acked event under
//! [`ACKED_LINK`]. Every group has `es.acks` without declaring it, and the server accepts acks and
//! nacks only there, and nothing else there. So a subscription to the acked event's topic never
//! delivers the ack; a subscription to `es.acks`, or to the whole group, does. An ack or nack
//! cannot itself be acked, so a whole-group subscriber that acks everything does not loop. An ack
//! or nack names the subscription's consumer in the header `es-consumer`, and an ack raises that
//! consumer's position to the acked event's. A nack does not move it.
//!
//! # Apprentice
//!
//! An `Apprentice` (feature `apprentice`) has the same `send_events` and `subscribe_rows` as
//! [`Connection`]. Its `subscribe` is async and fails with `SubscribeError`, where
//! `Connection::subscribe` is synchronous. The caller picks the tier by which one it builds. Its
//! subscriptions read as a [`futures::Stream`], by `pending_event`, or by `notify_to`, all through
//! the window, and have `ack` and `nack`. An ack or nack, with its follow-on events, goes straight to
//! the connection: it has no `es-positions` entry of the apprentice's and is not kept in the
//! window. It keeps an in-memory, bounded **window** of the events that it published and
//! received, and acts as a single-voter group of its own, under a UUIDv7 group id. Made with
//! `Connection::apprentice`, it is ephemeral: it mints the group id when it is made, and nothing
//! survives the process. Made with `Connection::apprentice_with_journal`, it is durable: the group
//! id, the position counter and the published events that the server has not answered survive a
//! restart, as the `Journal` records them.
//!
//! - Each window entry has a counter that only grows and is independent of the entry's place in
//!   the window, so a position never repeats after an eviction.
//! - Publishing appends to the window, then sends upstream. The event stays until the server
//!   answers, never merely until it is sent. Each published event carries a real `es-positions`
//!   entry (group, counter, part 0, topic, and both timestamps) that is valid for the session
//!   only, or with a journal across restarts. Nobody can resolve it, because the upstream never
//!   dials a client. A publish that fails without an answer, or that the server refuses as
//!   `Internal` or `Unavailable`, leaves its events in the window, and `Apprentice::drain` sends
//!   them again. `drain` leaves alone events that another send is still waiting on, so it does
//!   not send a bundle twice at once. An event whose answer is unreadable three times is given
//!   up and released as if answered, because sending again does not fix an answer that this
//!   crate cannot read; each of those sends returns [`PublishError::BadReply`], and the give-up
//!   is logged as a warning. An event whose own `es-positions` does not parse is refused with
//!   `PublishError::MalformedPositions`, instead of having its header replaced.
//! - `Apprentice::send_events` is synchronous: it appends to the window, sends upstream, and
//!   awaits the upstream's answer before it returns. The window keeps events until they are
//!   answered so that `drain` can send them again; it does not decouple the caller from the
//!   upstream. `PublishError::BufferFull` therefore arises from concurrent sends, or from
//!   unanswered events that failed sends left in the window.
//! - Follow-on events and acks sent through `ApprenticeSubscription::ack`, `nack` and
//!   `notify_to` go straight upstream, as the thin client does. They are not appended to the
//!   window, get no `es-positions` entry from the apprentice's group, are not subject to
//!   `BufferFull`, and are not kept for `drain`. A caller who needs ordering must await
//!   `send_events` (and `drain` after a failure) before it acks, because an ack can reach the
//!   upstream ahead of an earlier send that failed. A background drain, and ack and nack as
//!   event builders, are tracked in
//!   `issues/issue-01a27d22-b84d-71af-b9e6-3f72eb6df661-apprentice-background-drain-and-ack-builders.md`.
//! - The bound has no default. `Connection::apprentice` takes the initial target bound, and
//!   `Apprentice::set_target_bound` changes it. The smallest bound is 1: 0 is raised to 1.
//!   Raising the target grows the window at once. Lowering it shrinks the window lazily: each
//!   eviction lowers the current bound by one, instead of freeing a slot, until the current
//!   bound equals the target.
//! - Unacked published events are never evicted: a publish into a window full of them fails with
//!   `PublishError::BufferFull`. Received events that a subscription has not yet read are never
//!   evicted either: the apprentice stops reading that subscription's upstream queue until space
//!   frees. Events that have been read, and published ones that the server answered, are evicted
//!   oldest first.
//! - Two consequences of those rules are deliberate. A `LocalCursor` that is alive but not read
//!   holds every published event that it has not read, so a program that makes one and never
//!   reads it fills the window, and publishes then fail with `PublishError::BufferFull`: drop
//!   a cursor that is not in use. And the window is shared by every subscription of the
//!   apprentice, so one subscription that is not polled keeps its received events in the
//!   window, which can stall the other subscriptions and publishes, until it is polled or
//!   dropped.
//! - A cursor that missed events that were already evicted when it started, such as a
//!   `LocalCursor` made after published events were answered and evicted, gets
//!   `LocalItem::Lagged` with the number of events that it missed.
//!
//! The wire protocol has no way to ask the server to pause a subscription, so "stops reading"
//! means that the apprentice stops taking events off the connection's queue for that
//! subscription, after holding one event outside the window. They wait in that queue, in
//! memory, which has no size limit. A meta event, the end of the subscription, or a lost
//! connection that comes next in the queue is yielded even when the window is full; one that
//! comes behind queued events is seen after those events have been read.
//!
//! ```no_run
//! use event_sorcerer_client_sdk as es;
//! use futures::StreamExt;
//!
//! # async fn example(group: es::GroupId) -> Result<(), Box<dyn std::error::Error>> {
//! let connection = es::connect("http://localhost:8080").await?;
//!
//! let placed = es::event(es::UserKind::new("order.placed")?, "orders")
//!     .body(r#"{"order":42}"#)
//!     .ttl(None) // keep it until the topic's and group's limits apply; `Some(duration)` asks for less
//!     .build()?;
//! // `into_result` turns a bundle that the group rejected into an error.
//! connection.send_events(group, vec![placed.into()]).await?.into_result()?;
//!
//! // Keep the consumer's id, and subscribe as it again to resume after what it acked.
//! let consumer = uuid::Uuid::now_v7();
//! let mut orders =
//!     connection.subscribe(group, consumer, "orders", es::SubscribeOptions::default())?;
//! while let Some(event) = orders.next().await {
//!     match event? {
//!         // The ack goes to `es.acks`, so this subscription does not receive it.
//!         es::Event::User(event) => {
//!             orders.ack(&event, Vec::new()).await?.into_result()?;
//!         }
//!         es::Event::Meta(meta) => println!("{}", meta.kind()),
//!         es::Event::System(_) => {}
//!     }
//! }
//! # Ok(())
//! # }
//! ```

#[cfg(feature = "apprentice")]
mod apprentice;
mod connection;
mod event;
mod kind;
mod protocol;

#[cfg(feature = "apprentice")]
pub use apprentice::Apprentice;
#[cfg(feature = "apprentice")]
pub use apprentice::ApprenticeSubscription;
#[cfg(feature = "apprentice")]
pub use apprentice::Journal;
#[cfg(feature = "apprentice")]
pub use apprentice::JournalEntry;
#[cfg(feature = "apprentice")]
pub use apprentice::JournalError;
#[cfg(feature = "apprentice")]
pub use apprentice::JournalErrorKind;
#[cfg(feature = "apprentice")]
pub use apprentice::JournalFuture;
#[cfg(feature = "apprentice")]
pub use apprentice::JournalRecord;
#[cfg(feature = "apprentice")]
pub use apprentice::JournalState;
#[cfg(feature = "apprentice")]
pub use apprentice::JournalSubscription;
#[cfg(feature = "apprentice")]
pub use apprentice::LocalCursor;
#[cfg(feature = "apprentice")]
pub use apprentice::LocalItem;
#[cfg(feature = "apprentice")]
pub use apprentice::MemoryJournal;
#[cfg(feature = "apprentice")]
pub use apprentice::SubscribeError;
#[cfg(feature = "apprentice")]
pub use apprentice::Windowed;
pub use connection::check_instance_url;
pub use connection::connect;
pub use connection::ConnectError;
pub use connection::Connection;
pub use connection::ConnectionError;
pub use connection::Notifier;
pub use connection::NotifyError;
pub use connection::PublishError;
pub use connection::Scope;
pub use connection::Since;
pub use connection::SubscribeOptions;
pub use connection::Subscription;
pub use connection::Until;
pub use event::delete_projection_entry;
pub use event::event;
pub use event::project_event;
pub use event::system_event;
pub use event::AckOrNack;
pub use event::ErrorCode;
pub use event::Event;
pub use event::EventBuilder;
pub use event::LogEvent;
pub use event::MetaEvent;
pub use event::MissingTtl;
#[cfg(feature = "apprentice")]
pub use event::PartsError;
pub use event::Publishable;
pub use event::ServerError;
pub use event::SystemEvent;
pub use event::UserEvent;
pub use event::ACKED_LINK;
pub use event::ACKS_TOPIC;
pub use event_sorcerer_wire::read::ReadMode;
pub use event_sorcerer_wire::read::ReadOptions;
pub use event_sorcerer_wire::GroupId;
pub use event_sorcerer_wire::Headers;
pub use event_sorcerer_wire::PositionEntry;
pub use kind::KindError;
pub use kind::LogKind;
pub use kind::MetaKind;
pub use kind::SystemKind;
pub use kind::UserKind;
pub use protocol::Outcome;
pub use protocol::PartOutcome;
pub use protocol::Published;
