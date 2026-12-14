//! A thin client for a remote event-sorcerer instance, over the instance's one multiplexed
//! WebSocket, `GET /ws/v1` (`docs/adr/0012-one-multiplexed-websocket-per-client.md`).
//!
//! It is the wire protocol and nothing more: it keeps no local log, supplies no `es-positions`
//! entry of its own, and its publishes fail when the connection is down. It depends on
//! `event-sorcerer-wire` for the codec, and never on the engine. This crate's documentation is the
//! reference for its API; clients in other languages follow it.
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
//! - [`MetaKind`]: the four `es.subscription.*` kinds of the control documents that the server
//!   sends about a subscription. A [`MetaEvent`] is not in any log, so it has no `es-id`, log
//!   index, `es-positions` or ingestion time. Nothing can publish one: the server rejects every
//!   published kind under `es.subscription.`, and this crate's publishing calls take only a
//!   [`Publishable`].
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

mod connection;
mod event;
mod kind;
mod protocol;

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
pub use event::Publishable;
pub use event::ServerError;
pub use event::SystemEvent;
pub use event::UserEvent;
pub use event::ACKED_LINK;
pub use event::ACKS_TOPIC;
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
