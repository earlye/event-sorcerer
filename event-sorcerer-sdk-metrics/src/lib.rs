//! Metrics as events for `event-sorcerer-sdk` groups, opt-in.
//!
//! An embedder that wants metrics depends on this crate and starts its pieces for each group it
//! hosts; one that does not pays nothing at run time
//! (`docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`).
//! The crate uses only the SDK's public API: `node.raft.metrics()`, `node.submit_bundle()`,
//! `node.read_after()`, `node.lookup_topic()` and `node.read_projection_page()`.
//!
//! - [`spawn_emitter`] runs on every node. It samples the node on a timer and on role, leader
//!   and membership transitions, and writes each sample as a `metrics.sampled` event to
//!   `es-topic: metrics` in the node's group ([`sample`] documents the event). Each sample
//!   carries an `es-ttl` of 14 days by default ([`EmitterConfig::sample_ttl`]).
//! - [`MetricsForwarder`] delivers a bundle to the group's leader, since only the leader can
//!   write. [`LocalForwarder`] works only on the leader; an embedder with a network transport
//!   supplies one that reaches the leader from a follower.
//! - [`spawn_health_projector`] folds the `metrics.samples` topic into each node's current health
//!   and keeps one row per node in the `metrics.health` projection, which it declares itself
//!   ([`health`] documents the rows). Only the in-group [`ProjectionSink`] needs the group's
//!   topic registry, and it writes nothing without one; a projector with only a [`ConsoleSink`]
//!   reads samples and writes lines without it. The embedder decides where it runs: on any node whatever its role
//!   ([`always`]), with a forwarder that reaches the leader, or only while its node leads
//!   ([`while_leader`]). Several nodes may run it at once. It delivers verdicts to
//!   [`HealthSink`]s: the in-group [`ProjectionSink`], a [`BroadcastSink`], or a [`ConsoleSink`]
//!   ([`sink`]); a timer marks silent nodes down for the sinks that do not order by
//!   `last_applied`.
//!
//! Neither the emitter nor the health projector writes anything until its node has applied the
//! group's `bootstrapped` fact, which `apply()` records with the group's first application
//! entry. Only that entry may declare the topic registry, so a sample written first would stop
//! the operator's bootstrap bundle from declaring it ([`bootstrap`] documents the wait). Metrics
//! are for watching groups that are running, not for debugging a group that cannot get past
//! bootstrap, so a group that nothing has written to reports no metrics, by design.

pub mod bootstrap;
pub mod emitter;
pub mod forwarder;
pub mod health;
pub mod sample;
pub mod sink;

pub use emitter::spawn_emitter;
pub use emitter::EmitterConfig;
pub use emitter::EmitterHandle;
pub use forwarder::check_outcomes;
pub use forwarder::is_routine;
pub use forwarder::AlreadyReported;
pub use forwarder::LocalForwarder;
pub use forwarder::MetricsForwarder;
pub use forwarder::NoLeader;
pub use forwarder::LOCAL_TIMEOUT;
pub use health::always;
pub use health::spawn_health_projector;
pub use health::spawn_health_projector_with_sinks;
pub use health::while_leader;
pub use health::ActivePredicate;
pub use health::Clock;
pub use health::Folded;
pub use health::HealthConfig;
pub use health::HealthFold;
pub use health::HealthProjectorHandle;
pub use health::HealthRecord;
pub use health::HealthRows;
pub use health::NodeHealth;
pub use health::ProjectionSink;
pub use health::Status;
pub use health::SystemClock;
pub use health::DEFAULT_LAGGING_ENTRIES;
pub use health::HEALTH_TOPIC;
pub use sample::LeaderView;
pub use sample::MemberReplication;
pub use sample::Membership;
pub use sample::Role;
pub use sample::Sample;
pub use sample::Trigger;
pub use sample::DEFAULT_SAMPLE_TTL;
pub use sample::METRICS_SAMPLED;
pub use sample::METRICS_TOPIC;
pub use sink::BroadcastSink;
pub use sink::ConsoleSink;
pub use sink::HealthChange;
pub use sink::HealthSink;
