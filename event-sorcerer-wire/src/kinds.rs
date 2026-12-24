//! The event kinds that event-sorcerer defines, as opposed to the kinds that applications make
//! up: the closed list of system kinds ([`SystemKind`]), the prefix reserved for the WebSocket's
//! subscription control documents ([`SUBSCRIPTION_KIND_PREFIX`]), and the reserved topic that
//! acks and nacks live on ([`ACKS_TOPIC`]).
//!
//! A system kind is one that the engine, or a piece of event-sorcerer that ships beside it,
//! gives a meaning to. Clients may still publish some of them, such as projection writes and
//! topic declarations. Which kinds a client may publish is the optional allow-list's business
//! (`docs/adr/0009-publish-checks-are-optional-middleware.md`), not this list's.
//!
//! The modules that act on each kind re-export its constant: `topic` here, and
//! `event_sorcerer_sdk::{ttl, evict, group_config}` and `event_sorcerer_sdk_metrics::sample`.

use std::fmt;

/// Declares a topic: `{ name, asProjection?, ttl, tombstoneTtl, consensus? }`, published on the
/// group-topic. Both TTLs are required on every topic, each an ISO 8601 duration such as `"P7D"`
/// or `null` for never. `consensus: "bypass"` is allowed only with `asProjection: true`.
pub const TOPIC_CREATED: &str = "topic.created";

/// Changes a declared topic's TTLs: `{ name, ttl, tombstoneTtl?, recalculateExisting? }`,
/// published on the group-topic. An absent `tombstoneTtl` leaves the topic's tombstone TTL
/// unchanged, and `null` sets it to never. `ttl` is required, and `null` sets it to never. A
/// [`crate::topic::RecalculateExisting`] also changes the `delete_after` of the rows already
/// stored, through [`TOPIC_TTL_RECALC_CHUNK`] entries.
pub const TOPIC_CHANGED: &str = "topic.changed";

/// Replaces the row for its `es-id` in its `es-topic`'s projection table, under the
/// [`crate::ES_SOURCE_INDEX`] ordering guard. Its headers and body are the entity.
pub const PROJECTION_ENTRY_UPSERTED: &str = "projection-entry.upserted";

/// Replaces the row for its `es-id` in its `es-topic`'s projection table with a tombstone, under
/// the [`crate::ES_SOURCE_INDEX`] ordering guard. Its body is ignored, and it needs
/// [`crate::ES_DELETED_BY`]. The tombstone keeps the delete's source index, so a later upsert
/// with a lower one is a no-op, and readers never see it.
pub const PROJECTION_ENTRY_DELETED: &str = "projection-entry.deleted";

/// TTL eviction from one projection type's table. Produced only by the cluster; applied and
/// discarded, never stored.
pub const PROJECTION_ENTRY_TTL_CHUNK: &str = "projection-entry.ttl_chunk";

/// TTL eviction from the event store. Produced only by the cluster; applied and discarded, never
/// stored.
pub const EVENTS_TTL_CHUNK: &str = "events.ttl_chunk";

/// One bounded step of an ongoing TTL recalculation, which a `topic.changed` with
/// `recalculateExisting` starts. Produced only by the cluster; applied and discarded, never
/// stored, like an eviction chunk.
pub const TOPIC_TTL_RECALC_CHUNK: &str = "topic.ttl_recalc_chunk";

/// Written on the group-topic by the recalculation chunk that finishes its recalculation. Stored.
pub const TOPIC_TTL_RECALC_COMPLETED: &str = "topic.ttl_recalc_completed";

/// A chain purge request: purge one chain. Stored.
pub const EVENTS_EVICT_IMMEDIATELY: &str = "events.evict_immediately";

/// One bounded step of a chain purge. Applied and discarded, never stored, like a TTL chunk.
pub const EVENTS_EVICT_CHUNK: &str = "events.evict_chunk";

/// Written by a chain purge chunk that deleted something. Stored.
pub const EVENTS_EVICT_PROGRESS: &str = "events.evict_progress";

/// Written by the chain purge chunk that left the chain empty, after that chunk's progress event
/// if it deleted anything. Stored.
pub const EVENTS_EVICT_COMPLETED: &str = "events.evict_completed";

/// Sets one group configuration key. Stored like any event, and upserts its key when it lands.
pub const GROUP_CONFIGURED: &str = "group.configured";

/// Records a group's creation. Its `es-id` is the group's own id.
pub const GROUP_CREATED: &str = "group.created";

/// One metrics sample from a member, published by `event-sorcerer-sdk-metrics`
/// (`docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`).
/// The engine gives it no meaning, but the health projector does.
pub const METRICS_SAMPLED: &str = "metrics.sampled";

/// A subscriber's report that it handled the event that the part's [`ACKED_LINK`] link names.
/// Published only on [`ACKS_TOPIC`], with an empty body, and naming the consumer that sent it in
/// [`crate::ES_CONSUMER`]. Applying it raises that consumer's position in
/// [`crate::topic::CONSUMERS_TYPE`] to the acked event's
/// (`docs/adr/0025-consumer-positions-are-derived-from-acks-in-apply.md`).
pub const ACK: &str = "ack";

/// A subscriber's report that it did not handle the event that the part's [`ACKED_LINK`] link
/// names. Published only on [`ACKS_TOPIC`], and naming its consumer, like [`ACK`]. It does not
/// move the consumer's position.
pub const NACK: &str = "nack";

/// The reserved topic that eviction requests, progress and completion events are stored in, and
/// the label on an eviction chunk (`event_sorcerer_sdk::evict`).
///
/// Unlike the label on a TTL chunk (`event_sorcerer_sdk::ttl::chunk_bundle`), this one names a
/// real stream: the request is the lasting record of a purge once its ongoing-purges row is gone,
/// and the topic's retention governs it.
pub const EVICT_TOPIC: &str = "es.evict";

/// The reserved topic, in every group, that [`ACK`] and [`NACK`] events are stored in. It accepts
/// no other kind. Gate 1 enforces both directions ([`crate::validate::gate_one`]). Like the evict
/// topic `es.evict`, it exists in every group without being declared, so it never gets a registry
/// row or a topic TTL, and no `topic.created` may name it.
///
/// Acks are kept off the acked event's topic so that a subscriber to that topic does not receive
/// them, and so cannot ack its own acks.
pub const ACKS_TOPIC: &str = "es.acks";

/// The `es-links` name under which an [`ACK`] or [`NACK`] names the event that it is about.
pub const ACKED_LINK: &str = "acks";

/// Is `kind` [`ACK`] or [`NACK`]?
pub fn is_ack_kind(kind: &str) -> bool {
    kind == ACK || kind == NACK
}

/// The kind prefix of the WebSocket's subscription control documents (`caught-up`,
/// `current-rows`, `end`, `error` and `event-expired`), which a client sees as events of kind
/// `es.subscription.caught-up` and so on. Gate 1 rejects every published part whose kind starts
/// with it ([`crate::validate::gate_one`]), so that no logged event can pass for one.
pub const SUBSCRIPTION_KIND_PREFIX: &str = "es.subscription.";

/// Is `kind` under [`SUBSCRIPTION_KIND_PREFIX`]?
pub fn is_subscription_kind(kind: &str) -> bool {
    kind.starts_with(SUBSCRIPTION_KIND_PREFIX)
}

/// One of the closed list of system event kinds. Its [`Display`](fmt::Display) form is the
/// `es-event-kind` value.
///
/// Code built against this version reads a system kind added later as an application's kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SystemKind {
    /// [`TOPIC_CREATED`]
    TopicCreated,
    /// [`TOPIC_CHANGED`]
    TopicChanged,
    /// [`PROJECTION_ENTRY_UPSERTED`]
    ProjectionEntryUpserted,
    /// [`PROJECTION_ENTRY_DELETED`]
    ProjectionEntryDeleted,
    /// [`PROJECTION_ENTRY_TTL_CHUNK`]
    ProjectionEntryTtlChunk,
    /// [`EVENTS_TTL_CHUNK`]
    EventsTtlChunk,
    /// [`TOPIC_TTL_RECALC_CHUNK`]
    TopicTtlRecalcChunk,
    /// [`TOPIC_TTL_RECALC_COMPLETED`]
    TopicTtlRecalcCompleted,
    /// [`EVENTS_EVICT_IMMEDIATELY`]
    EventsEvictImmediately,
    /// [`EVENTS_EVICT_CHUNK`]
    EventsEvictChunk,
    /// [`EVENTS_EVICT_PROGRESS`]
    EventsEvictProgress,
    /// [`EVENTS_EVICT_COMPLETED`]
    EventsEvictCompleted,
    /// [`GROUP_CONFIGURED`]
    GroupConfigured,
    /// [`GROUP_CREATED`]
    GroupCreated,
    /// [`METRICS_SAMPLED`]
    MetricsSampled,
    /// [`ACK`]
    Ack,
    /// [`NACK`]
    Nack,
}

impl SystemKind {
    /// Every system kind.
    pub const ALL: [SystemKind; 17] = [
        SystemKind::TopicCreated,
        SystemKind::TopicChanged,
        SystemKind::ProjectionEntryUpserted,
        SystemKind::ProjectionEntryDeleted,
        SystemKind::ProjectionEntryTtlChunk,
        SystemKind::EventsTtlChunk,
        SystemKind::TopicTtlRecalcChunk,
        SystemKind::TopicTtlRecalcCompleted,
        SystemKind::EventsEvictImmediately,
        SystemKind::EventsEvictChunk,
        SystemKind::EventsEvictProgress,
        SystemKind::EventsEvictCompleted,
        SystemKind::GroupConfigured,
        SystemKind::GroupCreated,
        SystemKind::MetricsSampled,
        SystemKind::Ack,
        SystemKind::Nack,
    ];

    /// The `es-event-kind` value.
    pub fn as_str(self) -> &'static str {
        match self {
            SystemKind::TopicCreated => TOPIC_CREATED,
            SystemKind::TopicChanged => TOPIC_CHANGED,
            SystemKind::ProjectionEntryUpserted => PROJECTION_ENTRY_UPSERTED,
            SystemKind::ProjectionEntryDeleted => PROJECTION_ENTRY_DELETED,
            SystemKind::ProjectionEntryTtlChunk => PROJECTION_ENTRY_TTL_CHUNK,
            SystemKind::EventsTtlChunk => EVENTS_TTL_CHUNK,
            SystemKind::TopicTtlRecalcChunk => TOPIC_TTL_RECALC_CHUNK,
            SystemKind::TopicTtlRecalcCompleted => TOPIC_TTL_RECALC_COMPLETED,
            SystemKind::EventsEvictImmediately => EVENTS_EVICT_IMMEDIATELY,
            SystemKind::EventsEvictChunk => EVENTS_EVICT_CHUNK,
            SystemKind::EventsEvictProgress => EVENTS_EVICT_PROGRESS,
            SystemKind::EventsEvictCompleted => EVENTS_EVICT_COMPLETED,
            SystemKind::GroupConfigured => GROUP_CONFIGURED,
            SystemKind::GroupCreated => GROUP_CREATED,
            SystemKind::MetricsSampled => METRICS_SAMPLED,
            SystemKind::Ack => ACK,
            SystemKind::Nack => NACK,
        }
    }

    /// The system kind whose `es-event-kind` value is `kind`, or `None` if `kind` is not one.
    pub fn parse(kind: &str) -> Option<SystemKind> {
        SystemKind::ALL.into_iter().find(|k| k.as_str() == kind)
    }
}

impl fmt::Display for SystemKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_system_kind_parses_back_from_its_value() {
        for kind in SystemKind::ALL {
            assert_eq!(SystemKind::parse(kind.as_str()), Some(kind));
        }
        assert_eq!(SystemKind::parse("test.happened"), None);
        assert_eq!(SystemKind::parse("es.evict"), None);
        assert_eq!(SystemKind::parse(ACKS_TOPIC), None);
    }

    #[test]
    fn only_ack_and_nack_are_ack_kinds() {
        for kind in SystemKind::ALL {
            assert_eq!(
                is_ack_kind(kind.as_str()),
                matches!(kind, SystemKind::Ack | SystemKind::Nack),
                "{kind}"
            );
        }
        assert!(!is_ack_kind("acks"));
    }

    #[test]
    fn system_kinds_are_distinct_and_outside_the_subscription_prefix() {
        let mut values: Vec<_> = SystemKind::ALL.iter().map(|k| k.as_str()).collect();
        values.sort_unstable();
        values.dedup();
        assert_eq!(values.len(), SystemKind::ALL.len());
        assert!(values.iter().all(|v| !is_subscription_kind(v)));
    }
}
