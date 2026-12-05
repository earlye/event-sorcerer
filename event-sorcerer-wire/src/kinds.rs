//! The event kinds that event-sorcerer defines, as opposed to the kinds that applications make
//! up: the closed list of system kinds ([`SystemKind`]), and the prefix reserved for the
//! WebSocket's subscription control documents ([`SUBSCRIPTION_KIND_PREFIX`]).
//!
//! A system kind is one that the engine, or a piece of event-sorcerer that ships beside it,
//! gives a meaning to. Clients may still publish some of them, such as projection writes and
//! topic declarations. Which kinds a client may publish is the optional allow-list's business
//! (`docs/adr/0009-publish-checks-are-optional-middleware.md`), not this list's.
//!
//! The modules that act on each kind re-export its constant: `topic` here, and
//! `event_sorcerer_sdk::{ttl, evict, group_config}` and `event_sorcerer_sdk_metrics::sample`.

use std::fmt;

/// Declares a topic: `{ name, asProjection?, ttlMillis?, tombstoneTtlMillis? }`, published on
/// the group-topic. `tombstoneTtlMillis` is allowed only with `asProjection: true`.
pub const TOPIC_CREATED: &str = "topic.created";

/// Changes a declared topic's TTLs: `{ name, ttlMillis, tombstoneTtlMillis? }`, published on the
/// group-topic. A `null` `ttlMillis` clears the TTL. An absent `tombstoneTtlMillis` keeps the
/// tombstone TTL and a `null` one clears it; it is allowed only on a projection type.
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

/// The kind prefix of the WebSocket's subscription control documents (`caught-up`,
/// `current-rows`, `end` and `error`), which a client sees as events of kind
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
/// The list is closed in the sense that a kind added later is unknown to code built against this
/// version: it reads as an application's kind there.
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
}

impl SystemKind {
    /// Every system kind.
    pub const ALL: [SystemKind; 13] = [
        SystemKind::TopicCreated,
        SystemKind::TopicChanged,
        SystemKind::ProjectionEntryUpserted,
        SystemKind::ProjectionEntryDeleted,
        SystemKind::ProjectionEntryTtlChunk,
        SystemKind::EventsTtlChunk,
        SystemKind::EventsEvictImmediately,
        SystemKind::EventsEvictChunk,
        SystemKind::EventsEvictProgress,
        SystemKind::EventsEvictCompleted,
        SystemKind::GroupConfigured,
        SystemKind::GroupCreated,
        SystemKind::MetricsSampled,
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
            SystemKind::EventsEvictImmediately => EVENTS_EVICT_IMMEDIATELY,
            SystemKind::EventsEvictChunk => EVENTS_EVICT_CHUNK,
            SystemKind::EventsEvictProgress => EVENTS_EVICT_PROGRESS,
            SystemKind::EventsEvictCompleted => EVENTS_EVICT_COMPLETED,
            SystemKind::GroupConfigured => GROUP_CONFIGURED,
            SystemKind::GroupCreated => GROUP_CREATED,
            SystemKind::MetricsSampled => METRICS_SAMPLED,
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
