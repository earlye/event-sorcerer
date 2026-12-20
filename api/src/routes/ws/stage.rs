//! Delivery stages: which committed events a subscription delivers, and when.
//!
//! Each subscription owns one stage. The socket offers it the events that the subscription's
//! store reads return, in log order, with the current time, and the stage answers with the events
//! to deliver now. It may pass an event straight through, drop it, or hold it and release it
//! later. It must release events in the order that it was offered them, and must never release an
//! event that it was not offered: inventing events is a projector's job
//! (`docs/adr/0012-one-multiplexed-websocket-per-client.md`). The subscription's cursor moves past
//! every event offered, so an event that a stage drops or holds is not read again.
//!
//! A stage that holds events names the instant at which it next wants to run
//! ([`DeliveryStage::wake_at`]), and the socket calls [`DeliveryStage::wake`] then. The two stages
//! here pass everything they are offered. Compaction stages, which hold and drop, are tracked in
//! `issues/issue-01a23da3-31de-7895-b4aa-48a9615038cf-delivery-time-subscription-compaction.md`.

use event_sorcerer_sdk::storage::StoredEvent;
use tokio::time::Instant;

pub(crate) trait DeliveryStage: Send {
    /// The topic whose events this stage is offered, or `None` for every topic in the group. The
    /// store read is narrowed to it, so the stage is never offered an event outside it.
    fn topic(&self) -> Option<&str>;

    /// Offered the next committed event. Returns the events to deliver now, in order.
    fn offer(&mut self, event: StoredEvent, now: Instant) -> Vec<StoredEvent>;

    /// When this stage next wants [`Self::wake`] called, if it holds anything.
    fn wake_at(&self) -> Option<Instant> {
        None
    }

    /// Called at or after [`Self::wake_at`]. Returns the held events to deliver now, in order.
    fn wake(&mut self, _now: Instant) -> Vec<StoredEvent> {
        Vec::new()
    }

    /// The subscription has reached its `until` bound. Returns every event still held, in order.
    fn finish(&mut self) -> Vec<StoredEvent> {
        Vec::new()
    }
}

/// Every event in one topic.
pub(crate) struct Topic(pub String);

impl DeliveryStage for Topic {
    fn topic(&self) -> Option<&str> {
        Some(&self.0)
    }

    fn offer(&mut self, event: StoredEvent, _now: Instant) -> Vec<StoredEvent> {
        vec![event]
    }
}

/// Every event in the group, in every topic.
pub(crate) struct WholeGroup;

impl DeliveryStage for WholeGroup {
    fn topic(&self) -> Option<&str> {
        None
    }

    fn offer(&mut self, event: StoredEvent, _now: Instant) -> Vec<StoredEvent> {
        vec![event]
    }
}
