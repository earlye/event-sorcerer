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
//! ([`DeliveryStage::wake_at`]), and the socket calls [`DeliveryStage::wake`] then, once it has
//! sent what the stage released before. [`Topic`] and [`WholeGroup`] pass everything they are
//! offered. [`Batched`] holds a batch and drops the events that a later one in it supersedes
//! (`docs/adr/0037-superseded-events-are-dropped-from-batches.md`).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::time::Duration;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::storage::event_store::Position;
use event_sorcerer_sdk::storage::StoredEvent;
use tokio::time::Instant;

/// The most events that a [`Batched`] stage holds before its batch is full.
const MAX_BATCH_EVENTS: usize = 10_000;

/// The bytes of headers and bodies at which a [`Batched`] stage's batch is full. The event that
/// reaches it can take the batch past it.
const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;

pub(crate) trait DeliveryStage: Send {
    /// The topic whose events this stage is offered, or `None` for every topic in the group. The
    /// store read is narrowed to it, so the stage is never offered an event outside it.
    fn topic(&self) -> Option<&str>;

    /// Offered the next committed event. Returns the events to deliver now, in order.
    fn offer(&mut self, event: StoredEvent, now: Instant) -> Vec<StoredEvent>;

    /// Is the stage collecting a batch, rather than returning what it is offered? While it is,
    /// it may drop an event because of a later one, so it must only be offered events that the
    /// subscriber would be sent.
    fn holds(&self) -> bool {
        false
    }

    /// Is the batch full? A full stage must not be offered another event until it is woken.
    fn full(&self) -> bool {
        false
    }

    /// The position of the first event that the stage holds, if it holds any.
    fn first_held(&self) -> Option<Position> {
        None
    }

    /// When this stage next wants [`Self::wake`] called, if it holds anything.
    fn wake_at(&self) -> Option<Instant> {
        None
    }

    /// Called at or after [`Self::wake_at`]. Returns the held events to deliver now, in order.
    fn wake(&mut self, _now: Instant) -> Vec<StoredEvent> {
        Vec::new()
    }

    /// The subscription's history is done. Returns the held events to deliver before
    /// `caught-up`, in order.
    fn caught_up(&mut self) -> Vec<StoredEvent> {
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

/// What batched delivery does with a subscription's history (`es-meta-history`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum History {
    /// The whole history is one batch, subject to the batch limit.
    Compacted,
    /// The history passes through, and batching starts after it.
    Full,
}

/// Two events with equal compaction ids are about the same thing: topic, `es-event-kind` and
/// `es-compaction-key`.
type CompactionId = (String, String, String);

/// Batched delivery: holds events for an interval, drops those that a later one supersedes, and
/// releases the rest in log order.
///
/// An event supersedes an older one with the same [`CompactionId`] only if it is kept at least as
/// long. Otherwise it could expire first, and a subscriber that then resubscribed could be left
/// without the older one, which the log still held.
pub(crate) struct Batched {
    topic: Option<String>,
    interval: Duration,
    /// `None` once the history is done.
    history: Option<History>,
    max_events: usize,
    max_bytes: usize,
    held: BTreeMap<Position, StoredEvent>,
    /// The positions of the held events of each compaction id, in log order. None of them
    /// outlives one before it, so those that a new event outlives are at the end.
    survivors: HashMap<CompactionId, Vec<Position>>,
    bytes: usize,
    /// When the batch is to be released: the interval after its first event, or at once when it
    /// is full. `None` while nothing is held, and during a compacted history that is not full.
    due: Option<Instant>,
}

impl Batched {
    pub(crate) fn new(topic: Option<String>, interval: Duration, history: History) -> Self {
        Self::with_limit(topic, interval, history, MAX_BATCH_EVENTS, MAX_BATCH_BYTES)
    }

    pub(super) fn with_limit(
        topic: Option<String>,
        interval: Duration,
        history: History,
        max_events: usize,
        max_bytes: usize,
    ) -> Self {
        Batched {
            topic,
            interval,
            history: Some(history),
            max_events,
            max_bytes,
            held: BTreeMap::new(),
            survivors: HashMap::new(),
            bytes: 0,
            due: None,
        }
    }

    fn release(&mut self) -> Vec<StoredEvent> {
        self.survivors.clear();
        self.bytes = 0;
        self.due = None;
        std::mem::take(&mut self.held).into_values().collect()
    }
}

/// The event's `es-compaction-key`, if it has a non-empty one.
fn compaction_key(event: &StoredEvent) -> Option<String> {
    let headers: Headers<'static> = serde_json::from_slice(&event.headers).ok()?;
    headers
        .get(bundle::ES_COMPACTION_KEY)
        .filter(|key| !key.is_empty())
        .map(str::to_string)
}

/// Is `newer` kept at least as long as `older`?
fn outlives(newer: &StoredEvent, older: &StoredEvent) -> bool {
    match (newer.delete_after, older.delete_after) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(newer), Some(older)) => newer >= older,
    }
}

fn size(event: &StoredEvent) -> usize {
    event.headers.len() + event.body.len()
}

impl DeliveryStage for Batched {
    fn topic(&self) -> Option<&str> {
        self.topic.as_deref()
    }

    fn offer(&mut self, event: StoredEvent, now: Instant) -> Vec<StoredEvent> {
        if self.history == Some(History::Full) {
            return vec![event];
        }
        let position = (event.log_index, event.part);
        if let Some(key) = compaction_key(&event) {
            let id = (event.topic.clone(), event.event_kind.clone(), key);
            let survivors = self.survivors.entry(id).or_default();
            while let Some(older) = survivors.last() {
                if !self
                    .held
                    .get(older)
                    .is_some_and(|older| outlives(&event, older))
                {
                    break;
                }
                if let Some(older) = self.held.remove(older) {
                    self.bytes -= size(&older);
                }
                survivors.pop();
            }
            survivors.push(position);
        }
        self.bytes += size(&event);
        self.held.insert(position, event);
        if self.full() {
            self.due = Some(now);
        } else if self.history.is_none() && self.due.is_none() {
            // `None` for an interval too long to add to the clock: only a full batch or the end
            // of the subscription releases it.
            self.due = now.checked_add(self.interval);
        }
        Vec::new()
    }

    fn holds(&self) -> bool {
        self.history != Some(History::Full)
    }

    fn full(&self) -> bool {
        self.held.len() >= self.max_events || self.bytes >= self.max_bytes
    }

    fn first_held(&self) -> Option<Position> {
        self.held.keys().next().copied()
    }

    fn wake_at(&self) -> Option<Instant> {
        self.due
    }

    fn wake(&mut self, _now: Instant) -> Vec<StoredEvent> {
        self.release()
    }

    fn caught_up(&mut self) -> Vec<StoredEvent> {
        self.history = None;
        self.release()
    }

    fn finish(&mut self) -> Vec<StoredEvent> {
        self.release()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use event_sorcerer_sdk::bundle::PartSpan;

    const SECOND: Duration = Duration::from_secs(1);

    fn event(index: u64, topic: &str, kind: &str, key: Option<&str>) -> StoredEvent {
        let mut headers = Headers::new();
        if let Some(key) = key {
            headers.push(bundle::ES_COMPACTION_KEY, key.to_string());
        }
        StoredEvent {
            id: index.to_string(),
            log_index: index,
            part: 0,
            topic: topic.to_string(),
            event_kind: kind.to_string(),
            headers: serde_json::to_vec(&headers).expect("headers"),
            span: PartSpan::new(0, 0, 0).expect("span"),
            body: Vec::new(),
            ingested_at: 0,
            delete_after: None,
        }
    }

    fn keyed(index: u64, key: &str) -> StoredEvent {
        event(index, "t", "k", Some(key))
    }

    fn indexes(events: Vec<StoredEvent>) -> Vec<u64> {
        events.into_iter().map(|event| event.log_index).collect()
    }

    /// A stage whose history is done.
    fn live(max_events: usize, max_bytes: usize) -> Batched {
        let mut stage =
            Batched::with_limit(None, SECOND, History::Compacted, max_events, max_bytes);
        assert!(stage.caught_up().is_empty());
        stage
    }

    fn offer(stage: &mut Batched, events: impl IntoIterator<Item = StoredEvent>) {
        for event in events {
            assert!(stage.offer(event, Instant::now()).is_empty());
        }
    }

    #[test]
    fn a_later_event_supersedes_only_the_same_topic_kind_and_key() {
        let mut stage = live(100, 1 << 20);
        offer(
            &mut stage,
            [
                keyed(1, "a"),
                keyed(2, "b"),
                event(3, "other", "k", Some("a")),
                event(4, "t", "other", Some("a")),
                event(5, "t", "k", None),
                event(6, "t", "k", None),
                event(7, "t", "k", Some("")),
                event(8, "t", "k", Some("")),
                keyed(9, "a"),
            ],
        );
        assert_eq!(stage.first_held(), Some((2, 0)));
        assert_eq!(indexes(stage.finish()), [2, 3, 4, 5, 6, 7, 8, 9]);
        assert!(stage.finish().is_empty());
    }

    #[test]
    fn a_newer_event_that_expires_sooner_supersedes_nothing() {
        let expiring = |index, delete_after| StoredEvent {
            delete_after,
            ..keyed(index, "a")
        };
        let mut stage = live(100, 1 << 20);
        offer(&mut stage, [expiring(1, None), expiring(2, Some(10))]);
        assert_eq!(indexes(stage.finish()), [1, 2]);
        offer(&mut stage, [expiring(3, Some(10)), expiring(4, Some(9))]);
        assert_eq!(indexes(stage.finish()), [3, 4]);
        offer(&mut stage, [expiring(5, Some(10)), expiring(6, Some(10))]);
        assert_eq!(indexes(stage.finish()), [6]);
        offer(&mut stage, [expiring(7, Some(10)), expiring(8, None)]);
        assert_eq!(indexes(stage.finish()), [8]);
    }

    /// A newer event that expires sooner than an older one does not shield the older one from a
    /// still newer event that outlives both.
    #[test]
    fn an_event_supersedes_every_older_one_that_it_outlives() {
        let expiring = |index, delete_after| StoredEvent {
            delete_after,
            ..keyed(index, "a")
        };
        let mut stage = live(100, 1 << 20);
        offer(
            &mut stage,
            [expiring(1, None), expiring(2, Some(10)), expiring(3, None)],
        );
        assert_eq!(indexes(stage.finish()), [3]);
        offer(
            &mut stage,
            [
                expiring(4, None),
                expiring(5, Some(10)),
                expiring(6, Some(20)),
            ],
        );
        assert_eq!(indexes(stage.finish()), [4, 6]);
    }

    #[test]
    fn superseded_events_do_not_count_toward_the_bytes() {
        let sized = |index| StoredEvent {
            body: vec![0; 100],
            ..keyed(index, "a")
        };
        let mut stage = live(100, 1 << 20);
        offer(&mut stage, (1..=10).map(sized));
        assert_eq!(stage.bytes, size(&sized(10)));
    }

    #[test]
    fn a_batch_is_due_an_interval_after_its_first_event() {
        let mut stage = live(100, 1 << 20);
        assert_eq!(stage.wake_at(), None);
        let start = Instant::now();
        assert!(stage.offer(keyed(1, "a"), start).is_empty());
        assert!(stage.offer(keyed(2, "a"), start + SECOND / 2).is_empty());
        assert_eq!(stage.wake_at(), Some(start + SECOND));
        assert_eq!(indexes(stage.wake(start + SECOND)), [2]);
        assert_eq!(stage.wake_at(), None);
    }

    #[test]
    fn a_batch_is_full_by_count_or_by_bytes_and_is_then_due_at_once() {
        let mut stage = live(2, 1 << 20);
        let start = Instant::now();
        assert!(stage.offer(keyed(1, "a"), start).is_empty());
        assert!(stage.offer(keyed(2, "a"), start).is_empty());
        assert!(!stage.full(), "a superseded event frees its place");
        assert!(stage.offer(keyed(3, "b"), start).is_empty());
        assert!(stage.full());
        assert_eq!(stage.wake_at(), Some(start));

        let mut stage = live(100, 1);
        offer(&mut stage, [keyed(1, "a")]);
        assert!(stage.full());
        assert_eq!(indexes(stage.wake(Instant::now())), [1]);
        assert!(!stage.full());
    }

    /// A compacted history waits for `caught-up`, not for the interval.
    #[test]
    fn a_compacted_history_is_released_when_caught_up() {
        let mut stage = Batched::new(None, SECOND, History::Compacted);
        offer(&mut stage, [keyed(1, "a"), keyed(2, "b"), keyed(3, "a")]);
        assert!(stage.holds());
        assert_eq!(stage.wake_at(), None);
        assert_eq!(indexes(stage.caught_up()), [2, 3]);
    }

    #[test]
    fn a_full_history_passes_through_and_batching_starts_after_it() {
        let mut stage = Batched::new(None, SECOND, History::Full);
        assert!(!stage.holds());
        for index in [1, 2] {
            let released = stage.offer(keyed(index, "a"), Instant::now());
            assert_eq!(indexes(released), [index]);
        }
        assert!(stage.caught_up().is_empty());
        assert!(stage.holds());
        offer(&mut stage, [keyed(3, "a"), keyed(4, "a")]);
        assert_eq!(indexes(stage.finish()), [4]);
    }
}
