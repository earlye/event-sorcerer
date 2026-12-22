//! The journal that makes an [`Apprentice`](crate::Apprentice) durable.
//!
//! The apprentice keeps its window in memory. A [`Journal`] records the few facts that must
//! outlive a restart, and the apprentice reads them back once, at construction, with
//! [`Journal::load`]:
//!
//! - the apprentice's group id, so that the `es-positions` entries that it adds keep naming the
//!   same group;
//! - `next_counter`, so that positions made after a restart do not collide with earlier ones;
//! - every published event that the server has not answered, with its bundle, so that
//!   [`Apprentice::drain`](crate::Apprentice::drain) can send it again;
//! - the target bound;
//! - what the apprentice was asked to subscribe with, so that the caller can subscribe again.
//!
//! Cursors, eviction counts, wakers and received events are not journaled. A received event is
//! delivered again after a restart, because the consumer's position is on the server.
//!
//! These records are awaited, so the call that makes them returns only after they are durable:
//! the group id and the first target bound, which the constructor writes; each subscription,
//! which [`Apprentice::subscribe`](crate::Apprentice::subscribe) writes; and the record of the
//! events of each [`Apprentice::send_events`](crate::Apprentice::send_events), which it writes
//! before it sends them. The other records (`Released`, `Unreadable`, and the `TargetBound`
//! from [`Apprentice::set_target_bound`](crate::Apprentice::set_target_bound)) are queued and
//! written afterwards, in order, by a task of their own. So a crash can
//! lose a removal and send an acked event again. Delivery is at least once.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::PoisonError;

use event_sorcerer_wire::GroupId;
use uuid::Uuid;

use crate::connection::Scope;
use crate::connection::SubscribeOptions;
use crate::event::Publishable;

/// What kind of failure a [`JournalError`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum JournalErrorKind {
    /// Reading or writing the store failed.
    Io,
    /// The store holds a value that cannot be read back.
    Corrupt,
    /// The journal, or the task that writes it, is closed or has stopped.
    Closed,
}

/// A journal operation that failed. It carries a kind and text, so a journal for any store can
/// return one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalError {
    kind: JournalErrorKind,
    message: String,
}

impl JournalError {
    pub fn new(kind: JournalErrorKind, message: impl Into<String>) -> JournalError {
        JournalError {
            kind,
            message: message.into(),
        }
    }

    /// What kind of failure it is.
    pub fn kind(&self) -> JournalErrorKind {
        self.kind
    }

    /// What went wrong.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for JournalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the apprentice's journal failed: {}", self.message)
    }
}

impl std::error::Error for JournalError {}

/// What a journal operation returns. Boxed so that [`Journal`] can be used as a trait object.
pub type JournalFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, JournalError>> + Send + 'a>>;

/// A published event that the server has not answered.
#[derive(Clone, Debug, PartialEq)]
pub struct JournalEntry {
    /// The event's counter in the apprentice's window, which is also its `es-positions` index.
    pub counter: u64,
    /// The group that the event was published to.
    pub group: GroupId,
    /// The counter of the first event of the bundle that the event was sent in.
    pub bundle: u64,
    /// The event, with the `es-positions` entry that the apprentice added.
    pub event: Publishable,
    /// How many unreadable answers the event got.
    pub unreadable: u32,
}

/// A subscription that the apprentice was asked to make. A subscription to rows has no consumer,
/// and is not journaled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalSubscription {
    pub group: GroupId,
    pub consumer: Uuid,
    pub scope: Scope,
    pub options: SubscribeOptions,
}

/// What a journal holds.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct JournalState {
    /// The apprentice's group id. `None` in a journal that nothing was written to.
    pub group: Option<GroupId>,
    /// The target bound that was last set.
    pub target_bound: Option<usize>,
    /// The counter that the next published event takes.
    pub next_counter: u64,
    /// The published events that the server has not answered, oldest first. The apprentice sorts
    /// them by counter, and raises `next_counter` above the last of them, when it loads them, so
    /// a journal need not enforce that.
    pub unanswered: Vec<JournalEntry>,
    /// The subscriptions that the apprentice was asked to make.
    pub subscriptions: Vec<JournalSubscription>,
}

/// One change to what a journal holds.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum JournalRecord {
    /// The apprentice's group id.
    Group(GroupId),
    /// The target bound.
    TargetBound(usize),
    /// Events were published and are unanswered. `next_counter` is the counter after the last.
    Published {
        next_counter: u64,
        entries: Vec<JournalEntry>,
    },
    /// The events with these counters were answered, or given up. A counter that the journal
    /// does not hold is ignored.
    Released { counters: Vec<u64> },
    /// The event with this counter got `count` unreadable answers so far. A counter that the
    /// journal does not hold is ignored.
    Unreadable { counter: u64, count: u32 },
    /// The apprentice was asked to subscribe. Recording the same subscription again changes
    /// nothing.
    Subscribed(JournalSubscription),
}

impl JournalRecord {
    /// The variant and its counters, for a log line. It leaves out event contents.
    pub(crate) fn summary(&self) -> String {
        match self {
            JournalRecord::Group(group) => format!("Group({group})"),
            JournalRecord::TargetBound(bound) => format!("TargetBound({bound})"),
            JournalRecord::Published {
                next_counter,
                entries,
            } => {
                let counters: Vec<u64> = entries.iter().map(|e| e.counter).collect();
                format!("Published(next_counter {next_counter}, counters {counters:?})")
            }
            JournalRecord::Released { counters } => format!("Released(counters {counters:?})"),
            JournalRecord::Unreadable { counter, count } => {
                format!("Unreadable(counter {counter}, count {count})")
            }
            JournalRecord::Subscribed(subscription) => format!(
                "Subscribed(group {}, consumer {})",
                subscription.group, subscription.consumer
            ),
        }
    }
}

impl JournalState {
    /// Applies `record`, as a journal that keeps this state in memory does.
    pub(crate) fn apply(&mut self, record: JournalRecord) {
        match record {
            JournalRecord::Group(group) => self.group = Some(group),
            JournalRecord::TargetBound(bound) => self.target_bound = Some(bound),
            JournalRecord::Published {
                next_counter,
                entries,
            } => {
                self.next_counter = self.next_counter.max(next_counter);
                for entry in entries {
                    match self
                        .unanswered
                        .binary_search_by_key(&entry.counter, |e| e.counter)
                    {
                        Ok(at) => self.unanswered[at] = entry,
                        Err(at) => self.unanswered.insert(at, entry),
                    }
                }
            }
            JournalRecord::Released { counters } => {
                self.unanswered.retain(|e| !counters.contains(&e.counter));
            }
            JournalRecord::Unreadable { counter, count } => {
                if let Some(entry) = self.unanswered.iter_mut().find(|e| e.counter == counter) {
                    entry.unreadable = count;
                }
            }
            JournalRecord::Subscribed(subscription) => {
                if !self.subscriptions.contains(&subscription) {
                    self.subscriptions.push(subscription);
                }
            }
        }
    }
}

/// The durable store behind an [`Apprentice`](crate::Apprentice). An implementation must accept
/// calls from several tasks at once, and must have written a record when its `append` returns.
pub trait Journal: Send + Sync + 'static {
    /// What the journal holds. Called once, when the apprentice is made.
    fn load(&self) -> JournalFuture<'_, JournalState>;

    /// Records `record`.
    fn append(&self, record: JournalRecord) -> JournalFuture<'_, ()>;
}

/// A [`Journal`] that keeps its state in memory. It does not survive the process, but it can be
/// shared by a second apprentice in the same process, which is how tests restart one.
#[derive(Debug, Default)]
pub struct MemoryJournal {
    state: Mutex<JournalState>,
}

impl MemoryJournal {
    pub fn new() -> MemoryJournal {
        MemoryJournal::default()
    }

    /// A copy of what the journal holds.
    pub fn state(&self) -> JournalState {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Journal for MemoryJournal {
    fn load(&self) -> JournalFuture<'_, JournalState> {
        Box::pin(async move { Ok(self.state()) })
    }

    fn append(&self, record: JournalRecord) -> JournalFuture<'_, ()> {
        Box::pin(async move {
            self.state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .apply(record);
            Ok(())
        })
    }
}
