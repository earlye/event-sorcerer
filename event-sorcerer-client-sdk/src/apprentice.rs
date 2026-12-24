//! The apprentice tier: [`Apprentice`], an in-memory bounded window of the events that it
//! published and received, in front of a [`Connection`]. It is ephemeral when made with
//! `Connection::apprentice`, and durable when made with `Connection::apprentice_with_journal`,
//! which keeps the facts that must survive a restart in a [`Journal`]. The crate documentation
//! describes the behaviour; [`Window`] is the logic, kept free of I/O so that it can be tested
//! alone.
//!
//! Two properties of the publishing path are easy to miss:
//!
//! - `Apprentice::send_events` is synchronous. It appends to the window, sends upstream, and
//!   awaits the upstream's answer before it returns. The window keeps events until they are
//!   answered so that `drain` can send them again; it does not decouple the caller from the
//!   upstream. `PublishError::BufferFull` therefore arises from concurrent sends, or from
//!   unanswered events that failed sends left behind.
//! - Follow-ons and acks sent through `ApprenticeSubscription::ack`, `nack` and `notify_to` go
//!   straight upstream, as the thin client does. They are not appended to the window, get no
//!   `es-positions` entry from the apprentice's group, are not subject to `BufferFull`, and are
//!   not kept for `drain`. A caller who needs ordering must await `send_events` (and `drain`
//!   after a failure) before it acks, because an ack can reach the upstream ahead of an earlier
//!   send that failed.
//!
//! A background drain, and ack and nack as event builders, are tracked in
//! `issues/issue-01a27d22-b84d-71af-b9e6-3f72eb6df661-apprentice-background-drain-and-ack-builders.md`.

mod journal;

use std::collections::HashMap;
use std::collections::VecDeque;
use std::fmt;
use std::ops::Deref;
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use event_sorcerer_wire::GroupId;
use event_sorcerer_wire::PositionEntry;
use futures::Stream;
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::connection::notify_loop;
use crate::connection::Connection;
use crate::connection::ConnectionError;
use crate::connection::Notifier;
use crate::connection::PublishError;
use crate::connection::Scope;
use crate::connection::SubscribeOptions;
use crate::connection::Subscription;
use crate::event::AckOrNack;
use crate::event::ErrorCode;
use crate::event::Event;
use crate::event::LogEvent;
use crate::event::Publishable;
use crate::kind::LogKind;
use crate::protocol::Published;
use event_sorcerer_wire::read::ReadOptions;

pub use journal::Journal;
pub use journal::JournalEntry;
pub use journal::JournalError;
pub use journal::JournalErrorKind;
pub use journal::JournalFuture;
pub use journal::JournalRecord;
pub use journal::JournalState;
pub use journal::JournalSubscription;
pub use journal::MemoryJournal;

/// Whose events an entry is, and so which cursors read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Feed {
    /// Events that this apprentice published.
    Published,
    /// Events that one subscription received, named by its cursor.
    Received(u64),
}

/// The smallest bound. A window of 0 could hold no event, so no publish or receive could ever
/// succeed; a bound of 0 is raised to this.
const MIN_BOUND: usize = 1;

/// The number of unreadable answers to one published event after which the event is given up. An
/// unreadable answer is probably a mismatch with the server that sending again does not fix. At
/// this many, the event is released as if answered and `drain` no longer sends it.
const BAD_REPLY_LIMIT: u32 = 3;

/// Where a published event stands with the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Publication {
    /// The server has not answered it.
    Unanswered {
        /// A send of it is waiting for its answer.
        in_flight: bool,
        /// How many unreadable answers it got.
        unreadable: u32,
    },
    /// The server has answered it, or it was given up.
    Answered,
}

/// Where an entry came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    Published(Publication),
    /// Received by the subscription with this cursor.
    Received(u64),
}

struct Entry<T> {
    counter: u64,
    source: Source,
    item: T,
}

impl<T> Entry<T> {
    fn feed(&self) -> Feed {
        match self.source {
            Source::Published(_) => Feed::Published,
            Source::Received(cursor) => Feed::Received(cursor),
        }
    }

    /// Whether this is a published event that the server has not answered.
    fn is_unanswered(&self) -> bool {
        matches!(
            self.source,
            Source::Published(Publication::Unanswered { .. })
        )
    }
}

/// What became of one send of published events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// The server answered, with a result or a refusal.
    Answered,
    /// The server answered, but the answer could not be read.
    Unreadable,
    /// No usable answer: the connection was lost, the send was cancelled, or the server refused
    /// with an error that can pass (`Internal`, which can come after a commit, or `Unavailable`).
    None,
}

struct Cursor {
    feed: Feed,
    /// The counter that the cursor reads from next.
    next: u64,
    /// Events of the feed that were already evicted when the cursor started.
    pending_lag: u64,
}

/// What a cursor read.
#[derive(Debug, PartialEq, Eq)]
enum Read<T> {
    Lagged(u64),
    Item { counter: u64, item: T },
}

/// The window is full of entries that cannot be evicted.
#[derive(Debug, PartialEq, Eq)]
struct Full;

/// The bounded local stream, and the cursors that read it.
struct Window<T> {
    entries: VecDeque<Entry<T>>,
    next_counter: u64,
    target_bound: usize,
    current_bound: usize,
    cursors: HashMap<u64, Cursor>,
    next_cursor: u64,
    /// How many entries of each feed have been evicted, ever.
    evicted: HashMap<Feed, u64>,
    /// Subscriptions that wait for the window to change.
    wakers: Vec<Waker>,
    /// Wakers that a change has released. [`Locked`] wakes them after the lock is let go.
    released: Vec<Waker>,
}

impl<T: Clone> Window<T> {
    fn new(target_bound: usize) -> Window<T> {
        let target_bound = target_bound.max(MIN_BOUND);
        Window {
            entries: VecDeque::new(),
            next_counter: 0,
            target_bound,
            current_bound: target_bound,
            cursors: HashMap::new(),
            next_cursor: 0,
            evicted: HashMap::new(),
            wakers: Vec::new(),
            released: Vec::new(),
        }
    }

    /// Puts back published events that the server had not answered, as ones that no send waits
    /// on, and raises `next_counter` to at least the given one.
    fn restore(&mut self, next_counter: u64, entries: impl IntoIterator<Item = (u64, T, u32)>) {
        let mut entries: Vec<_> = entries.into_iter().collect();
        entries.sort_by_key(|(counter, _, _)| *counter);
        for (counter, item, unreadable) in entries {
            self.entries.push_back(Entry {
                counter,
                source: Source::Published(Publication::Unanswered {
                    in_flight: false,
                    unreadable,
                }),
                item,
            });
            self.next_counter = self.next_counter.max(counter + 1);
        }
        self.next_counter = self.next_counter.max(next_counter);
    }

    /// Sets the bound that the window moves toward. A higher one applies at once; a lower one
    /// applies as evictions happen, one slot each.
    fn set_target_bound(&mut self, target: usize) {
        let target = target.max(MIN_BOUND);
        self.target_bound = target;
        if target > self.current_bound {
            self.current_bound = target;
        }
        self.wake();
    }

    /// Starts a cursor on the published events, or on a new received feed. A cursor misses the
    /// events of its feed that were evicted before it started, and reads [`Read::Lagged`] first.
    fn register(&mut self, published: bool) -> u64 {
        let id = self.next_cursor;
        self.next_cursor += 1;
        let feed = if published {
            Feed::Published
        } else {
            Feed::Received(id)
        };
        let pending_lag = self.evicted.get(&feed).copied().unwrap_or(0);
        self.cursors.insert(
            id,
            Cursor {
                feed,
                next: 0,
                pending_lag,
            },
        );
        id
    }

    fn unregister(&mut self, cursor: u64) {
        if let Some(removed) = self.cursors.remove(&cursor) {
            if matches!(removed.feed, Feed::Received(_)) {
                self.evicted.remove(&removed.feed);
            }
        }
        self.wake();
    }

    fn evictable(&self, entry: &Entry<T>) -> bool {
        if entry.is_unanswered() {
            return false;
        }
        let feed = entry.feed();
        !self
            .cursors
            .values()
            .any(|c| c.feed == feed && c.next <= entry.counter)
    }

    /// Evicts the oldest evictable entry. While the current bound is above the target, the slot
    /// is given up instead of freed.
    fn evict_oldest(&mut self) -> bool {
        let Some(index) = self.entries.iter().position(|e| self.evictable(e)) else {
            return false;
        };
        let entry = self.entries.remove(index).expect("the index is in range");
        let feed = entry.feed();
        // A feed whose subscription is gone has no cursor left to start late, so it needs no count.
        let feed_is_live = match feed {
            Feed::Published => true,
            Feed::Received(id) => self.cursors.contains_key(&id),
        };
        if feed_is_live {
            *self.evicted.entry(feed).or_default() += 1;
        }
        if self.current_bound > self.target_bound {
            self.current_bound -= 1;
        }
        true
    }

    fn make_room(&mut self) -> Result<(), Full> {
        while self.entries.len() >= self.current_bound {
            if !self.evict_oldest() {
                return Err(Full);
            }
        }
        Ok(())
    }

    /// Whether `count` events could be appended one after another, without changing the window.
    /// Appending adds entries that cannot be evicted, or that the appender's own cursor reads
    /// later, so which existing entries can be evicted does not change while it appends. The
    /// evictions that the appends take, oldest first, are counted instead of made. While the
    /// window is shrinking, each eviction gives up a slot, so room can take several evictions.
    fn can_push(&self, count: usize) -> bool {
        let mut evictable = self.entries.iter().filter(|e| self.evictable(e)).count();
        let mut len = self.entries.len();
        let mut bound = self.current_bound;
        for _ in 0..count {
            while len >= bound {
                if evictable == 0 {
                    return false;
                }
                evictable -= 1;
                len -= 1;
                if bound > self.target_bound {
                    bound -= 1;
                }
            }
            len += 1;
        }
        true
    }

    /// Whether a received event could be stored now.
    fn can_accept(&self) -> bool {
        self.can_push(1)
    }

    fn push(&mut self, source: Source, make: impl FnOnce(u64) -> T) -> Result<u64, Full> {
        self.make_room()?;
        let counter = self.next_counter;
        self.next_counter += 1;
        self.entries.push_back(Entry {
            counter,
            source,
            item: make(counter),
        });
        Ok(counter)
    }

    /// Appends a published event, whose item is made from its counter.
    fn push_published(&mut self, make: impl FnOnce(u64) -> T) -> Result<u64, Full> {
        let unanswered = Publication::Unanswered {
            in_flight: false,
            unreadable: 0,
        };
        self.push(Source::Published(unanswered), make)
    }

    /// Appends an event that `cursor`'s subscription received.
    fn push_received(&mut self, cursor: u64, item: T) -> Result<u64, Full> {
        self.push(Source::Received(cursor), |_| item)
    }

    /// Marks published events as having a send that waits for its answer.
    fn mark_in_flight(&mut self, counters: &[u64]) {
        for entry in &mut self.entries {
            if let Source::Published(Publication::Unanswered { in_flight, .. }) = &mut entry.source
            {
                if counters.contains(&entry.counter) {
                    *in_flight = true;
                }
            }
        }
    }

    /// Ends a send of published events. An answered event can be evicted. An event whose answer
    /// was unreadable [`BAD_REPLY_LIMIT`] times is given up, and can be evicted too. Any other
    /// event can be sent again.
    ///
    /// Returns what a journal should record of the change.
    fn settle(&mut self, counters: &[u64], answer: Answer) -> Vec<JournalRecord> {
        let mut released = Vec::new();
        let mut records = Vec::new();
        for entry in &mut self.entries {
            let counter = entry.counter;
            if !counters.contains(&counter) {
                continue;
            }
            let Source::Published(publication) = &mut entry.source else {
                continue;
            };
            let Publication::Unanswered {
                in_flight,
                unreadable,
            } = publication
            else {
                continue;
            };
            *in_flight = false;
            let answered = match answer {
                Answer::Answered => true,
                Answer::Unreadable => {
                    *unreadable += 1;
                    let given_up = *unreadable >= BAD_REPLY_LIMIT;
                    if given_up {
                        tracing::warn!(
                            counter,
                            "giving up on a published event after {BAD_REPLY_LIMIT} unreadable answers"
                        );
                    }
                    given_up
                }
                Answer::None => false,
            };
            if answered {
                *publication = Publication::Answered;
                released.push(counter);
            } else if answer == Answer::Unreadable {
                if let Publication::Unanswered { unreadable, .. } = publication {
                    records.push(JournalRecord::Unreadable {
                        counter,
                        count: *unreadable,
                    });
                }
            }
        }
        self.wake();
        if !released.is_empty() {
            records.push(JournalRecord::Released { counters: released });
        }
        records
    }

    /// The published events that the server has not answered and that no send waits on, oldest
    /// first. They are marked in flight, so that no other send takes them.
    fn claim_unsent(&mut self) -> Vec<(u64, T)> {
        let mut claimed = Vec::new();
        for entry in &mut self.entries {
            if let Source::Published(Publication::Unanswered { in_flight, .. }) = &mut entry.source
            {
                if !*in_flight {
                    *in_flight = true;
                    claimed.push((entry.counter, entry.item.clone()));
                }
            }
        }
        claimed
    }

    /// The next thing that `cursor` has not read, if there is one.
    fn read(&mut self, cursor: u64) -> Option<Read<T>> {
        let state = self.cursors.get_mut(&cursor)?;
        if state.pending_lag > 0 {
            return Some(Read::Lagged(std::mem::take(&mut state.pending_lag)));
        }
        let (feed, next) = (state.feed, state.next);
        let entry = self
            .entries
            .iter()
            .find(|e| e.feed() == feed && e.counter >= next)?;
        let read = Read::Item {
            counter: entry.counter,
            item: entry.item.clone(),
        };
        if let Some(state) = self.cursors.get_mut(&cursor) {
            state.next = entry.counter + 1;
        }
        // Reading may have made an entry evictable, which lets a stalled subscription go on.
        self.wake();
        Some(read)
    }

    fn park(&mut self, waker: &Waker) {
        if !self.wakers.iter().any(|w| w.will_wake(waker)) {
            self.wakers.push(waker.clone());
        }
    }

    /// Releases the parked wakers. They are woken once the lock is let go, not here.
    fn wake(&mut self) {
        self.released.append(&mut self.wakers);
    }
}

/// What the apprentice's window holds.
#[derive(Clone)]
enum Stored {
    Published {
        group: GroupId,
        /// The counter of the bundle's first event, which names the bundle.
        bundle: u64,
        event: Publishable,
    },
    Received(Event),
}

/// What `append` kept in the window.
struct Appended {
    counters: Vec<u64>,
    /// The events to send, with their `es-positions` entries.
    positioned: Vec<Publishable>,
    /// What the journal should hold of them. `None` without a journal.
    record: Option<JournalRecord>,
}

/// A bundle that was published and not yet answered.
struct Unsent {
    group: GroupId,
    bundle: u64,
    events: Vec<(u64, Publishable)>,
}

type Shared = Arc<Mutex<Window<Stored>>>;

/// What the writer task of a journal is asked to do.
enum Write {
    Record(JournalRecord),
    /// Answers once every record that was queued before it has been tried. The answer is an
    /// error if a record is still unwritten.
    Flush(oneshot::Sender<Result<(), JournalError>>),
}

/// An apprentice's journal, and the queue of its writer task. Removals and the like never wait
/// for the journal, because they happen in `Drop` and `poll_next`, which cannot await.
#[derive(Clone)]
struct Journaling {
    journal: Arc<dyn Journal>,
    writer: mpsc::UnboundedSender<Write>,
}

impl Journaling {
    /// Queues `record` for the writer task, without waiting.
    fn write(&self, record: JournalRecord) {
        let summary = record.summary();
        if self.writer.send(Write::Record(record)).is_err() {
            tracing::warn!(
                record = %summary,
                "the apprentice's journal writer has stopped, so a record was not written"
            );
        }
    }
}

/// Writes queued records, in order, until every sender is gone. A record that cannot be written
/// stays at the head of a pending list, and is tried again before any record after it, whenever
/// another record is queued and on every flush. A failure is logged and does not stop the
/// apprentice. The error of a record that was dropped is kept until the next flush, which
/// reports it once and then clears it.
async fn write_loop(journal: Arc<dyn Journal>, mut queue: mpsc::UnboundedReceiver<Write>) {
    let mut pending: VecDeque<JournalRecord> = VecDeque::new();
    let mut dropped: Option<JournalError> = None;
    while let Some(write) = queue.recv().await {
        match write {
            Write::Record(record) => {
                pending.push_back(record);
                let _ = write_pending(journal.as_ref(), &mut pending, &mut dropped).await;
            }
            Write::Flush(done) => {
                let written = write_pending(journal.as_ref(), &mut pending, &mut dropped).await;
                let answer = match written {
                    Err(error) => Err(error),
                    Ok(()) => dropped.take().map_or(Ok(()), Err),
                };
                let _ = done.send(answer);
            }
        }
    }
    let _ = write_pending(journal.as_ref(), &mut pending, &mut dropped).await;
}

/// Writes `pending` in order, and stops at the first record that fails with an
/// [`JournalErrorKind::Io`] error, leaving it and the ones after it in the list, and returns
/// that error. A record that fails with any other kind of error cannot succeed on a second try,
/// so it is logged and dropped, and does not hold back the records after it. The first dropped
/// error is stored in `dropped`, unless one is already there, so that a later flush does not
/// report success for a record that was lost.
async fn write_pending(
    journal: &dyn Journal,
    pending: &mut VecDeque<JournalRecord>,
    dropped: &mut Option<JournalError>,
) -> Result<(), JournalError> {
    while let Some(record) = pending.front() {
        if let Err(error) = journal.append(record.clone()).await {
            if error.kind() == JournalErrorKind::Io {
                tracing::warn!(
                    %error,
                    record = %record.summary(),
                    unwritten = pending.len(),
                    "the apprentice could not write a journal record; it will be tried again"
                );
                return Err(error);
            }
            tracing::error!(
                %error,
                record = %record.summary(),
                "the apprentice could not write a journal record, and it cannot be written; it is dropped"
            );
            dropped.get_or_insert(error);
        }
        pending.pop_front();
    }
    Ok(())
}

/// Appends `record`, which holds the events that `flight` guards, in a task that stays alive if
/// the caller is cancelled. The task owns `flight`, so the events stay in flight until the write
/// has finished and `drain` cannot send them before they are in the journal. If the write fails,
/// nothing was sent, so the events are released: sending them without a journal record would
/// lose them in a crash. The flight is marked released while the write runs, so a panic in the
/// write, which drops the flight, releases the events too; a successful write takes the mark off.
async fn append_to_journal(
    journal: Arc<dyn Journal>,
    record: JournalRecord,
    mut flight: Flight,
) -> Result<Flight, JournalError> {
    let task = tokio::spawn(async move {
        flight.release();
        journal.append(record).await?;
        flight.answer = Answer::None;
        Ok(flight)
    });
    task.await.unwrap_or_else(|error| {
        Err(JournalError::new(
            JournalErrorKind::Closed,
            format!("the journal task failed: {error}"),
        ))
    })
}

/// One send of published events that waits for its answer. The events are marked in flight until
/// it is dropped, so that no other send takes them, even if the future that holds it is
/// cancelled.
struct Flight {
    window: Shared,
    journal: Option<Journaling>,
    counters: Vec<u64>,
    answer: Answer,
}

impl Flight {
    /// Guards `counters`, which are already marked in flight.
    fn new(window: &Shared, journal: Option<&Journaling>, counters: Vec<u64>) -> Flight {
        Flight {
            window: window.clone(),
            journal: journal.cloned(),
            counters,
            answer: Answer::None,
        }
    }

    /// Releases the events when the flight ends, as if the server had answered them.
    fn release(&mut self) {
        self.answer = Answer::Answered;
    }

    /// Records what the send got. A lost connection is not an answer: the publish may or may
    /// not have committed.
    fn land(&mut self, answer: &Result<Published, PublishError>) {
        self.answer = match answer {
            // The server can send an internal error after it committed, and a repeated publish
            // is safe, so that refusal leaves the events to be sent again. So does `Unavailable`:
            // the member is not the leader, or its raft has stopped, which can pass.
            Err(PublishError::Refused(error))
                if matches!(error.code, ErrorCode::Internal | ErrorCode::Unavailable) =>
            {
                Answer::None
            }
            Ok(_) | Err(PublishError::Refused(_)) => Answer::Answered,
            Err(PublishError::BadReply(_)) => Answer::Unreadable,
            Err(_) => Answer::None,
        };
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        let records = lock(&self.window).settle(&self.counters, self.answer);
        if let Some(journal) = &self.journal {
            for record in records {
                journal.write(record);
            }
        }
    }
}

/// The window, locked. Dropping it lets go of the lock first, and then wakes the wakers that
/// the changes made under it released, so that a woken task never waits on this lock.
struct Locked<'a> {
    guard: Option<MutexGuard<'a, Window<Stored>>>,
}

impl Deref for Locked<'_> {
    type Target = Window<Stored>;

    fn deref(&self) -> &Window<Stored> {
        self.guard.as_ref().expect("the guard lives until drop")
    }
}

impl DerefMut for Locked<'_> {
    fn deref_mut(&mut self) -> &mut Window<Stored> {
        self.guard.as_mut().expect("the guard lives until drop")
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        let Some(mut guard) = self.guard.take() else {
            return;
        };
        let released = std::mem::take(&mut guard.released);
        drop(guard);
        for waker in released {
            waker.wake();
        }
    }
}

fn lock(window: &Shared) -> Locked<'_> {
    Locked {
        guard: Some(window.lock().unwrap_or_else(PoisonError::into_inner)),
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

impl Connection {
    /// Makes an ephemeral [`Apprentice`] on this connection, with `target_bound` as the size of
    /// its window in events. There is no default. The smallest bound is 1: a `target_bound` of 0
    /// is raised to 1, because a window that holds no event could never publish or receive.
    pub fn apprentice(&self, target_bound: usize) -> Apprentice {
        Apprentice {
            connection: self.clone(),
            group: Uuid::now_v7(),
            window: Arc::new(Mutex::new(Window::new(target_bound))),
            journal: None,
            restored: Arc::new(Vec::new()),
        }
    }

    /// Makes a durable [`Apprentice`] on this connection, kept by `journal`.
    ///
    /// The apprentice takes from the journal its group id, its target bound, its position
    /// counter and the events that the server had not answered when it last ran, which
    /// [`Apprentice::drain`] sends again. A journal that holds nothing starts the apprentice
    /// with a new group id and `target_bound`; a journal that holds a target bound overrides
    /// `target_bound`. It must be called inside a tokio runtime, because it starts the task that
    /// writes the journal. See [`Journal`] for what is kept and when it is written.
    ///
    /// The subscriptions that the journal holds are not made again: they are
    /// [`Apprentice::restored_subscriptions`], for the caller to subscribe with.
    pub async fn apprentice_with_journal(
        &self,
        target_bound: usize,
        journal: Arc<dyn Journal>,
    ) -> Result<Apprentice, JournalError> {
        let target_bound = target_bound.max(MIN_BOUND);
        let state = journal.load().await?;
        let group = match state.group {
            Some(group) => group,
            None => {
                let group = Uuid::now_v7();
                journal.append(JournalRecord::Group(group)).await?;
                group
            }
        };
        let target_bound = match state.target_bound {
            Some(bound) => bound,
            None => {
                journal
                    .append(JournalRecord::TargetBound(target_bound))
                    .await?;
                target_bound
            }
        };
        let mut window = Window::new(target_bound);
        window.restore(
            state.next_counter,
            state.unanswered.into_iter().map(|entry| {
                let stored = Stored::Published {
                    group: entry.group,
                    bundle: entry.bundle,
                    event: entry.event,
                };
                (entry.counter, stored, entry.unreadable)
            }),
        );
        let (writer, queue) = mpsc::unbounded_channel();
        tokio::spawn(write_loop(journal.clone(), queue));
        Ok(Apprentice {
            connection: self.clone(),
            group,
            window: Arc::new(Mutex::new(window)),
            journal: Some(Journaling { journal, writer }),
            restored: Arc::new(state.subscriptions),
        })
    }
}

/// The apprentice tier: a [`Connection`] with a bounded in-memory window of the events that it
/// published and received. It is ephemeral when made with [`Connection::apprentice`], and durable
/// when made with [`Connection::apprentice_with_journal`]. See the crate documentation. Cheap to
/// clone; every clone shares the window.
#[derive(Clone)]
pub struct Apprentice {
    connection: Connection,
    group: GroupId,
    window: Shared,
    /// `None` for an ephemeral apprentice.
    journal: Option<Journaling>,
    restored: Arc<Vec<JournalSubscription>>,
}

impl Apprentice {
    /// The apprentice's own group id, a UUIDv7 made with it, which its `es-positions` entries
    /// carry. Without a journal it means nothing after the process ends. With one, the journal
    /// keeps it across restarts.
    pub fn group_id(&self) -> GroupId {
        self.group
    }

    /// The bound that the window moves toward.
    pub fn target_bound(&self) -> usize {
        lock(&self.window).target_bound
    }

    /// The bound that applies now. It is above the target while the window shrinks.
    pub fn current_bound(&self) -> usize {
        lock(&self.window).current_bound
    }

    /// Changes the target bound. A higher one grows the window at once. A lower one shrinks it as
    /// events are evicted, and never drops an event that is unacked or unread. As for
    /// [`Connection::apprentice`], a `target_bound` of 0 is raised to 1.
    pub fn set_target_bound(&self, target_bound: usize) {
        lock(&self.window).set_target_bound(target_bound);
        if let Some(journal) = &self.journal {
            journal.write(JournalRecord::TargetBound(target_bound.max(MIN_BOUND)));
        }
    }

    /// The subscriptions that the journal held when this apprentice was made, for the caller to
    /// subscribe with again. Empty for an ephemeral apprentice.
    pub fn restored_subscriptions(&self) -> &[JournalSubscription] {
        &self.restored
    }

    /// Waits until every journal record that was queued so far has been written, trying again
    /// any that failed earlier. It returns the journal's error if a record still cannot be
    /// written (the record stays queued, and the next flush tries it again). It also returns the
    /// error of a record that cannot ever be written, which is dropped and reported once. It
    /// returns a [`JournalErrorKind::Closed`] error if the task that writes the journal has
    /// stopped. It does nothing for an ephemeral apprentice. [`Apprentice::send_events`] and
    /// [`Apprentice::subscribe`] do not need it; use it before a clean shutdown, so that no
    /// removal is left unwritten.
    pub async fn flush_journal(&self) -> Result<(), JournalError> {
        let Some(journal) = &self.journal else {
            return Ok(());
        };
        let closed = || {
            JournalError::new(
                JournalErrorKind::Closed,
                "the task that writes the journal has stopped",
            )
        };
        let (done, flushed) = oneshot::channel();
        journal
            .writer
            .send(Write::Flush(done))
            .map_err(|_| closed())?;
        flushed.await.map_err(|_| closed())?
    }

    /// Publishes `events` to `group` as [`Connection::send_events`] does, after keeping them in
    /// the window with their `es-positions` entries.
    ///
    /// Fails with [`PublishError::BufferFull`], having kept and sent nothing, if the window
    /// cannot make room for every event, and with [`PublishError::MalformedPositions`], having
    /// kept and sent nothing, if an event has an `es-positions` header that does not parse. Once
    /// the server answers, the events can be evicted. If the connection is lost, they stay in
    /// the window, and [`Apprentice::drain`] sends them again. If the answer is unreadable they
    /// stay too, but only until it has been unreadable three times for them, counting the sends
    /// of `drain`: then they are given up and released as if answered, because sending again
    /// does not fix an answer that this crate cannot read. Each failed send returns its error,
    /// so the caller sees it, and a give-up is also logged as a warning. A refusal with
    /// `Internal` or `Unavailable` leaves the events in the window like a lost connection. Any
    /// other refusal, and a rejection of the bundle by the group, releases them.
    ///
    /// With a [`Journal`], the events are in it before they are sent, and `send_events` returns
    /// [`PublishError::Journal`], having sent nothing and released the events as if answered,
    /// if that write fails: they can be evicted, and `drain` does not send them. The write runs
    /// in a task that cancelling the send does not stop. A send that is cancelled while it
    /// writes the journal leaves its events in the window, and they may or may not be in the
    /// journal: if the write succeeds they are, and `drain` sends them again; if it fails they
    /// are released as if answered. `drain` does not take them before the write has finished.
    pub async fn send_events(
        &self,
        group: GroupId,
        events: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        if events.is_empty() {
            return Err(PublishError::NoEvents);
        }
        let Appended {
            counters,
            positioned,
            record,
        } = self.append(group, events)?;
        let mut flight = Flight::new(&self.window, self.journal.as_ref(), counters);
        if let (Some(journal), Some(record)) = (&self.journal, record) {
            flight = append_to_journal(journal.journal.clone(), record, flight)
                .await
                .map_err(PublishError::Journal)?;
        }
        let answer = self.connection.send_events(group, positioned).await;
        flight.land(&answer);
        answer
    }

    /// Sends again every published event that the server has not answered and that no other
    /// send waits on, one bundle at a time, as it was first sent. It stops at the first failure,
    /// and returns its error, which includes [`PublishError::Rejected`] if the group rejects a
    /// bundle; that bundle's events are released all the same. Events that a
    /// [`Apprentice::send_events`] call is still sending are left to that call. Sending an event
    /// twice is safe, because the server reports a repeated `es-id` as a duplicate.
    pub async fn drain(&self) -> Result<(), PublishError> {
        let mut bundles: Vec<Unsent> = Vec::new();
        for (counter, stored) in lock(&self.window).claim_unsent() {
            let Stored::Published {
                group,
                bundle,
                event,
            } = stored
            else {
                continue;
            };
            match bundles.last_mut() {
                Some(last) if last.bundle == bundle => last.events.push((counter, event)),
                _ => bundles.push(Unsent {
                    group,
                    bundle,
                    events: vec![(counter, event)],
                }),
            }
        }
        // Every bundle is claimed above, so each needs its guard now: one that is not sent
        // because an earlier bundle failed is released when its guard drops.
        let mut flights: Vec<(Flight, GroupId, Vec<Publishable>)> = bundles
            .into_iter()
            .map(|unsent| {
                let (counters, events): (Vec<u64>, Vec<Publishable>) =
                    unsent.events.into_iter().unzip();
                (
                    Flight::new(&self.window, self.journal.as_ref(), counters),
                    unsent.group,
                    events,
                )
            })
            .collect();
        for (flight, group, events) in &mut flights {
            let answer = self
                .connection
                .send_events(*group, std::mem::take(events))
                .await;
            flight.land(&answer);
            answer?.into_result()?;
        }
        Ok(())
    }

    /// Keeps `events` in the window, each with its position, and returns their counters and the
    /// positioned events to send.
    fn append(&self, group: GroupId, events: Vec<Publishable>) -> Result<Appended, PublishError> {
        let mut window = lock(&self.window);
        // The counters that the pushes below will give, in order, because the lock is held.
        let bundle = window.next_counter;
        let mut positioned = Vec::with_capacity(events.len());
        for (offset, event) in events.into_iter().enumerate() {
            let now = now_ms();
            let entry = PositionEntry {
                group: self.group,
                index: bundle + offset as u64,
                part: 0,
                topic: event.topic().to_string(),
                observed_at: now,
                group_observed_at: now,
            };
            positioned.push(event.with_position(entry)?);
        }
        // Checked first, so that a bundle that does not fit changes nothing: no event is evicted.
        if !window.can_push(positioned.len()) {
            return Err(PublishError::BufferFull);
        }
        let mut counters = Vec::with_capacity(positioned.len());
        for event in &positioned {
            let counter = window
                .push_published(|_| Stored::Published {
                    group,
                    bundle,
                    event: event.clone(),
                })
                .expect("can_push held, so there is room");
            counters.push(counter);
        }
        // The `es-positions` index of each event was set from this sequence before the pushes.
        assert!(
            counters
                .iter()
                .enumerate()
                .all(|(offset, &c)| c == bundle + offset as u64),
            "the window gave counters that differ from the positions that were sent"
        );
        window.mark_in_flight(&counters);
        let record = self.journal.as_ref().map(|_| JournalRecord::Published {
            next_counter: window.next_counter,
            entries: counters
                .iter()
                .zip(&positioned)
                .map(|(&counter, event)| JournalEntry {
                    counter,
                    group,
                    bundle,
                    event: event.clone(),
                    unreadable: 0,
                })
                .collect(),
        });
        Ok(Appended {
            counters,
            positioned,
            record,
        })
    }

    /// Subscribes as [`Connection::subscribe`] does, through the window. Unlike that method, it
    /// is async and fails with [`SubscribeError`].
    ///
    /// With a [`Journal`], the connection subscribes first, and the subscription is then
    /// recorded in the journal before `subscribe` returns. If that write fails, the new
    /// subscription is dropped and `subscribe` returns [`SubscribeError::Journal`]. If the
    /// connection fails, nothing is recorded. The journal keeps a subscription for
    /// [`Apprentice::restored_subscriptions`] for good, so a caller should reuse its consumer ids
    /// across restarts, and subscribe again from `restored_subscriptions`.
    pub async fn subscribe(
        &self,
        group: GroupId,
        consumer: Uuid,
        scope: impl Into<Scope>,
        options: SubscribeOptions,
    ) -> Result<ApprenticeSubscription, SubscribeError> {
        let scope = scope.into();
        let record = self.journal.as_ref().map(|_| {
            JournalRecord::Subscribed(JournalSubscription {
                group,
                consumer,
                scope: scope.clone(),
                options: options.clone(),
            })
        });
        let upstream = self
            .connection
            .subscribe(group, consumer, scope, options)
            .map_err(SubscribeError::Connection)?;
        if let (Some(journal), Some(record)) = (&self.journal, record) {
            // On failure `upstream` is dropped here, which ends the new subscription.
            journal
                .journal
                .append(record)
                .await
                .map_err(SubscribeError::Journal)?;
        }
        Ok(self.wrap(upstream))
    }

    /// Subscribes as [`Connection::subscribe_rows`] does, through the window.
    pub fn subscribe_rows(
        &self,
        group: GroupId,
        projection_type: impl Into<String>,
    ) -> Result<ApprenticeSubscription, ConnectionError> {
        let upstream = self.connection.subscribe_rows(group, projection_type)?;
        Ok(self.wrap(upstream))
    }

    /// Subscribes as [`Connection::subscribe_rows_with`] does, through the window.
    pub fn subscribe_rows_with(
        &self,
        group: GroupId,
        projection_type: impl Into<String>,
        read: ReadOptions,
    ) -> Result<ApprenticeSubscription, ConnectionError> {
        let upstream = self
            .connection
            .subscribe_rows_with(group, projection_type, read)?;
        Ok(self.wrap(upstream))
    }

    fn wrap(&self, upstream: Subscription) -> ApprenticeSubscription {
        let cursor = lock(&self.window).register(false);
        ApprenticeSubscription {
            upstream,
            window: self.window.clone(),
            cursor,
            held: None,
        }
    }

    /// A cursor on the events that this apprentice published and that are still in the window.
    /// Until it reads an event, that event is not evicted, even after the server answered it.
    pub fn local_cursor(&self) -> LocalCursor {
        let cursor = lock(&self.window).register(true);
        LocalCursor {
            window: self.window.clone(),
            cursor,
        }
    }
}

/// Why [`Apprentice::subscribe`] failed.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubscribeError {
    /// The connection was lost.
    Connection(ConnectionError),
    /// The apprentice's journal could not record the subscription, so the new subscription was
    /// dropped.
    Journal(JournalError),
}

impl fmt::Display for SubscribeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SubscribeError::Connection(error) => error.fmt(f),
            SubscribeError::Journal(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for SubscribeError {}

/// What an [`ApprenticeSubscription`] yields.
#[derive(Clone, Debug, PartialEq)]
pub enum Windowed {
    /// An event, or a meta event, from the subscription.
    Event(Event),
    /// The cursor missed this many events, because they were evicted first. A subscription's
    /// cursor never reads an event that it has not read, so a subscription does not yield this
    /// today; it is here so that every cursor reports a miss the same way.
    Lagged(u64),
}

/// A [`Subscription`] read through an [`Apprentice`]'s window. It has the subscription's
/// [`Stream`], `ack`, `nack`, `id`, `group`, `consumer`, `pending_event` and `notify_to`. The
/// stream and `pending_event` yield [`Windowed`] items, and `notify_to` calls its callback with
/// the events of those items.
///
/// Received events enter the window when the stream is polled, and are not evicted until the
/// stream has yielded them. When the window has no room, the stream takes at most one more event
/// off the upstream subscription, holds it outside the window, and reads no more until room
/// frees, so no event is lost. Meta events are not in any log, so they pass through without
/// entering the window. So do the end of the subscription and a lost connection, which a full
/// window does not hide, except behind events that are queued ahead of them.
pub struct ApprenticeSubscription {
    upstream: Subscription,
    window: Shared,
    cursor: u64,
    /// An event taken off the upstream that the window had no room for.
    held: Option<Event>,
}

impl ApprenticeSubscription {
    /// The subscription's id on its connection.
    pub fn id(&self) -> &str {
        self.upstream.id()
    }

    /// The group that the subscription is in.
    pub fn group(&self) -> GroupId {
        self.upstream.group()
    }

    /// The consumer that the subscription reads as. `None` for a subscription to rows.
    pub fn consumer(&self) -> Option<Uuid> {
        self.upstream.consumer()
    }

    /// As [`Subscription::ack`].
    pub async fn ack<K: LogKind>(
        &self,
        acked: &LogEvent<K>,
        follow_ons: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        self.upstream.ack(acked, follow_ons).await
    }

    /// As [`Subscription::nack`].
    pub async fn nack<K: LogKind>(
        &self,
        acked: &LogEvent<K>,
        follow_ons: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        self.upstream.nack(acked, follow_ons).await
    }

    /// The next item, if one is ready. Returns at once either way; `None` means that nothing is
    /// ready, that the window has no room for the next received event yet, or that the
    /// subscription has ended and every event has been taken. As [`Subscription::pending_event`],
    /// except that it yields [`Windowed`] items.
    pub fn pending_event(&mut self) -> Option<Result<Windowed, ConnectionError>> {
        match self.advance(None) {
            Poll::Ready(item) => item,
            Poll::Pending => None,
        }
    }

    /// Calls `callback` with each event, from a task of its own, until the subscription ends. As
    /// [`Subscription::notify_to`], with the events read through the window. The callback sees
    /// the [`Event`] of each [`Windowed::Event`]; a subscription does not yield
    /// [`Windowed::Lagged`], so nothing is skipped.
    pub fn notify_to<F>(self, callback: F) -> Notifier
    where
        F: FnMut(Event) -> Option<(AckOrNack, Vec<Publishable>)> + Send + 'static,
    {
        let replier = self.upstream.replier();
        let events = self.filter_map(|item| {
            std::future::ready(match item {
                Ok(Windowed::Event(event)) => Some(Ok(event)),
                Ok(Windowed::Lagged(_)) => None,
                Err(error) => Some(Err(error)),
            })
        });
        notify_loop(events, replier, callback)
    }

    /// Reads the next item from the window, filling it from the upstream queue as room allows.
    /// With a context, waits on the upstream and, when the window has no room, on the window.
    /// Without one, returns `Pending` instead of waiting.
    fn advance(
        &mut self,
        mut cx: Option<&mut Context<'_>>,
    ) -> Poll<Option<Result<Windowed, ConnectionError>>> {
        let mut window = lock(&self.window);
        loop {
            match window.read(self.cursor) {
                Some(Read::Lagged(n)) => return Poll::Ready(Some(Ok(Windowed::Lagged(n)))),
                Some(Read::Item {
                    item: Stored::Received(event),
                    ..
                }) => return Poll::Ready(Some(Ok(Windowed::Event(event)))),
                Some(Read::Item { .. }) | None => {}
            }
            // A meta event, the end, and a lost connection need no room, so the upstream is
            // read even while the window is full. An event that has no room waits in `held`.
            let event = match self.held.take() {
                Some(event) => event,
                None => {
                    let next = match cx.as_deref_mut() {
                        Some(cx) => Pin::new(&mut self.upstream).poll_next(cx),
                        None => match self.upstream.pending_event() {
                            Some(delivery) => Poll::Ready(Some(delivery)),
                            None => Poll::Pending,
                        },
                    };
                    match next {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(None) => return Poll::Ready(None),
                        Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e))),
                        Poll::Ready(Some(Ok(event))) => event,
                    }
                }
            };
            if matches!(event, Event::Meta(_)) {
                return Poll::Ready(Some(Ok(Windowed::Event(event))));
            }
            if !window.can_accept() {
                self.held = Some(event);
                if let Some(cx) = cx.as_deref() {
                    window.park(cx.waker());
                }
                return Poll::Pending;
            }
            window
                .push_received(self.cursor, Stored::Received(event))
                .expect("can_accept held, so there is room");
        }
    }
}

impl Stream for ApprenticeSubscription {
    type Item = Result<Windowed, ConnectionError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().advance(Some(cx))
    }
}

impl Drop for ApprenticeSubscription {
    fn drop(&mut self) {
        lock(&self.window).unregister(self.cursor);
    }
}

impl std::fmt::Debug for ApprenticeSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApprenticeSubscription")
            .field("upstream", &self.upstream)
            .finish_non_exhaustive()
    }
}

/// What a [`LocalCursor`] yields.
#[derive(Clone, Debug, PartialEq)]
pub enum LocalItem {
    /// A published event, with its counter. The counter is the `index` of its `es-positions`
    /// entry for this apprentice.
    Event { counter: u64, event: Publishable },
    /// The cursor missed this many events, because they were evicted before it started.
    Lagged(u64),
}

/// A cursor on the events that an [`Apprentice`] published. Dropping it releases its hold on the
/// unread events.
pub struct LocalCursor {
    window: Shared,
    cursor: u64,
}

impl LocalCursor {
    /// The next published event that this cursor has not read, if there is one, or
    /// [`LocalItem::Lagged`] first if events were evicted before the cursor started. Returns at
    /// once.
    pub fn pending(&mut self) -> Option<LocalItem> {
        match lock(&self.window).read(self.cursor)? {
            Read::Lagged(n) => Some(LocalItem::Lagged(n)),
            Read::Item {
                counter,
                item: Stored::Published { event, .. },
            } => Some(LocalItem::Event { counter, event }),
            Read::Item { .. } => None,
        }
    }
}

impl Drop for LocalCursor {
    fn drop(&mut self) {
        lock(&self.window).unregister(self.cursor);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counters(window: &Window<&'static str>) -> Vec<u64> {
        window.entries.iter().map(|e| e.counter).collect()
    }

    /// Publishes one event and answers it at once.
    fn publish_acked(window: &mut Window<&'static str>) -> u64 {
        let counter = window.push_published(|_| "p").expect("room");
        window.settle(&[counter], Answer::Answered);
        counter
    }

    #[test]
    fn the_counter_keeps_growing_after_evictions() {
        let mut window = Window::new(2);
        let seen: Vec<u64> = (0..5).map(|_| publish_acked(&mut window)).collect();
        assert_eq!(seen, [0, 1, 2, 3, 4]);
        assert_eq!(counters(&window), [3, 4]);
    }

    #[test]
    fn unacked_published_events_are_never_evicted_and_a_full_window_refuses_more() {
        let mut window = Window::new(2);
        window.push_published(|_| "a").expect("room");
        window.push_published(|_| "b").expect("room");
        assert_eq!(window.push_published(|_| "c"), Err(Full));
        assert_eq!(counters(&window), [0, 1]);
        window.settle(&[0], Answer::Answered);
        assert_eq!(window.push_published(|_| "c"), Ok(2));
        assert_eq!(counters(&window), [1, 2]);
    }

    #[test]
    fn an_answered_event_stays_in_the_window_until_room_is_needed() {
        let mut window = Window::new(3);
        let counter = publish_acked(&mut window);
        assert_eq!(counters(&window), [counter]);
        assert_eq!(window.claim_unsent(), []);
    }

    #[test]
    fn a_bound_of_zero_is_raised_to_one() {
        let mut window: Window<&'static str> = Window::new(0);
        assert_eq!((window.target_bound, window.current_bound), (1, 1));
        window.set_target_bound(0);
        assert_eq!((window.target_bound, window.current_bound), (1, 1));
        window.push_published(|_| "a").expect("room");
    }

    #[test]
    fn a_claimed_event_is_not_claimed_again_until_its_send_settles_without_an_answer() {
        let mut window = Window::new(2);
        let a = window.push_published(|_| "a").expect("room");
        assert_eq!(window.claim_unsent(), [(a, "a")]);
        assert_eq!(window.claim_unsent(), []);
        window.settle(&[a], Answer::None);
        assert_eq!(window.claim_unsent(), [(a, "a")]);
    }

    #[test]
    fn an_event_is_given_up_after_the_limit_of_unreadable_answers() {
        let mut window = Window::new(2);
        let a = window.push_published(|_| "a").expect("room");
        for _ in 0..BAD_REPLY_LIMIT - 1 {
            window.claim_unsent();
            window.settle(&[a], Answer::Unreadable);
            assert!(!window.evictable(&window.entries[0]));
        }
        window.claim_unsent();
        window.settle(&[a], Answer::Unreadable);
        assert!(window.evictable(&window.entries[0]));
        assert_eq!(window.claim_unsent(), []);
    }

    #[test]
    fn raising_the_target_grows_the_window_at_once() {
        let mut window = Window::new(1);
        window.push_published(|_| "a").expect("room");
        assert_eq!(window.push_published(|_| "b"), Err(Full));
        window.set_target_bound(3);
        assert_eq!(window.current_bound, 3);
        window.push_published(|_| "b").expect("room");
        window.push_published(|_| "c").expect("room");
        assert_eq!(window.push_published(|_| "d"), Err(Full));
    }

    #[test]
    fn lowering_the_target_gives_up_one_slot_per_eviction() {
        let mut window = Window::new(4);
        for _ in 0..4 {
            publish_acked(&mut window);
        }
        window.set_target_bound(2);
        assert_eq!((window.current_bound, window.target_bound), (4, 2));
        // Full at 4: evicting one gives up a slot (bound 3), still full, evicting another
        // gives up another (bound 2), still full, so a third eviction frees the slot.
        window.push_published(|_| "x").expect("room");
        assert_eq!(window.current_bound, 2);
        assert_eq!(window.entries.len(), 2);
        assert_eq!(counters(&window), [3, 4]);
    }

    #[test]
    fn a_shrinking_window_accepts_a_received_event_only_when_enough_entries_can_be_evicted() {
        let mut window = Window::new(4);
        let cursor = window.register(false);
        for text in ["a", "b", "c", "d"] {
            window.push_received(cursor, text).expect("room");
        }
        window.set_target_bound(2);
        // Nothing has been read, so nothing can be evicted.
        assert!(!window.can_accept());
        // Room takes three evictions, so one read entry is not enough.
        window.read(cursor);
        assert!(!window.can_accept());
        window.read(cursor);
        window.read(cursor);
        assert!(window.can_accept());
        window.push_received(cursor, "e").expect("can_accept held");
        assert_eq!(window.current_bound, 2);
    }

    #[test]
    fn shrinking_never_drops_unacked_events() {
        let mut window = Window::new(3);
        for text in ["a", "b", "c"] {
            window.push_published(|_| text).expect("room");
        }
        window.set_target_bound(1);
        assert_eq!(window.push_published(|_| "d"), Err(Full));
        assert_eq!(counters(&window), [0, 1, 2]);
        assert_eq!(window.current_bound, 3);
    }

    #[test]
    fn unread_received_events_are_protected_and_read_ones_go_oldest_first() {
        let mut window = Window::new(2);
        let cursor = window.register(false);
        window.push_received(cursor, "r0").expect("room");
        window.push_received(cursor, "r1").expect("room");
        assert!(!window.can_accept());
        assert_eq!(window.push_received(cursor, "r2"), Err(Full));

        assert_eq!(
            window.read(cursor),
            Some(Read::Item {
                counter: 0,
                item: "r0"
            })
        );
        assert!(window.can_accept());
        window.push_received(cursor, "r2").expect("room");
        assert_eq!(counters(&window), [1, 2]);
    }

    #[test]
    fn a_cursor_that_started_after_evictions_reads_lagged_first() {
        let mut window = Window::new(2);
        for _ in 0..5 {
            publish_acked(&mut window);
        }
        let cursor = window.register(true);
        assert_eq!(window.read(cursor), Some(Read::Lagged(3)));
        assert_eq!(
            window.read(cursor),
            Some(Read::Item {
                counter: 3,
                item: "p"
            })
        );
        assert_eq!(
            window.read(cursor),
            Some(Read::Item {
                counter: 4,
                item: "p"
            })
        );
        assert_eq!(window.read(cursor), None);
    }

    #[test]
    fn a_registered_cursor_holds_answered_events_until_it_reads_them() {
        let mut window = Window::new(1);
        let cursor = window.register(true);
        publish_acked(&mut window);
        assert_eq!(window.push_published(|_| "b"), Err(Full));
        window.read(cursor);
        assert_eq!(window.push_published(|_| "b"), Ok(1));
    }

    #[test]
    fn evicting_the_events_of_a_dropped_subscription_leaves_no_count_behind() {
        let mut window = Window::new(2);
        let cursor = window.register(false);
        window.push_received(cursor, "a").expect("room");
        window.unregister(cursor);
        publish_acked(&mut window);
        publish_acked(&mut window);
        assert!(window.evicted.keys().all(|f| *f == Feed::Published));
    }

    #[test]
    fn can_push_counts_the_evictions_that_a_run_of_pushes_would_take() {
        let mut window = Window::new(3);
        publish_acked(&mut window);
        publish_acked(&mut window);
        window.push_published(|_| "c").expect("room");
        // Two answered entries can go, so two more fit, and a third does not.
        assert!(window.can_push(2));
        assert!(!window.can_push(3));
        assert_eq!(counters(&window), [0, 1, 2]);
        assert_eq!(window.next_counter, 3);
        assert_eq!(window.evicted.get(&Feed::Published), None);
    }

    #[test]
    fn can_push_follows_a_shrinking_bound() {
        let mut window = Window::new(4);
        for _ in 0..4 {
            publish_acked(&mut window);
        }
        window.set_target_bound(2);
        // The first two evictions give up their slots and the third frees one, so the four answered
        // entries allow two pushes: the first takes three evictions, the second takes one.
        assert!(window.can_push(1));
        assert!(window.can_push(2));
        assert!(!window.can_push(3));
        window.push_published(|_| "x").expect("room");
        assert_eq!(window.current_bound, 2);
    }

    /// The async paths, against a connection with no socket: the test reads the commands that
    /// the connection would write, and answers them.
    mod through_a_fake_connection {
        use std::time::Duration;

        use futures::FutureExt;
        use futures::StreamExt;
        use tokio::sync::mpsc;
        use tokio::sync::oneshot;
        use tokio::task::JoinHandle;

        use super::*;
        use crate::connection::Command;
        use crate::connection::Delivery;
        use crate::event::event;
        use crate::event::MetaEvent;
        use crate::kind::UserKind;

        type Server = mpsc::UnboundedReceiver<Command>;
        type Reply = oneshot::Sender<Result<Published, PublishError>>;

        fn built(topic: &str) -> crate::event::UserEvent {
            event(UserKind::new("k").expect("a user kind"), topic)
                .ttl(None)
                .build()
                .expect("a built event")
        }

        fn publishable(topic: &str) -> Publishable {
            built(topic).into()
        }

        fn answer() -> Result<Published, PublishError> {
            Ok(Published {
                group: Uuid::nil(),
                parts: Vec::new(),
            })
        }

        fn spawn_send(apprentice: &Apprentice) -> JoinHandle<Result<Published, PublishError>> {
            let apprentice = apprentice.clone();
            tokio::spawn(async move {
                apprentice
                    .send_events(Uuid::nil(), vec![publishable("t")])
                    .await
            })
        }

        fn spawn_drain(apprentice: &Apprentice) -> JoinHandle<Result<(), PublishError>> {
            let apprentice = apprentice.clone();
            tokio::spawn(async move { apprentice.drain().await })
        }

        /// The next publish that the apprentice sent, with the way to answer it.
        async fn next_publish(server: &mut Server) -> Reply {
            let command = tokio::time::timeout(Duration::from_secs(5), server.recv())
                .await
                .expect("a command in time")
                .expect("the connection is open");
            match command {
                Command::Publish { reply, .. } => reply,
                _ => panic!("expected a publish"),
            }
        }

        /// Opens a subscription, and returns the way to deliver to it.
        async fn subscribe(
            apprentice: &Apprentice,
            server: &mut Server,
        ) -> (ApprenticeSubscription, mpsc::UnboundedSender<Delivery>) {
            let subscription = apprentice
                .subscribe(
                    Uuid::nil(),
                    Uuid::now_v7(),
                    "t",
                    SubscribeOptions::default(),
                )
                .await
                .expect("subscribed");
            match server.try_recv().expect("a subscribe command") {
                Command::Subscribe { deliveries, .. } => (subscription, deliveries),
                _ => panic!("expected a subscribe"),
            }
        }

        /// Whether a published event is still unanswered. It claims nothing.
        fn has_unanswered(apprentice: &Apprentice) -> bool {
            lock(&apprentice.window)
                .entries
                .iter()
                .any(|e| e.is_unanswered())
        }

        #[tokio::test]
        async fn a_publish_carries_its_position_and_is_released_when_answered() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let mut cursor = apprentice.local_cursor();
            let sent = spawn_send(&apprentice);
            next_publish(&mut server)
                .await
                .send(answer())
                .expect("sent");
            sent.await.expect("joined").expect("published");

            let Some(LocalItem::Event {
                counter: 0,
                event: Publishable::User(event),
            }) = cursor.pending()
            else {
                panic!("expected the published event");
            };
            let positions = event.positions().expect("positions");
            assert_eq!(positions.len(), 1);
            assert_eq!(positions[0].group, apprentice.group_id());
            assert_eq!(positions[0].index, 0);
            assert!(!has_unanswered(&apprentice));
        }

        #[tokio::test]
        async fn an_event_with_malformed_positions_is_refused_and_not_kept() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let malformed = built("t").with_header(event_sorcerer_wire::ES_POSITIONS, "nope");
            let refused = apprentice
                .send_events(Uuid::nil(), vec![malformed.into()])
                .await;
            assert!(matches!(refused, Err(PublishError::MalformedPositions(_))));
            assert!(lock(&apprentice.window).entries.is_empty());
            assert!(server.try_recv().is_err());
        }

        #[tokio::test]
        async fn a_lost_answer_leaves_the_event_for_drain_to_send_again() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let sent = spawn_send(&apprentice);
            let lost = Err(PublishError::Connection(ConnectionError::Closed));
            next_publish(&mut server).await.send(lost).expect("sent");
            assert!(matches!(
                sent.await.expect("joined"),
                Err(PublishError::Connection(_))
            ));

            let drained = spawn_drain(&apprentice);
            next_publish(&mut server)
                .await
                .send(answer())
                .expect("sent");
            drained.await.expect("joined").expect("drained");
            assert!(!has_unanswered(&apprentice));
            assert!(server.try_recv().is_err());
        }

        #[tokio::test]
        async fn drain_does_not_send_a_bundle_that_is_still_in_flight() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let sent = spawn_send(&apprentice);
            let reply = next_publish(&mut server).await;

            apprentice.drain().await.expect("nothing to drain");
            assert!(server.try_recv().is_err());

            reply.send(answer()).expect("sent");
            sent.await.expect("joined").expect("published");
        }

        #[tokio::test]
        async fn a_cancelled_send_can_be_sent_again_by_drain() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let sent = spawn_send(&apprentice);
            let _reply = next_publish(&mut server).await;
            sent.abort();
            let _ = sent.await;

            let drained = spawn_drain(&apprentice);
            next_publish(&mut server)
                .await
                .send(answer())
                .expect("sent");
            drained.await.expect("joined").expect("drained");
        }

        #[tokio::test]
        async fn an_event_whose_answer_stays_unreadable_is_given_up() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let unreadable = || Err(PublishError::BadReply("garbled".to_string()));

            let sent = spawn_send(&apprentice);
            next_publish(&mut server)
                .await
                .send(unreadable())
                .expect("sent");
            assert!(matches!(
                sent.await.expect("joined"),
                Err(PublishError::BadReply(_))
            ));
            for _ in 1..BAD_REPLY_LIMIT {
                assert!(has_unanswered(&apprentice));
                let drained = spawn_drain(&apprentice);
                next_publish(&mut server)
                    .await
                    .send(unreadable())
                    .expect("sent");
                assert!(matches!(
                    drained.await.expect("joined"),
                    Err(PublishError::BadReply(_))
                ));
            }
            assert!(!has_unanswered(&apprentice));
            apprentice.drain().await.expect("nothing to drain");
            assert!(server.try_recv().is_err());
        }

        #[tokio::test]
        async fn a_subscription_yields_received_events_and_meta_events() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let (mut subscription, deliveries) = subscribe(&apprentice, &mut server).await;
            let received = built("t");
            deliveries
                .send(Ok(Event::User(received.clone())))
                .expect("delivered");
            deliveries
                .send(Ok(Event::Meta(MetaEvent::CaughtUp)))
                .expect("delivered");

            assert_eq!(
                subscription.next().await.expect("an item").expect("ok"),
                Windowed::Event(Event::User(received))
            );
            assert_eq!(
                subscription.next().await.expect("an item").expect("ok"),
                Windowed::Event(Event::Meta(MetaEvent::CaughtUp))
            );
        }

        #[tokio::test]
        async fn a_full_window_holds_one_event_back_until_room_frees() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(1);
            let (mut subscription, deliveries) = subscribe(&apprentice, &mut server).await;
            let sent = spawn_send(&apprentice);
            let reply = next_publish(&mut server).await;

            let received = built("t");
            deliveries
                .send(Ok(Event::User(received.clone())))
                .expect("delivered");
            assert!(subscription.next().now_or_never().is_none());

            reply.send(answer()).expect("sent");
            sent.await.expect("joined").expect("published");
            assert_eq!(
                subscription.next().await.expect("an item").expect("ok"),
                Windowed::Event(Event::User(received))
            );
        }

        #[tokio::test]
        async fn a_full_window_does_not_hide_a_lost_connection_or_the_end() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(1);
            let (mut lost, lost_deliveries) = subscribe(&apprentice, &mut server).await;
            let (mut ended, ended_deliveries) = subscribe(&apprentice, &mut server).await;
            let sent = spawn_send(&apprentice);
            let _reply = next_publish(&mut server).await;

            lost_deliveries
                .send(Err(ConnectionError::Closed))
                .expect("delivered");
            assert_eq!(
                lost.next().now_or_never().expect("not pending"),
                Some(Err(ConnectionError::Closed))
            );

            drop(ended_deliveries);
            assert!(ended.next().now_or_never().expect("not pending").is_none());
            sent.abort();
        }

        #[tokio::test]
        async fn a_bundle_that_does_not_fit_is_refused_and_leaves_nothing_behind() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let sent = spawn_send(&apprentice);
            let _reply = next_publish(&mut server).await;

            let refused = apprentice
                .send_events(Uuid::nil(), vec![publishable("t"), publishable("t")])
                .await;
            assert_eq!(refused, Err(PublishError::BufferFull));
            assert_eq!(lock(&apprentice.window).entries.len(), 1);
            assert!(server.try_recv().is_err());
            sent.abort();
        }

        #[tokio::test]
        async fn drain_sends_each_bundle_whole_and_in_order() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(4);
            let lost = || Err(PublishError::Connection(ConnectionError::Closed));
            for events in [2, 1] {
                let apprentice = apprentice.clone();
                let sent = tokio::spawn(async move {
                    let events = (0..events).map(|_| publishable("t")).collect();
                    apprentice.send_events(Uuid::nil(), events).await
                });
                next_publish(&mut server).await.send(lost()).expect("sent");
                let _ = sent.await;
            }

            let drained = spawn_drain(&apprentice);
            // Three events went out as two bundles, so drain sends two publishes, not three.
            for _ in 0..2 {
                next_publish(&mut server)
                    .await
                    .send(answer())
                    .expect("sent");
            }
            drained.await.expect("joined").expect("drained");
            assert!(server.try_recv().is_err());
            assert!(!has_unanswered(&apprentice));
        }

        #[tokio::test]
        async fn a_subscription_that_waits_for_room_is_woken_when_an_answer_arrives() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(1);
            let (mut subscription, deliveries) = subscribe(&apprentice, &mut server).await;
            let sent = spawn_send(&apprentice);
            let reply = next_publish(&mut server).await;
            let received = built("t");
            deliveries
                .send(Ok(Event::User(received.clone())))
                .expect("delivered");

            let reader = tokio::spawn(async move { subscription.next().await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!reader.is_finished());

            reply.send(answer()).expect("sent");
            sent.await.expect("joined").expect("published");
            let item = tokio::time::timeout(Duration::from_secs(5), reader)
                .await
                .expect("woken in time")
                .expect("joined");
            assert_eq!(
                item.expect("an item").expect("ok"),
                Windowed::Event(Event::User(received))
            );
        }

        #[tokio::test]
        async fn a_bundle_that_does_not_fit_evicts_nothing() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(3);
            let sent = spawn_send(&apprentice);
            next_publish(&mut server)
                .await
                .send(answer())
                .expect("sent");
            sent.await.expect("joined").expect("published");
            let sent = spawn_send(&apprentice);
            let _reply = next_publish(&mut server).await;

            // Only the answered event can go, which leaves room for two, not three.
            let refused = apprentice
                .send_events(Uuid::nil(), (0..3).map(|_| publishable("t")).collect())
                .await;
            assert_eq!(refused, Err(PublishError::BufferFull));
            let window = lock(&apprentice.window);
            let held: Vec<u64> = window.entries.iter().map(|e| e.counter).collect();
            assert_eq!(held, [0, 1]);
            assert_eq!(window.next_counter, 2);
            assert_eq!(window.current_bound, 3);
            assert_eq!(window.evicted.get(&Feed::Published), None);
            drop(window);
            sent.abort();
        }

        #[tokio::test]
        async fn pending_event_takes_an_event_without_waiting() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let (mut subscription, deliveries) = subscribe(&apprentice, &mut server).await;
            assert!(subscription.pending_event().is_none());

            let received = built("t");
            deliveries
                .send(Ok(Event::User(received.clone())))
                .expect("delivered");
            assert_eq!(
                subscription.pending_event().expect("an item").expect("ok"),
                Windowed::Event(Event::User(received))
            );
            assert!(subscription.pending_event().is_none());
        }

        #[tokio::test]
        async fn notify_to_calls_back_through_the_window_until_the_end() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let (subscription, deliveries) = subscribe(&apprentice, &mut server).await;
            let seen = Arc::new(Mutex::new(Vec::new()));
            let notifier = subscription.notify_to({
                let seen = seen.clone();
                move |event| {
                    seen.lock().expect("not poisoned").push(event);
                    None
                }
            });
            let received = built("t");
            deliveries
                .send(Ok(Event::User(received.clone())))
                .expect("delivered");
            deliveries
                .send(Ok(Event::Meta(MetaEvent::End)))
                .expect("delivered");

            tokio::time::timeout(Duration::from_secs(5), notifier)
                .await
                .expect("ended in time")
                .expect("ended with End");
            assert_eq!(
                *seen.lock().expect("not poisoned"),
                [Event::User(received), Event::Meta(MetaEvent::End)]
            );
        }

        fn refused(code: ErrorCode) -> Result<Published, PublishError> {
            Err(PublishError::Refused(crate::event::ServerError {
                code,
                message: String::new(),
                log_index: None,
                part: None,
            }))
        }

        #[tokio::test]
        async fn a_refusal_that_can_pass_leaves_the_event_and_a_final_one_releases_it() {
            for (code, kept) in [
                (ErrorCode::Internal, true),
                (ErrorCode::Unavailable, true),
                (ErrorCode::Rejected, false),
                (ErrorCode::Malformed, false),
            ] {
                let (connection, mut server) = Connection::fake();
                let apprentice = connection.apprentice(2);
                let sent = spawn_send(&apprentice);
                next_publish(&mut server)
                    .await
                    .send(refused(code.clone()))
                    .expect("sent");
                assert!(matches!(
                    sent.await.expect("joined"),
                    Err(PublishError::Refused(_))
                ));
                assert_eq!(has_unanswered(&apprentice), kept, "{code:?}");
            }
        }

        #[tokio::test]
        async fn drain_that_fails_releases_the_bundles_it_did_not_send() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(4);
            let lost = || Err(PublishError::Connection(ConnectionError::Closed));
            for _ in 0..2 {
                let sent = spawn_send(&apprentice);
                next_publish(&mut server).await.send(lost()).expect("sent");
                let _ = sent.await;
            }

            let drained = spawn_drain(&apprentice);
            next_publish(&mut server).await.send(lost()).expect("sent");
            assert!(matches!(
                drained.await.expect("joined"),
                Err(PublishError::Connection(_))
            ));

            let drained = spawn_drain(&apprentice);
            for _ in 0..2 {
                next_publish(&mut server)
                    .await
                    .send(answer())
                    .expect("sent");
            }
            drained.await.expect("joined").expect("drained");
            assert!(!has_unanswered(&apprentice));
        }

        #[tokio::test]
        async fn drain_reports_a_bundle_that_the_group_rejects_and_releases_it() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let sent = spawn_send(&apprentice);
            let lost = Err(PublishError::Connection(ConnectionError::Closed));
            next_publish(&mut server).await.send(lost).expect("sent");
            let _ = sent.await;

            let drained = spawn_drain(&apprentice);
            let rejected = Ok(Published {
                group: Uuid::nil(),
                parts: vec![crate::protocol::PartOutcome {
                    id: Uuid::now_v7(),
                    outcome: crate::protocol::Outcome::Rejected {
                        reason: "no".to_string(),
                    },
                }],
            });
            next_publish(&mut server)
                .await
                .send(rejected)
                .expect("sent");
            assert!(matches!(
                drained.await.expect("joined"),
                Err(PublishError::Rejected(_))
            ));
            assert!(!has_unanswered(&apprentice));
        }

        #[tokio::test]
        async fn a_local_read_wakes_a_subscription_that_waits_for_room() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(1);
            let mut cursor = apprentice.local_cursor();
            let (mut subscription, deliveries) = subscribe(&apprentice, &mut server).await;
            let sent = spawn_send(&apprentice);
            next_publish(&mut server)
                .await
                .send(answer())
                .expect("sent");
            sent.await.expect("joined").expect("published");
            let received = built("t");
            deliveries
                .send(Ok(Event::User(received.clone())))
                .expect("delivered");

            let reader = tokio::spawn(async move { subscription.next().await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!reader.is_finished());

            assert!(matches!(cursor.pending(), Some(LocalItem::Event { .. })));
            let item = tokio::time::timeout(Duration::from_secs(5), reader)
                .await
                .expect("woken in time")
                .expect("joined");
            assert_eq!(
                item.expect("an item").expect("ok"),
                Windowed::Event(Event::User(received))
            );
        }

        #[tokio::test]
        async fn notify_to_publishes_what_the_callback_returns() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(2);
            let subscription = apprentice
                .subscribe_rows(Uuid::nil(), "rows")
                .expect("subscribed");
            let Command::Subscribe { deliveries, .. } = server.try_recv().expect("a subscribe")
            else {
                panic!("expected a subscribe");
            };
            let notifier = subscription.notify_to(|event| match event {
                Event::User(_) => Some((AckOrNack::Ack, vec![publishable("follow-on")])),
                _ => None,
            });
            deliveries
                .send(Ok(Event::User(built("t"))))
                .expect("delivered");
            next_publish(&mut server)
                .await
                .send(answer())
                .expect("sent");
            deliveries
                .send(Ok(Event::Meta(MetaEvent::End)))
                .expect("delivered");
            tokio::time::timeout(Duration::from_secs(5), notifier)
                .await
                .expect("ended in time")
                .expect("ended with End");
        }

        #[tokio::test]
        async fn a_subscription_that_started_late_reads_lagged_first() {
            let (connection, mut server) = Connection::fake();
            let apprentice = connection.apprentice(1);
            for _ in 0..2 {
                let sent = spawn_send(&apprentice);
                next_publish(&mut server)
                    .await
                    .send(answer())
                    .expect("sent");
                sent.await.expect("joined").expect("published");
            }
            let mut cursor = apprentice.local_cursor();
            assert_eq!(cursor.pending(), Some(LocalItem::Lagged(1)));
        }

        #[tokio::test]
        async fn an_apprentice_made_from_the_same_journal_keeps_what_the_server_did_not_answer() {
            let journal = Arc::new(MemoryJournal::new());
            let (connection, mut server) = Connection::fake();
            let first = connection
                .apprentice_with_journal(3, journal.clone())
                .await
                .expect("made");
            let sent = spawn_send(&first);
            // Never answered: the send is cancelled after the server has the event.
            let _unanswered = next_publish(&mut server).await;
            sent.abort();
            let _ = sent.await;
            let answered = spawn_send(&first);
            next_publish(&mut server)
                .await
                .send(answer())
                .expect("sent");
            answered.await.expect("joined").expect("published");
            first.flush_journal().await.expect("flushed");
            let group = first.group_id();
            drop(first);

            let second = connection
                .apprentice_with_journal(9, journal)
                .await
                .expect("made again");
            assert_eq!(second.group_id(), group);
            assert_eq!(second.target_bound(), 3);
            assert!(has_unanswered(&second));
            let drained = spawn_drain(&second);
            let reply = next_publish(&mut server).await;
            reply.send(answer()).expect("sent");
            drained.await.expect("joined").expect("drained");
            // The next position follows the two that were used.
            let mut cursor = second.local_cursor();
            let sent = spawn_send(&second);
            next_publish(&mut server)
                .await
                .send(answer())
                .expect("sent");
            sent.await.expect("joined").expect("published");
            let mut counters = Vec::new();
            while let Some(item) = cursor.pending() {
                if let LocalItem::Event { counter, .. } = item {
                    counters.push(counter);
                }
            }
            // Counter 1 was answered and released in the journal, so it is not restored.
            assert_eq!(counters, vec![0, 2]);
        }

        /// A journal that fails `append` while `failing` is set, and that can be slowed.
        #[derive(Default)]
        struct FlakyJournal {
            inner: MemoryJournal,
            failing: std::sync::atomic::AtomicBool,
            delay: Duration,
        }

        impl FlakyJournal {
            fn fail(&self, failing: bool) {
                self.failing
                    .store(failing, std::sync::atomic::Ordering::SeqCst);
            }
        }

        impl Journal for FlakyJournal {
            fn load(&self) -> JournalFuture<'_, JournalState> {
                self.inner.load()
            }

            fn append(&self, record: JournalRecord) -> JournalFuture<'_, ()> {
                Box::pin(async move {
                    tokio::time::sleep(self.delay).await;
                    if self.failing.load(std::sync::atomic::Ordering::SeqCst) {
                        return Err(JournalError::new(JournalErrorKind::Io, "refused"));
                    }
                    self.inner.append(record).await
                })
            }
        }

        async fn flaky(connection: &Connection, journal: &Arc<FlakyJournal>) -> Apprentice {
            connection
                .apprentice_with_journal(3, journal.clone())
                .await
                .expect("made")
        }

        #[tokio::test]
        async fn a_send_whose_journal_write_fails_sends_nothing_and_releases_its_events() {
            let journal = Arc::new(FlakyJournal::default());
            let (connection, mut server) = Connection::fake();
            let apprentice = flaky(&connection, &journal).await;
            journal.fail(true);
            let result = apprentice
                .send_events(Uuid::nil(), vec![publishable("t")])
                .await;
            assert!(matches!(result, Err(PublishError::Journal(_))));
            assert!(server.try_recv().is_err(), "nothing was sent");
            // Released as if answered: the event stays until room is needed, but no send waits
            // on it and `drain` does not send it.
            assert!(!has_unanswered(&apprentice));
            apprentice.drain().await.expect("drained");
            assert!(server.try_recv().is_err(), "drain sent nothing");
        }

        #[tokio::test]
        async fn an_unreadable_answer_is_journaled_with_its_count() {
            let journal = Arc::new(FlakyJournal::default());
            let (connection, mut server) = Connection::fake();
            let apprentice = flaky(&connection, &journal).await;
            let sent = spawn_send(&apprentice);
            next_publish(&mut server)
                .await
                .send(Err(PublishError::BadReply("garbled".to_string())))
                .expect("sent");
            assert!(matches!(
                sent.await.expect("joined"),
                Err(PublishError::BadReply(_))
            ));
            apprentice.flush_journal().await.expect("flushed");
            let state = journal.inner.state();
            assert_eq!(state.unanswered.len(), 1);
            assert_eq!(state.unanswered[0].unreadable, 1);
        }

        #[tokio::test]
        async fn a_subscription_is_journaled_before_subscribe_returns_and_restored() {
            let journal = Arc::new(FlakyJournal::default());
            let (connection, mut server) = Connection::fake();
            let apprentice = flaky(&connection, &journal).await;
            let consumer = Uuid::now_v7();
            let _subscription = apprentice
                .subscribe(Uuid::nil(), consumer, "t", SubscribeOptions::default())
                .await
                .expect("subscribed");
            assert!(matches!(server.try_recv(), Ok(Command::Subscribe { .. })));
            // No flush: the record was written before `subscribe` returned.
            let restored = connection
                .apprentice_with_journal(3, journal.clone())
                .await
                .expect("made again");
            let [subscription] = restored.restored_subscriptions() else {
                panic!("expected one restored subscription");
            };
            assert_eq!(subscription.consumer, consumer);
            assert_eq!(subscription.scope, Scope::Topic("t".to_string()));
        }

        #[tokio::test]
        async fn a_subscribe_whose_journal_write_fails_drops_the_new_subscription() {
            let journal = Arc::new(FlakyJournal::default());
            let (connection, mut server) = Connection::fake();
            let apprentice = flaky(&connection, &journal).await;
            journal.fail(true);
            let result = apprentice
                .subscribe(
                    Uuid::nil(),
                    Uuid::now_v7(),
                    "t",
                    SubscribeOptions::default(),
                )
                .await;
            assert!(matches!(result, Err(SubscribeError::Journal(_))));
            // The connection subscribed first, and the failed write dropped the subscription.
            assert!(matches!(server.try_recv(), Ok(Command::Subscribe { .. })));
            assert!(journal.inner.state().subscriptions.is_empty());
        }

        /// A journal that panics in `append` while `panicking` is set.
        #[derive(Default)]
        struct PanickingJournal {
            inner: MemoryJournal,
            panicking: std::sync::atomic::AtomicBool,
        }

        impl Journal for PanickingJournal {
            fn load(&self) -> JournalFuture<'_, JournalState> {
                self.inner.load()
            }

            fn append(&self, record: JournalRecord) -> JournalFuture<'_, ()> {
                Box::pin(async move {
                    if self.panicking.load(std::sync::atomic::Ordering::SeqCst) {
                        panic!("the journal panicked");
                    }
                    self.inner.append(record).await
                })
            }
        }

        #[tokio::test]
        async fn a_panic_in_the_journal_write_releases_the_events() {
            let journal = Arc::new(PanickingJournal::default());
            let (connection, mut server) = Connection::fake();
            let apprentice = connection
                .apprentice_with_journal(3, journal.clone())
                .await
                .expect("made");
            journal
                .panicking
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let result = apprentice
                .send_events(Uuid::nil(), vec![publishable("t")])
                .await;
            assert!(matches!(
                result,
                Err(PublishError::Journal(ref error)) if error.kind() == JournalErrorKind::Closed
            ));
            assert!(server.try_recv().is_err(), "nothing was sent");
            assert!(!has_unanswered(&apprentice));
        }

        #[tokio::test]
        async fn flush_reports_closed_when_the_writer_task_has_stopped() {
            let journal = Arc::new(PanickingJournal::default());
            let (connection, _server) = Connection::fake();
            let apprentice = connection
                .apprentice_with_journal(3, journal.clone())
                .await
                .expect("made");
            journal
                .panicking
                .store(true, std::sync::atomic::Ordering::SeqCst);
            // The writer task panics on this record, and stops.
            apprentice.set_target_bound(7);
            let error = apprentice
                .flush_journal()
                .await
                .expect_err("the writer has stopped");
            assert_eq!(error.kind(), JournalErrorKind::Closed);
        }

        #[tokio::test]
        async fn a_cancelled_send_whose_journal_write_then_fails_releases_its_events() {
            let journal = Arc::new(FlakyJournal {
                delay: Duration::from_millis(150),
                ..FlakyJournal::default()
            });
            let (connection, mut server) = Connection::fake();
            let apprentice = flaky(&connection, &journal).await;
            journal.fail(true);
            let sent = spawn_send(&apprentice);
            tokio::time::sleep(Duration::from_millis(50)).await;
            sent.abort();
            let _ = sent.await;
            tokio::time::timeout(Duration::from_secs(10), async {
                while has_unanswered(&apprentice) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the events were released");
            apprentice.drain().await.expect("drained");
            assert!(server.try_recv().is_err(), "nothing was sent");
        }

        #[tokio::test]
        async fn pending_records_are_written_in_order_after_a_failure() {
            let journal = Arc::new(FlakyJournal::default());
            let (connection, _server) = Connection::fake();
            let apprentice = flaky(&connection, &journal).await;
            journal.fail(true);
            for bound in [4, 5, 6] {
                apprentice.set_target_bound(bound);
            }
            apprentice.flush_journal().await.expect_err("still failing");
            assert_eq!(journal.inner.state().target_bound, Some(3));
            journal.fail(false);
            apprentice.flush_journal().await.expect("written on retry");
            // The journal keeps the last target bound that it was given, so the last one
            // written shows the order.
            assert_eq!(journal.inner.state().target_bound, Some(6));
        }

        /// A journal that cannot write `TargetBound(99)`, with an error that a second try does
        /// not fix.
        #[derive(Default)]
        struct PickyJournal {
            inner: MemoryJournal,
        }

        impl Journal for PickyJournal {
            fn load(&self) -> JournalFuture<'_, JournalState> {
                self.inner.load()
            }

            fn append(&self, record: JournalRecord) -> JournalFuture<'_, ()> {
                Box::pin(async move {
                    if matches!(record, JournalRecord::TargetBound(99)) {
                        return Err(JournalError::new(JournalErrorKind::Corrupt, "unwritable"));
                    }
                    self.inner.append(record).await
                })
            }
        }

        #[tokio::test]
        async fn a_record_that_can_never_be_written_does_not_block_the_ones_after_it() {
            let journal = Arc::new(PickyJournal::default());
            let (connection, _server) = Connection::fake();
            let apprentice = connection
                .apprentice_with_journal(3, journal.clone())
                .await
                .expect("made");
            apprentice.set_target_bound(99);
            apprentice.set_target_bound(8);
            let error = apprentice
                .flush_journal()
                .await
                .expect_err("a record was dropped");
            assert_eq!(error.kind(), JournalErrorKind::Corrupt);
            assert_eq!(journal.inner.state().target_bound, Some(8));
            // The dropped record is reported once; it is not queued again.
            apprentice.flush_journal().await.expect("nothing is left");
        }

        /// A journal whose store is gone for good once `closed` is set: from then on every
        /// append fails with `Closed`.
        #[derive(Default)]
        struct ClosedJournal {
            inner: MemoryJournal,
            closed: std::sync::atomic::AtomicBool,
            appends: std::sync::atomic::AtomicUsize,
        }

        impl Journal for ClosedJournal {
            fn load(&self) -> JournalFuture<'_, JournalState> {
                self.inner.load()
            }

            fn append(&self, record: JournalRecord) -> JournalFuture<'_, ()> {
                Box::pin(async move {
                    if !self.closed.load(std::sync::atomic::Ordering::SeqCst) {
                        return self.inner.append(record).await;
                    }
                    self.appends
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Err(JournalError::new(JournalErrorKind::Closed, "gone"))
                })
            }
        }

        #[tokio::test]
        async fn a_journal_that_fails_as_closed_is_not_retried() {
            let journal = Arc::new(ClosedJournal::default());
            let (connection, _server) = Connection::fake();
            let apprentice = connection
                .apprentice_with_journal(3, journal.clone())
                .await
                .expect("made");
            journal
                .closed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            for bound in [4, 5, 6] {
                apprentice.set_target_bound(bound);
            }
            apprentice.flush_journal().await.expect_err("dropped");
            let appends = journal.appends.load(std::sync::atomic::Ordering::SeqCst);
            assert_eq!(appends, 3, "each record was tried once");
            // Each record was tried once, and none stays queued to be tried again.
            apprentice.flush_journal().await.expect("nothing is left");
            assert_eq!(
                journal.appends.load(std::sync::atomic::Ordering::SeqCst),
                appends
            );
        }

        #[tokio::test]
        async fn an_unreadable_count_survives_a_restart_and_counts_toward_the_limit() {
            let journal = Arc::new(MemoryJournal::new());
            let (connection, mut server) = Connection::fake();
            let unreadable = || Err(PublishError::BadReply("garbled".to_string()));
            let first = connection
                .apprentice_with_journal(3, journal.clone())
                .await
                .expect("made");
            let sent = spawn_send(&first);
            next_publish(&mut server)
                .await
                .send(unreadable())
                .expect("sent");
            assert!(sent.await.expect("joined").is_err());
            first.flush_journal().await.expect("flushed");
            drop(first);

            let second = connection
                .apprentice_with_journal(3, journal.clone())
                .await
                .expect("made again");
            // One unreadable answer came from the first run, so two more give the event up.
            for _ in 0..2 {
                assert!(has_unanswered(&second));
                let drained = spawn_drain(&second);
                next_publish(&mut server)
                    .await
                    .send(unreadable())
                    .expect("sent");
                assert!(drained.await.expect("joined").is_err());
            }
            assert!(!has_unanswered(&second));
        }

        #[tokio::test]
        async fn a_changed_target_bound_is_journaled() {
            let journal = Arc::new(FlakyJournal::default());
            let (connection, _server) = Connection::fake();
            let apprentice = flaky(&connection, &journal).await;
            apprentice.set_target_bound(7);
            apprentice.flush_journal().await.expect("flushed");
            assert_eq!(journal.inner.state().target_bound, Some(7));
        }

        #[tokio::test]
        async fn a_failed_record_is_reported_by_flush_and_written_by_a_later_one() {
            let journal = Arc::new(FlakyJournal::default());
            let (connection, _server) = Connection::fake();
            let apprentice = flaky(&connection, &journal).await;
            journal.fail(true);
            apprentice.set_target_bound(7);
            let error = apprentice
                .flush_journal()
                .await
                .expect_err("a failed write");
            assert_eq!(error.kind(), JournalErrorKind::Io);
            assert_eq!(journal.inner.state().target_bound, Some(3));
            journal.fail(false);
            apprentice.flush_journal().await.expect("written on retry");
            assert_eq!(journal.inner.state().target_bound, Some(7));
        }

        #[tokio::test]
        async fn a_cancelled_send_still_journals_its_events_and_drain_waits_for_them() {
            let journal = Arc::new(FlakyJournal {
                delay: Duration::from_millis(150),
                ..FlakyJournal::default()
            });
            let (connection, mut server) = Connection::fake();
            let apprentice = flaky(&connection, &journal).await;
            let sent = spawn_send(&apprentice);
            tokio::time::sleep(Duration::from_millis(50)).await;
            sent.abort();
            let _ = sent.await;
            assert!(journal.inner.state().unanswered.is_empty());
            // The write is still running, so the events are still in flight, and drain leaves
            // them alone.
            apprentice.drain().await.expect("drained");
            assert!(server.try_recv().is_err(), "drain sent nothing");
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(journal.inner.state().unanswered.len(), 1);
            assert!(has_unanswered(&apprentice));
        }
    }
}
