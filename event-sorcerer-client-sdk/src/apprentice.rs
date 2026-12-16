//! The ephemeral apprentice tier: [`Apprentice`], an in-memory bounded window of the events that
//! it published and received, in front of a [`Connection`]. The crate documentation describes the
//! behaviour; [`Window`] is the logic, kept free of I/O so that it can be tested alone.

use std::collections::HashMap;
use std::collections::VecDeque;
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
use uuid::Uuid;

use crate::connection::Connection;
use crate::connection::ConnectionError;
use crate::connection::PublishError;
use crate::connection::Scope;
use crate::connection::SubscribeOptions;
use crate::connection::Subscription;
use crate::event::Event;
use crate::event::LogEvent;
use crate::event::Publishable;
use crate::kind::LogKind;
use crate::protocol::Published;

/// Whose events an entry is, and so which cursors read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Feed {
    /// Events that this apprentice published.
    Published,
    /// Events that one subscription received, named by its cursor.
    Received(u64),
}

struct Entry<T> {
    counter: u64,
    feed: Feed,
    item: T,
    /// For a published event: the server has answered it.
    acked: bool,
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
    wakers: Vec<Waker>,
}

impl<T: Clone> Window<T> {
    fn new(target_bound: usize) -> Window<T> {
        Window {
            entries: VecDeque::new(),
            next_counter: 0,
            target_bound,
            current_bound: target_bound,
            cursors: HashMap::new(),
            next_cursor: 0,
            evicted: HashMap::new(),
            wakers: Vec::new(),
        }
    }

    /// Sets the bound that the window moves toward. A higher one applies at once; a lower one
    /// applies as evictions happen, one slot each.
    fn set_target_bound(&mut self, target: usize) {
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
        self.cursors.remove(&cursor);
        self.wake();
    }

    fn evictable(&self, entry: &Entry<T>) -> bool {
        if entry.feed == Feed::Published && !entry.acked {
            return false;
        }
        !self
            .cursors
            .values()
            .any(|c| c.feed == entry.feed && c.next <= entry.counter)
    }

    /// Evicts the oldest evictable entry. While the current bound is above the target, the slot
    /// is given up instead of freed.
    fn evict_oldest(&mut self) -> bool {
        let Some(index) = self.entries.iter().position(|e| self.evictable(e)) else {
            return false;
        };
        let entry = self.entries.remove(index).expect("the index is in range");
        *self.evicted.entry(entry.feed).or_default() += 1;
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

    /// Whether a received event could be stored now. While the window is shrinking, each
    /// eviction gives up a slot, so room can take several evictions.
    fn can_accept(&self) -> bool {
        let len = self.entries.len();
        if len < self.current_bound {
            return true;
        }
        let needed = len - self.target_bound + 1;
        self.entries.iter().filter(|e| self.evictable(e)).count() >= needed
    }

    fn push(&mut self, feed: Feed, make: impl FnOnce(u64) -> T) -> Result<u64, Full> {
        self.make_room()?;
        let counter = self.next_counter;
        self.next_counter += 1;
        self.entries.push_back(Entry {
            counter,
            feed,
            item: make(counter),
            acked: false,
        });
        Ok(counter)
    }

    /// Appends a published event, whose item is made from its counter.
    fn push_published(&mut self, make: impl FnOnce(u64) -> T) -> Result<u64, Full> {
        self.push(Feed::Published, make)
    }

    /// Appends an event that `cursor`'s subscription received.
    fn push_received(&mut self, cursor: u64, item: T) -> Result<u64, Full> {
        self.push(Feed::Received(cursor), |_| item)
    }

    /// Removes published entries without counting them as evicted, to undo a partial append.
    fn remove(&mut self, counters: &[u64]) {
        self.entries.retain(|e| !counters.contains(&e.counter));
    }

    /// Marks published events as answered, so that they can be evicted.
    fn ack(&mut self, counters: &[u64]) {
        for entry in &mut self.entries {
            if counters.contains(&entry.counter) {
                entry.acked = true;
            }
        }
        self.wake();
    }

    /// The published events that the server has not answered, oldest first.
    fn unacked(&self) -> Vec<(u64, T)> {
        self.entries
            .iter()
            .filter(|e| e.feed == Feed::Published && !e.acked)
            .map(|e| (e.counter, e.item.clone()))
            .collect()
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
            .find(|e| e.feed == feed && e.counter >= next)?;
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

    fn wake(&mut self) {
        for waker in self.wakers.drain(..) {
            waker.wake();
        }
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

/// A bundle that was published and not yet answered.
struct Unsent {
    group: GroupId,
    bundle: u64,
    events: Vec<(u64, Publishable)>,
}

type Shared = Arc<Mutex<Window<Stored>>>;

fn lock(window: &Shared) -> MutexGuard<'_, Window<Stored>> {
    window.lock().unwrap_or_else(PoisonError::into_inner)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

impl Connection {
    /// Makes an ephemeral [`Apprentice`] on this connection, with `target_bound` as the size of
    /// its window in events. There is no default.
    pub fn apprentice(&self, target_bound: usize) -> Apprentice {
        Apprentice {
            connection: self.clone(),
            group: Uuid::now_v7(),
            window: Arc::new(Mutex::new(Window::new(target_bound))),
        }
    }
}

/// The ephemeral apprentice tier: a [`Connection`] with a bounded in-memory window of the events
/// that it published and received. See the crate documentation. Cheap to clone; every clone
/// shares the window.
#[derive(Clone)]
pub struct Apprentice {
    connection: Connection,
    group: GroupId,
    window: Shared,
}

impl Apprentice {
    /// The apprentice's own group id, a UUIDv7 made with it, which its `es-positions` entries
    /// carry. It means nothing after the session.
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
    /// events are evicted, and never drops an event that is unacked or unread.
    pub fn set_target_bound(&self, target_bound: usize) {
        lock(&self.window).set_target_bound(target_bound);
    }

    /// Publishes `events` to `group` as [`Connection::send_events`] does, after keeping them in
    /// the window with their `es-positions` entries.
    ///
    /// Fails with [`PublishError::BufferFull`], having kept and sent nothing, if the window
    /// cannot make room for every event. Once the server answers, the events can be evicted. If
    /// the connection is lost or the answer is unreadable, they stay in the window, and
    /// [`Apprentice::drain`] sends them again.
    pub async fn send_events(
        &self,
        group: GroupId,
        events: Vec<Publishable>,
    ) -> Result<Published, PublishError> {
        if events.is_empty() {
            return Err(PublishError::NoEvents);
        }
        let (counters, positioned) = self.append(group, events)?;
        let answer = self.connection.send_events(group, positioned).await;
        self.acknowledge(&answer, &counters);
        answer
    }

    /// Sends again every published event that the server has not answered, one bundle at a
    /// time, as it was first sent. It stops at the first failure. Sending an event twice is
    /// safe, because the server reports a repeated `es-id` as a duplicate.
    pub async fn drain(&self) -> Result<(), PublishError> {
        let mut bundles: Vec<Unsent> = Vec::new();
        for (counter, stored) in lock(&self.window).unacked() {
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
        for unsent in bundles {
            let (counters, events): (Vec<u64>, Vec<Publishable>) =
                unsent.events.into_iter().unzip();
            let answer = self.connection.send_events(unsent.group, events).await;
            self.acknowledge(&answer, &counters);
            answer?;
        }
        Ok(())
    }

    /// Keeps `events` in the window, each with its position, and returns their counters and the
    /// positioned events to send.
    fn append(
        &self,
        group: GroupId,
        events: Vec<Publishable>,
    ) -> Result<(Vec<u64>, Vec<Publishable>), PublishError> {
        let mut window = lock(&self.window);
        let bundle = window.next_counter;
        let mut counters = Vec::with_capacity(events.len());
        let mut positioned = Vec::with_capacity(events.len());
        for event in events {
            let pushed = window.push_published(|counter| {
                let now = now_ms();
                let entry = PositionEntry {
                    group: self.group,
                    index: counter,
                    part: 0,
                    topic: event.topic().to_string(),
                    observed_at: now,
                    group_observed_at: now,
                };
                let event = event.with_position(entry);
                positioned.push(event.clone());
                Stored::Published {
                    group,
                    bundle,
                    event,
                }
            });
            match pushed {
                Ok(counter) => counters.push(counter),
                Err(Full) => {
                    window.remove(&counters);
                    return Err(PublishError::BufferFull);
                }
            }
        }
        Ok((counters, positioned))
    }

    /// Lets `counters` be evicted if the server answered. A lost connection or an unreadable
    /// answer is not an answer: the publish may or may not have committed.
    fn acknowledge(&self, answer: &Result<Published, PublishError>, counters: &[u64]) {
        if matches!(answer, Ok(_) | Err(PublishError::Refused(_))) {
            lock(&self.window).ack(counters);
        }
    }

    /// Subscribes as [`Connection::subscribe`] does, through the window.
    pub fn subscribe(
        &self,
        group: GroupId,
        consumer: Uuid,
        scope: impl Into<Scope>,
        options: SubscribeOptions,
    ) -> Result<ApprenticeSubscription, ConnectionError> {
        let upstream = self.connection.subscribe(group, consumer, scope, options)?;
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

    fn wrap(&self, upstream: Subscription) -> ApprenticeSubscription {
        let cursor = lock(&self.window).register(false);
        ApprenticeSubscription {
            upstream,
            window: self.window.clone(),
            cursor,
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

/// What an [`ApprenticeSubscription`] yields.
#[derive(Clone, Debug, PartialEq)]
pub enum Windowed {
    /// An event, or a meta event, from the subscription.
    Event(Event),
    /// The subscription's cursor missed this many events, because they were evicted first.
    Lagged(u64),
}

/// A [`Subscription`] read through an [`Apprentice`]'s window. It has the subscription's
/// [`Stream`], `ack`, `nack`, `id`, `group` and `consumer`, except that the stream yields
/// [`Windowed`] items.
///
/// Received events enter the window when the stream is polled, and are not evicted until the
/// stream has yielded them. When the window has no room, the stream stops reading the upstream
/// subscription until room frees, so no event is lost. Meta events are not in any log, so they
/// pass through without entering the window.
pub struct ApprenticeSubscription {
    upstream: Subscription,
    window: Shared,
    cursor: u64,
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
}

impl Stream for ApprenticeSubscription {
    type Item = Result<Windowed, ConnectionError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let mut window = lock(&this.window);
        loop {
            match window.read(this.cursor) {
                Some(Read::Lagged(n)) => return Poll::Ready(Some(Ok(Windowed::Lagged(n)))),
                Some(Read::Item {
                    item: Stored::Received(event),
                    ..
                }) => return Poll::Ready(Some(Ok(Windowed::Event(event)))),
                Some(Read::Item { .. }) | None => {}
            }
            if !window.can_accept() {
                window.park(cx.waker());
                return Poll::Pending;
            }
            match Pin::new(&mut this.upstream).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e))),
                Poll::Ready(Some(Ok(event @ Event::Meta(_)))) => {
                    return Poll::Ready(Some(Ok(Windowed::Event(event))))
                }
                Poll::Ready(Some(Ok(event))) => {
                    window
                        .push_received(this.cursor, Stored::Received(event))
                        .expect("can_accept held, so there is room");
                }
            }
        }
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
    /// The next published event that this cursor has not read, if there is one. Returns at once.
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
        window.ack(&[counter]);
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
        window.ack(&[0]);
        assert_eq!(window.push_published(|_| "c"), Ok(2));
        assert_eq!(counters(&window), [1, 2]);
    }

    #[test]
    fn an_answered_event_stays_in_the_window_until_room_is_needed() {
        let mut window = Window::new(3);
        let counter = publish_acked(&mut window);
        assert_eq!(counters(&window), [counter]);
        assert_eq!(window.unacked(), []);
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
    fn a_failed_append_can_be_undone_without_counting_evictions() {
        let mut window = Window::new(2);
        let a = window.push_published(|_| "a").expect("room");
        window.remove(&[a]);
        assert!(window.entries.is_empty());
        assert_eq!(window.evicted.get(&Feed::Published), None);
    }
}
