//! Where the health projector delivers its verdicts.
//!
//! A [`HealthSink`] receives only the nodes whose health changed, as [`HealthChange`]s. The
//! projector keeps one baseline per sink: the verdicts that the sink last accepted. After a failed
//! delivery the baseline stays where it was. The projector retries on its next delivery attempt,
//! which happens on every change of the raft metrics and on every timer tick. A retry sends the
//! current verdicts' difference from the baseline, which need not be the change that failed.
//!
//! A sink either orders its writes by the projector's `last_applied` raft index or it does not
//! ([`HealthSink::orders_by_last_applied`]). The SDK's projection write guard drops a write whose
//! `source_index` does not exceed the stored row's, and a timer re-judge runs at an unchanged
//! `last_applied`. So the timer drives only the sinks that do not order by `last_applied`. A sink
//! that does order by it ([`crate::health::ProjectionSink`]) keeps its own state, and the
//! projector calls [`HealthSink::sync`] on it after each catch-up instead of [`HealthSink::apply`].
//!
//! Sinks in this module:
//!
//! - [`BroadcastSink`] fans one stream of changes out to several sinks, with a baseline per child,
//!   so that one failing child does not stop the others.
//! - [`ConsoleSink`] writes one line per transition to stdout, stderr or a file.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::EventSorcererNode;
use futures::future::BoxFuture;
use tokio::sync::Mutex;

use crate::health::HealthFold;
use crate::health::NodeHealth;

/// One node whose verdict changed since a sink's baseline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthChange {
    pub node_id: NodeId,
    /// The verdict that the sink last accepted; `None` if it has never had one for this node.
    pub old: Option<NodeHealth>,
    /// The verdict now; `None` when the node no longer has one (for example, it left the
    /// membership).
    pub new: Option<NodeHealth>,
}

/// What an ordered sink needs to bring its own state up to date.
pub struct SyncContext<'a> {
    pub node: &'a EventSorcererNode,
    pub fold: &'a HealthFold,
    /// The projector's `last_applied` raft index.
    pub source_index: u64,
    /// Whether this catch-up folded a new sample.
    pub folded: bool,
}

/// How long the projector waits for one call to [`HealthSink::apply`]. A call that takes longer
/// counts as a failure, so that a hung sink cannot stall the projector's loop.
pub const APPLY_TIMEOUT: Duration = Duration::from_secs(10);

/// A place that the health projector delivers verdicts to.
pub trait HealthSink: Send + Sync {
    /// Whether this sink orders its writes by the projector's `last_applied` index. The timer
    /// drives only sinks that return false.
    fn orders_by_last_applied(&self) -> bool;

    /// Delivers `changes`, observed at `at` (milliseconds since the Unix epoch), or says why it
    /// could not. The projector gives up on a call after [`APPLY_TIMEOUT`]. On `Err` or a
    /// timeout the sink's baseline stays where it was, and the projector's next delivery attempt
    /// sends the difference between the current verdicts and that baseline.
    ///
    /// `changes` holds every change in a node's [`NodeHealth`], including ones that leave its
    /// status as it was (a new role, term or leader). A sink that cares only about status must
    /// skip those itself; [`ConsoleSink`] does.
    fn apply<'a>(
        &'a self,
        changes: &'a [HealthChange],
        at: i64,
    ) -> BoxFuture<'a, anyhow::Result<()>>;

    /// Called after each catch-up on a sink for which [`Self::orders_by_last_applied`] is true.
    /// Such a sink compares the fold with its own state. The default does nothing.
    fn sync<'a>(&'a self, _ctx: &'a SyncContext<'a>) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Called when the projector stops being active, so that a sink with state of its own can
    /// forget it. The default does nothing.
    fn deactivated(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// The changes that take `baseline` to `current`, in node order.
pub fn diff(
    baseline: &BTreeMap<NodeId, NodeHealth>,
    current: &BTreeMap<NodeId, NodeHealth>,
) -> Vec<HealthChange> {
    let mut changes: Vec<HealthChange> = current
        .iter()
        .filter(|(node_id, health)| baseline.get(node_id) != Some(health))
        .map(|(node_id, health)| HealthChange {
            node_id: *node_id,
            old: baseline.get(node_id).cloned(),
            new: Some(health.clone()),
        })
        .collect();
    changes.extend(
        baseline
            .iter()
            .filter(|(node_id, _)| !current.contains_key(node_id))
            .map(|(node_id, health)| HealthChange {
                node_id: *node_id,
                old: Some(health.clone()),
                new: None,
            }),
    );
    changes.sort_by_key(|change| change.node_id);
    changes
}

/// The verdicts that each sink last accepted, one map per sink, in the sinks' order.
pub struct Baselines(Vec<BTreeMap<NodeId, NodeHealth>>);

impl Baselines {
    pub fn new(sinks: usize) -> Self {
        Self(vec![BTreeMap::new(); sinks])
    }
}

/// Sends each sink that does not order by `last_applied` the changes since its baseline. A sink
/// that accepts them has its baseline moved to `health`. A sink that fails, or that takes longer
/// than [`APPLY_TIMEOUT`], keeps its baseline, so that it is next sent the difference between the
/// then-current verdicts and that baseline, and the failure is logged with `group_id`.
pub async fn push_changes(
    group_id: GroupId,
    sinks: &[Arc<dyn HealthSink>],
    baselines: &mut Baselines,
    health: &BTreeMap<NodeId, NodeHealth>,
    at: i64,
) {
    for (index, (sink, baseline)) in sinks.iter().zip(baselines.0.iter_mut()).enumerate() {
        if sink.orders_by_last_applied() {
            continue;
        }
        let changes = diff(baseline, health);
        if changes.is_empty() {
            continue;
        }
        let result = match tokio::time::timeout(APPLY_TIMEOUT, sink.apply(&changes, at)).await {
            Ok(result) => result,
            Err(_) => Err(anyhow::anyhow!("timed out after {APPLY_TIMEOUT:?}")),
        };
        match result {
            Ok(()) => *baseline = health.clone(),
            Err(e) => {
                tracing::warn!(
                    group = %group_id,
                    sink = index,
                    error = format!("{e:#}"),
                    "a health sink did not accept its changes; it will be sent the current difference from its baseline on the next delivery attempt"
                );
            }
        }
    }
}

struct Child {
    sink: Arc<dyn HealthSink>,
    /// What this child last accepted.
    baseline: Mutex<BTreeMap<NodeId, NodeHealth>>,
}

/// Sends the same changes to several sinks. Each child has its own baseline, so a child that
/// failed is sent what it missed on a later call, and one failing child does not stop the others.
/// When any child fails, [`Self::apply`] fails too, so the projector's baseline for the broadcast
/// stays put and the failed child gets its retry on the next delivery attempt. Each child's
/// `apply` runs inside the broadcast's own [`APPLY_TIMEOUT`], shared by all children.
pub struct BroadcastSink {
    children: Vec<Child>,
    /// What the projector last saw this sink accept: the verdicts that the changes in the next
    /// `apply` are measured against.
    confirmed: Mutex<BTreeMap<NodeId, NodeHealth>>,
}

impl BroadcastSink {
    /// Fails if a child orders by `last_applied`: such a sink needs the fold, which a broadcast
    /// does not have.
    pub fn new(children: Vec<Arc<dyn HealthSink>>) -> anyhow::Result<Self> {
        anyhow::ensure!(
            children.iter().all(|sink| !sink.orders_by_last_applied()),
            "a broadcast sink cannot have a child that orders by last_applied"
        );
        Ok(Self {
            children: children
                .into_iter()
                .map(|sink| Child {
                    sink,
                    baseline: Mutex::new(BTreeMap::new()),
                })
                .collect(),
            confirmed: Mutex::new(BTreeMap::new()),
        })
    }
}

impl HealthSink for BroadcastSink {
    fn orders_by_last_applied(&self) -> bool {
        false
    }

    fn apply<'a>(
        &'a self,
        changes: &'a [HealthChange],
        at: i64,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let mut confirmed = self.confirmed.lock().await;
            let mut current = confirmed.clone();
            for change in changes {
                match &change.new {
                    Some(health) => current.insert(change.node_id, health.clone()),
                    None => current.remove(&change.node_id),
                };
            }
            let results = futures::future::join_all(self.children.iter().map(|child| {
                let current = &current;
                async move {
                    let mut baseline = child.baseline.lock().await;
                    let changes = diff(&baseline, current);
                    if changes.is_empty() {
                        return Ok(());
                    }
                    child.sink.apply(&changes, at).await?;
                    *baseline = current.clone();
                    Ok::<(), anyhow::Error>(())
                }
            }))
            .await;
            let failures: Vec<String> = results
                .into_iter()
                .enumerate()
                .filter_map(|(index, result)| result.err().map(|e| format!("child {index}: {e:#}")))
                .collect();
            anyhow::ensure!(
                failures.is_empty(),
                "{} broadcast child(ren) failed: {}",
                failures.len(),
                failures.join("; ")
            );
            *confirmed = current;
            Ok(())
        })
    }

    /// Forgets what the projector last saw this sink accept, and tells the children. After a
    /// reactivation the projector starts from an empty baseline, so the next changes list only
    /// the nodes that currently have a verdict. Starting `confirmed` empty lets each child's own
    /// baseline report a node that is no longer there as removed (`new: None`).
    fn deactivated(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.confirmed.lock().await.clear();
            futures::future::join_all(self.children.iter().map(|child| child.sink.deactivated()))
                .await;
        })
    }
}

/// Writes one line per status transition, such as `node 3: up -> down`, to stdout, stderr or a
/// file. A node with no verdict on one side of the transition shows `none` there. A change that
/// leaves the status as it was (a new role, term or leader) is delivered to the sink and skipped.
pub struct ConsoleSink {
    out: Mutex<Box<dyn Write + Send>>,
}

impl ConsoleSink {
    pub fn new(out: Box<dyn Write + Send>) -> Self {
        Self {
            out: Mutex::new(out),
        }
    }

    pub fn stdout() -> Self {
        Self::new(Box::new(std::io::stdout()))
    }

    pub fn stderr() -> Self {
        Self::new(Box::new(std::io::stderr()))
    }

    /// Appends to the file at `path`, creating it if it does not exist.
    pub fn file(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        Ok(Self::new(Box::new(file)))
    }
}

fn describe(health: &Option<NodeHealth>) -> String {
    health
        .as_ref()
        .map_or_else(|| "none".to_string(), |health| health.status.to_string())
}

/// Whether `change` moves a node between statuses, or to or from having no verdict.
fn changes_status(change: &HealthChange) -> bool {
    match (&change.old, &change.new) {
        (Some(old), Some(new)) => old.status != new.status,
        _ => true,
    }
}

impl HealthSink for ConsoleSink {
    fn orders_by_last_applied(&self) -> bool {
        false
    }

    fn apply<'a>(
        &'a self,
        changes: &'a [HealthChange],
        _at: i64,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let mut out = self.out.lock().await;
            for change in changes.iter().filter(|change| changes_status(change)) {
                writeln!(
                    out,
                    "node {}: {} -> {}",
                    change.node_id,
                    describe(&change.old),
                    describe(&change.new)
                )?;
            }
            out.flush()?;
            Ok(())
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Mutex as StdMutex;

    use event_sorcerer_sdk::bundle::Bundle;
    use uuid::Uuid;

    use super::*;
    use crate::health::tests::ManualClock;
    use crate::health::HealthConfig;
    use crate::health::ProjectionSink;
    use crate::health::Status;
    use crate::sample::tests::id;
    use crate::sample::Membership;
    use crate::sample::Role;
    use crate::sample::Sample;
    use crate::sample::Trigger;
    use crate::MetricsForwarder;

    const GROUP: GroupId = GroupId::from_u128(9);

    fn fold_with(clock: Arc<ManualClock>) -> HealthFold {
        let config = HealthConfig {
            stale_after: Duration::from_secs(30),
            lagging_after: 100,
        };
        HealthFold::with_clock(GROUP, config, clock)
    }

    fn follower(node: u128, at: i64) -> Sample {
        Sample {
            node_id: id(node),
            group_id: GROUP,
            sampled_at: at,
            trigger: Trigger::Interval,
            role: Role::Follower,
            term: 2,
            current_leader: Some(id(1)),
            last_applied: Some(10),
            last_log_index: Some(10),
            membership: Membership {
                voters: [1, 2, 3].map(id).into(),
                learners: BTreeSet::new(),
            },
            leader_view: None,
        }
    }

    fn health(node: u128, status: Status) -> NodeHealth {
        NodeHealth {
            node_id: id(node),
            status,
            role: Some(Role::Follower),
            term: Some(2),
            current_leader: Some(id(1)),
        }
    }

    fn statuses(changes: &[HealthChange]) -> Vec<(NodeId, Option<Status>, Option<Status>)> {
        changes
            .iter()
            .map(|change| {
                (
                    change.node_id,
                    change.old.as_ref().map(|health| health.status),
                    change.new.as_ref().map(|health| health.status),
                )
            })
            .collect()
    }

    /// Records every call to `apply`, including the ones that it fails.
    pub(crate) struct Recorder {
        ordered: bool,
        pub(crate) failing: AtomicBool,
        calls: StdMutex<Vec<Vec<HealthChange>>>,
    }

    impl Recorder {
        pub(crate) fn new(ordered: bool, failing: bool) -> Arc<Self> {
            Arc::new(Self {
                ordered,
                failing: AtomicBool::new(failing),
                calls: StdMutex::new(Vec::new()),
            })
        }

        pub(crate) fn calls(&self) -> Vec<Vec<HealthChange>> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl HealthSink for Recorder {
        fn orders_by_last_applied(&self) -> bool {
            self.ordered
        }

        fn apply<'a>(
            &'a self,
            changes: &'a [HealthChange],
            _at: i64,
        ) -> BoxFuture<'a, anyhow::Result<()>> {
            Box::pin(async move {
                self.calls.lock().unwrap().push(changes.to_vec());
                anyhow::ensure!(!self.failing.load(Ordering::SeqCst), "the sink is down");
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn the_timer_marks_a_silent_node_down_for_a_sink_that_does_not_order_by_last_applied() {
        let clock = ManualClock::new();
        let mut fold = fold_with(clock.clone());
        fold.fold(follower(2, 1_000), Uuid::from_u128(1), 1_000, None);
        fold.fold(follower(3, 1_000), Uuid::from_u128(2), 1_000, None);
        let recorder = Recorder::new(false, false);
        let sinks: Vec<Arc<dyn HealthSink>> = vec![recorder.clone()];
        let mut baselines = Baselines::new(1);

        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;
        assert_eq!(
            statuses(&recorder.calls()[0]),
            vec![
                (id(2), None, Some(Status::Up)),
                (id(3), None, Some(Status::Up))
            ]
        );

        // Nothing new is folded; the clock moves past `stale_after`.
        clock.advance(Duration::from_secs(20));
        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;
        assert_eq!(recorder.calls().len(), 1, "no change yet");

        clock.advance(Duration::from_secs(11));
        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;
        assert_eq!(recorder.calls().len(), 2);
        assert_eq!(
            statuses(&recorder.calls()[1]),
            vec![
                (id(2), Some(Status::Up), Some(Status::Down)),
                (id(3), Some(Status::Up), Some(Status::Down))
            ]
        );
    }

    #[tokio::test]
    async fn the_timer_does_not_drive_a_sink_that_orders_by_last_applied() {
        let clock = ManualClock::new();
        let mut fold = fold_with(clock.clone());
        fold.fold(follower(2, 1_000), Uuid::from_u128(1), 1_000, None);
        let ordered = Recorder::new(true, false);
        let sinks: Vec<Arc<dyn HealthSink>> = vec![ordered.clone()];
        let mut baselines = Baselines::new(1);

        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;
        clock.advance(Duration::from_secs(60));
        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;
        assert!(ordered.calls().is_empty());
    }

    #[test]
    fn the_projection_sink_orders_by_last_applied() {
        struct Nowhere;
        impl MetricsForwarder for Nowhere {
            fn forward(&self, _bundle: Bundle<'static>) -> BoxFuture<'_, anyhow::Result<()>> {
                Box::pin(async { Ok(()) })
            }
        }
        assert!(ProjectionSink::new(Arc::new(Nowhere)).orders_by_last_applied());
    }

    #[test]
    fn a_diff_with_an_addition_and_a_removal_lists_both_in_node_order() {
        let baseline: BTreeMap<NodeId, NodeHealth> = [(id(2), health(2, Status::Up))].into();
        let current: BTreeMap<NodeId, NodeHealth> = [(id(3), health(3, Status::Up))].into();
        let changes = diff(&baseline, &current);
        assert_eq!(
            statuses(&changes),
            vec![
                (id(2), Some(Status::Up), None),
                (id(3), None, Some(Status::Up))
            ]
        );
        assert_eq!(changes[0].new, None);
    }

    /// Never finishes, and counts how many times it was called.
    struct Hung(AtomicUsize);

    impl HealthSink for Hung {
        fn orders_by_last_applied(&self) -> bool {
            false
        }

        fn apply<'a>(
            &'a self,
            _changes: &'a [HealthChange],
            _at: i64,
        ) -> BoxFuture<'a, anyhow::Result<()>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(std::future::pending())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_sink_times_out_keeps_its_baseline_and_does_not_stop_the_others() {
        let mut fold = fold_with(ManualClock::new());
        fold.fold(follower(2, 1_000), Uuid::from_u128(1), 1_000, None);
        let hung = Arc::new(Hung(AtomicUsize::new(0)));
        let steady = Recorder::new(false, false);
        let sinks: Vec<Arc<dyn HealthSink>> = vec![hung.clone(), steady.clone()];
        let mut baselines = Baselines::new(2);

        let started = tokio::time::Instant::now();
        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;
        assert_eq!(started.elapsed(), APPLY_TIMEOUT);
        assert_eq!(steady.calls().len(), 1);

        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;
        assert_eq!(
            hung.0.load(Ordering::SeqCst),
            2,
            "the hung sink's baseline did not move, so it is sent the change again"
        );
        assert_eq!(steady.calls().len(), 1, "the steady sink has nothing new");
    }

    #[tokio::test]
    async fn a_failed_delivery_leaves_the_baseline_so_the_same_change_is_sent_again() {
        let clock = ManualClock::new();
        let mut fold = fold_with(clock);
        fold.fold(follower(2, 1_000), Uuid::from_u128(1), 1_000, None);
        let flaky = Recorder::new(false, true);
        let steady = Recorder::new(false, false);
        let sinks: Vec<Arc<dyn HealthSink>> = vec![flaky.clone(), steady.clone()];
        let mut baselines = Baselines::new(2);

        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;
        flaky.failing.store(false, Ordering::SeqCst);
        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;
        push_changes(GROUP, &sinks, &mut baselines, &fold.health(), 0).await;

        let first = vec![HealthChange {
            node_id: id(2),
            old: None,
            new: Some(fold.health()[&id(2)].clone()),
        }];
        assert_eq!(flaky.calls(), vec![first.clone(), first.clone()]);
        assert_eq!(steady.calls(), vec![first], "the baseline moved on success");
    }

    #[tokio::test]
    async fn a_failing_broadcast_child_does_not_stop_the_others_and_is_retried() {
        let failing = Recorder::new(false, true);
        let healthy = Recorder::new(false, false);
        let broadcast = BroadcastSink::new(vec![failing.clone(), healthy.clone()]).unwrap();
        let changes = vec![HealthChange {
            node_id: id(2),
            old: None,
            new: Some(health(2, Status::Up)),
        }];

        assert!(broadcast.apply(&changes, 0).await.is_err());
        assert_eq!(healthy.calls(), vec![changes.clone()]);

        failing.failing.store(false, Ordering::SeqCst);
        broadcast.apply(&changes, 0).await.unwrap();
        assert_eq!(failing.calls(), vec![changes.clone(), changes.clone()]);
        assert_eq!(
            healthy.calls().len(),
            1,
            "a child that accepted the changes is not sent them twice"
        );

        broadcast.apply(&[], 0).await.unwrap();
        assert_eq!(failing.calls().len(), 2);
    }

    #[tokio::test]
    async fn a_broadcast_reports_a_node_removed_while_inactive_as_removed_after_reactivation() {
        let child = Recorder::new(false, false);
        let broadcast = BroadcastSink::new(vec![child.clone()]).unwrap();
        let up = |node| HealthChange {
            node_id: id(node),
            old: None,
            new: Some(health(node, Status::Up)),
        };

        broadcast.apply(&[up(2), up(3)], 0).await.unwrap();
        broadcast.deactivated().await;
        // After reactivation the projector rebuilds, and node 3 has no verdict any more.
        broadcast.apply(&[up(2)], 0).await.unwrap();

        let calls = child.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[1],
            vec![HealthChange {
                node_id: id(3),
                old: Some(health(3, Status::Up)),
                new: None,
            }]
        );
    }

    #[tokio::test]
    async fn a_broadcast_forwards_deactivated_to_its_children() {
        struct Counts(AtomicUsize);
        impl HealthSink for Counts {
            fn orders_by_last_applied(&self) -> bool {
                false
            }

            fn apply<'a>(
                &'a self,
                _changes: &'a [HealthChange],
                _at: i64,
            ) -> BoxFuture<'a, anyhow::Result<()>> {
                Box::pin(async { Ok(()) })
            }

            fn deactivated(&self) -> BoxFuture<'_, ()> {
                Box::pin(async move {
                    self.0.fetch_add(1, Ordering::SeqCst);
                })
            }
        }
        let child = Arc::new(Counts(AtomicUsize::new(0)));
        let broadcast = BroadcastSink::new(vec![child.clone()]).unwrap();
        broadcast.deactivated().await;
        assert_eq!(child.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_broadcast_cannot_hold_a_sink_that_orders_by_last_applied() {
        assert!(BroadcastSink::new(vec![Recorder::new(true, false)]).is_err());
    }

    /// A writer whose bytes the test can read back.
    #[derive(Clone, Default)]
    struct Shared(Arc<StdMutex<Vec<u8>>>);

    impl Write for Shared {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn transitions() -> Vec<HealthChange> {
        vec![
            HealthChange {
                node_id: id(3),
                old: Some(health(3, Status::Up)),
                new: Some(health(3, Status::Down)),
            },
            HealthChange {
                node_id: id(4),
                old: None,
                new: Some(health(4, Status::Up)),
            },
        ]
    }

    fn expected() -> String {
        format!("node {}: up -> down\nnode {}: none -> up\n", id(3), id(4))
    }

    #[tokio::test]
    async fn the_console_sink_writes_one_line_per_transition() {
        let out = Shared::default();
        let sink = ConsoleSink::new(Box::new(out.clone()));
        sink.apply(&transitions(), 0).await.unwrap();
        assert_eq!(
            String::from_utf8(out.0.lock().unwrap().clone()).unwrap(),
            expected()
        );
    }

    #[tokio::test]
    async fn the_console_sink_skips_a_change_that_leaves_the_status_as_it_was() {
        let out = Shared::default();
        let sink = ConsoleSink::new(Box::new(out.clone()));
        let mut moved = health(3, Status::Up);
        moved.term = Some(3);
        moved.role = Some(Role::Leader);
        let changes = vec![
            HealthChange {
                node_id: id(3),
                old: Some(health(3, Status::Up)),
                new: Some(moved),
            },
            HealthChange {
                node_id: id(4),
                old: Some(health(4, Status::Up)),
                new: None,
            },
        ];
        sink.apply(&changes, 0).await.unwrap();
        assert_eq!(
            String::from_utf8(out.0.lock().unwrap().clone()).unwrap(),
            format!("node {}: up -> none\n", id(4))
        );
    }

    #[tokio::test]
    async fn the_console_sink_appends_to_a_file() {
        let path = std::env::temp_dir().join(format!("health-sink-{}.log", Uuid::now_v7()));
        let sink = ConsoleSink::file(&path).unwrap();
        sink.apply(&transitions(), 0).await.unwrap();
        sink.apply(&transitions(), 0).await.unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(text, format!("{}{}", expected(), expected()));
    }
}
