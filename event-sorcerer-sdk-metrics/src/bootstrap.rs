//! Waiting for the group's bootstrap fact before writing anything.
//!
//! Only a group's first application entry may declare the topic registry, and `apply()` records
//! [`BOOTSTRAPPED_KEY`] on whichever application entry comes first
//! (`docs/adr/0013-the-topic-registry-is-reserved-and-declared-only-at-bootstrap.md`). If a
//! metrics sample or a health record committed first, the operator's bootstrap bundle could no
//! longer declare the registry. So the emitter and the health projector write nothing until
//! their node has applied the fact. The fact is replicated through the log, so a node that has
//! applied it knows that the leader has too.

use event_sorcerer_sdk::group_config::BOOTSTRAPPED_KEY;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::EventSorcererNode;
use openraft::RaftMetrics;
use std::future::Future;
use tokio::sync::watch;

/// Waits until `node` has applied its group's bootstrap fact. Returns `false` if raft stopped
/// first. `what` names the waiting task in the log.
pub(crate) async fn wait_until_bootstrapped(
    node: &EventSorcererNode,
    watch: &mut watch::Receiver<RaftMetrics<NodeId, Node>>,
    what: &'static str,
) -> bool {
    wait_until(node.group_id, watch, what, || async {
        Ok(node.group_config().await?.contains_key(BOOTSTRAPPED_KEY))
    })
    .await
}

/// [`wait_until_bootstrapped`] with the check passed in. `bootstrapped` is called once at the
/// start and again each time `last_applied` changes on `watch`, since the fact can appear only
/// when an entry is applied. A failed check counts as not yet bootstrapped.
pub(crate) async fn wait_until<F, Fut>(
    group: GroupId,
    watch: &mut watch::Receiver<RaftMetrics<NodeId, Node>>,
    what: &'static str,
    mut bootstrapped: F,
) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<bool>>,
{
    let mut check = async || match bootstrapped().await {
        Ok(seen) => seen,
        Err(e) => {
            tracing::warn!(group = %group, error = format!("{e:#}"), "{what} could not read the group configuration; it will check again");
            false
        }
    };
    let mut applied = watch.borrow_and_update().last_applied;
    if check().await {
        return true;
    }
    tracing::info!(group = %group, "{what} waiting until the group is bootstrapped");
    loop {
        if watch.changed().await.is_err() {
            tracing::info!(group = %group, "{what} stopping: raft stopped");
            return false;
        }
        let (now_applied, stopped) = {
            let metrics = watch.borrow_and_update();
            (metrics.last_applied, metrics.running_state.is_err())
        };
        if stopped {
            tracing::info!(group = %group, "{what} stopping: raft stopped");
            return false;
        }
        if now_applied == applied {
            continue;
        }
        applied = now_applied;
        if check().await {
            tracing::info!(group = %group, "{what} starting: the group is bootstrapped");
            return true;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::sample::tests::leader_metrics;
    use crate::sample::tests::log_id;

    struct Fake {
        bootstrapped: AtomicBool,
        checks: AtomicUsize,
    }

    impl Fake {
        fn new(bootstrapped: bool) -> Arc<Self> {
            Arc::new(Self {
                bootstrapped: AtomicBool::new(bootstrapped),
                checks: AtomicUsize::new(0),
            })
        }

        fn checks(&self) -> usize {
            self.checks.load(Ordering::SeqCst)
        }
    }

    fn spawn_wait(
        fake: Arc<Fake>,
        mut rx: watch::Receiver<RaftMetrics<NodeId, Node>>,
    ) -> tokio::task::JoinHandle<bool> {
        tokio::spawn(async move {
            wait_until(GroupId::from_u128(1), &mut rx, "test", || {
                let fake = fake.clone();
                async move {
                    fake.checks.fetch_add(1, Ordering::SeqCst);
                    Ok(fake.bootstrapped.load(Ordering::SeqCst))
                }
            })
            .await
        })
    }

    async fn settle() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    #[tokio::test]
    async fn an_already_bootstrapped_group_does_not_wait() {
        let (_tx, rx) = watch::channel(leader_metrics(&[1]));
        let fake = Fake::new(true);
        assert!(spawn_wait(fake.clone(), rx).await.unwrap());
        assert_eq!(fake.checks(), 1);
    }

    #[tokio::test]
    async fn it_waits_and_rechecks_only_when_an_entry_is_applied() {
        let metrics = leader_metrics(&[1]);
        let (tx, rx) = watch::channel(metrics.clone());
        let fake = Fake::new(false);
        let waiting = spawn_wait(fake.clone(), rx);
        settle().await;
        assert_eq!(fake.checks(), 1);

        // A change that applies nothing, such as a heartbeat ack, causes no check.
        let mut heartbeat = metrics.clone();
        heartbeat.millis_since_quorum_ack = Some(5);
        tx.send(heartbeat).unwrap();
        settle().await;
        assert_eq!(fake.checks(), 1);
        assert!(!waiting.is_finished());

        // An applied entry that is not yet the bootstrap fact: checked, still waiting.
        let mut applied = metrics.clone();
        applied.last_applied = Some(log_id(11));
        tx.send(applied.clone()).unwrap();
        settle().await;
        assert_eq!(fake.checks(), 2);
        assert!(!waiting.is_finished());

        fake.bootstrapped.store(true, Ordering::SeqCst);
        applied.last_applied = Some(log_id(12));
        tx.send(applied).unwrap();
        assert!(waiting.await.unwrap());
        assert_eq!(fake.checks(), 3);
    }

    #[tokio::test]
    async fn it_gives_up_when_raft_stops() {
        let (tx, rx) = watch::channel(leader_metrics(&[1]));
        let fake = Fake::new(false);
        let waiting = spawn_wait(fake, rx);
        settle().await;
        drop(tx);
        assert!(!waiting.await.unwrap());
    }
}
