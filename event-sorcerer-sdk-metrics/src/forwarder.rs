//! Delivering a bundle to the group's leader.
//!
//! Only the leader can write through raft, but every node reports its own metrics, so a
//! follower's sample has to reach the leader. How it gets there is the embedder's
//! choice: this crate defines [`MetricsForwarder`] and a [`LocalForwarder`] that only works on
//! the leader, and an embedder with a network transport supplies one that sends the bundle to the
//! leader (`api` posts it to the leader's `/events/v1/{group}`).
//!
//! Delivery is best-effort. A caller logs a failed delivery and drops the bundle; it never
//! retries and never treats the failure as fatal. A lost sample is replaced by the next one.

use std::sync::Arc;
use std::time::Duration;

use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::types::AppResponse;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::types::NodeId;
use event_sorcerer_sdk::types::Outcome;
use event_sorcerer_sdk::EventSorcererNode;
use futures::future::BoxFuture;
use openraft::error::ClientWriteError;
use openraft::error::RaftError;

/// Delivers a bundle for one group to that group's leader. One forwarder serves one node, so the
/// group is the node's own.
pub trait MetricsForwarder: Send + Sync {
    /// Delivers `bundle`, or says why it could not. Should give up within a bounded time.
    fn forward(&self, bundle: Bundle<'static>) -> BoxFuture<'_, anyhow::Result<()>>;
}

/// How long [`LocalForwarder`] waits for a write to commit. A leader that has lost its quorum can
/// hold a write until it learns of a newer term; this bounds that wait.
pub const LOCAL_TIMEOUT: Duration = Duration::from_secs(5);

/// Submits through the node's own [`EventSorcererNode::submit_bundle`]. Works on the leader; on a
/// follower every delivery fails with openraft's `ForwardToLeader`. A write that has not
/// committed within [`LOCAL_TIMEOUT`] fails; every event carries its own `es-id`, so one that
/// commits later anyway is harmless.
pub struct LocalForwarder {
    node: Arc<EventSorcererNode>,
}

impl LocalForwarder {
    pub fn new(node: Arc<EventSorcererNode>) -> Self {
        Self { node }
    }
}

impl MetricsForwarder for LocalForwarder {
    fn forward(&self, bundle: Bundle<'static>) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            let response = tokio::time::timeout(LOCAL_TIMEOUT, self.node.submit_bundle(bundle))
                .await
                .map_err(|_| {
                    anyhow::anyhow!("the local write did not commit within {LOCAL_TIMEOUT:?}")
                })??;
            check_outcomes(&response)
        })
    }
}

/// An error unless every part of a committed bundle was applied or was a duplicate.
pub fn check_outcomes(response: &AppResponse) -> anyhow::Result<()> {
    let rejected: Vec<String> = response
        .parts
        .iter()
        .filter_map(|part| match &part.outcome {
            Outcome::Rejected(reason) => Some(format!("part {}: {reason}", part.part)),
            Outcome::Applied | Outcome::Duplicate => None,
        })
        .collect();
    anyhow::ensure!(
        rejected.is_empty(),
        "entry {} rejected {}",
        response.index,
        rejected.join("; ")
    );
    Ok(())
}

/// The group has no leader to deliver to right now: this node knows of none, or the node it took
/// for the leader answered that it no longer leads. A forwarder that reaches the leader over a
/// network returns this for the second case too, so that it is logged as routine.
#[derive(Debug)]
pub struct NoLeader;

impl std::fmt::Display for NoLeader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the group has no reachable leader")
    }
}

impl std::error::Error for NoLeader {}

/// A failed delivery that the forwarder has already reported once, because the same failure
/// would recur on every delivery and a warning for each one would bury other faults. `api`'s
/// forwarder returns it when the leader's event-kind allow-list refuses the bundle.
#[derive(Debug)]
pub struct AlreadyReported(pub String);

impl std::fmt::Display for AlreadyReported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (reported once already)", self.0)
    }
}

impl std::error::Error for AlreadyReported {}

/// Whether a failed delivery is expected in a healthy group, or has already been reported: there
/// is no leader yet ([`NoLeader`]), the leader changed under the write (`ForwardToLeader`), or
/// the forwarder reported the failure itself ([`AlreadyReported`]). Callers log these quietly.
pub fn is_routine(e: &anyhow::Error) -> bool {
    e.downcast_ref::<NoLeader>().is_some()
        || e.downcast_ref::<AlreadyReported>().is_some()
        || matches!(
            e.downcast_ref::<RaftError<NodeId, ClientWriteError<NodeId, Node>>>(),
            Some(RaftError::APIError(ClientWriteError::ForwardToLeader(_)))
        )
}

/// Delivers `bundle` through `forwarder`, logging and dropping it on failure. `what` names the
/// bundle in the log line.
pub(crate) async fn deliver(
    forwarder: &dyn MetricsForwarder,
    bundle: Bundle<'static>,
    what: &str,
) -> bool {
    match forwarder.forward(bundle).await {
        Ok(()) => true,
        Err(e) if is_routine(&e) => {
            tracing::debug!(error = %e, "{what} not delivered; dropped");
            false
        }
        Err(e) => {
            tracing::warn!(error = format!("{e:#}"), "{what} not delivered; dropped");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use event_sorcerer_sdk::types::PartOutcome;
    use openraft::error::ForwardToLeader;

    use super::*;

    fn response(outcomes: Vec<Outcome>) -> AppResponse {
        AppResponse {
            index: 4,
            ingested_at: Some(1),
            parts: outcomes
                .into_iter()
                .enumerate()
                .map(|(part, outcome)| PartOutcome {
                    part: part as u32,
                    outcome,
                    stored: true,
                })
                .collect(),
        }
    }

    #[test]
    fn a_rejected_part_fails_the_delivery() {
        assert!(check_outcomes(&response(vec![Outcome::Applied, Outcome::Duplicate])).is_ok());
        let err = check_outcomes(&response(vec![
            Outcome::Applied,
            Outcome::Rejected("nope".to_string()),
        ]))
        .unwrap_err();
        assert!(err.to_string().contains("part 1: nope"), "{err}");
    }

    #[test]
    fn no_leader_and_forward_to_leader_are_routine() {
        assert!(is_routine(&anyhow::Error::new(NoLeader)));
        let forward: RaftError<NodeId, ClientWriteError<NodeId, Node>> =
            RaftError::APIError(ClientWriteError::ForwardToLeader(ForwardToLeader {
                leader_id: None,
                leader_node: None,
            }));
        assert!(is_routine(&anyhow::Error::new(forward)));
        assert!(is_routine(&anyhow::Error::new(AlreadyReported(
            "refused".to_string()
        ))));
        assert!(!is_routine(&anyhow::anyhow!("disk full")));
    }
}
