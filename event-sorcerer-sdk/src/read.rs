//! Reads that promise more than a local read: the leader check, the wait to catch up, and the
//! choice between serving, redirecting and failing that each [`ReadMode`] makes
//! (`docs/adr/0031-es-read-mode-covers-subscriptions-and-keeps-confirming.md`).
//!
//! The read methods of [`EventSorcererNode`] stay local reads. A caller that wants more calls
//! [`EventSorcererNode::prepare_read`] first, before it reads any state, and reads only if that
//! returns `Ok`. A subscription that stays open calls [`EventSorcererNode::recheck_read`] when
//! its topic has been silent.

use std::time::Duration;

use tokio::time::Instant;

use crate::bundle::read::ReadMode;
use crate::network;
use crate::types::Node;
use crate::EventSorcererNode;

/// Why a member will not serve a read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadRefusal {
    /// Send the request to the leader, which is at this address.
    Redirect(Node),
    /// No leader is known, no quorum answered, or the member did not catch up in time. The
    /// member never falls back to a local answer.
    Unavailable(String),
}

/// The result of one leader check, which the idle checks of a group share.
#[derive(Clone, Debug)]
pub(crate) struct LeaderCheck {
    started: Instant,
    finished: Instant,
    /// When the check had to be done by. A failure says nothing about a later deadline.
    deadline: Instant,
    /// The leader's read position, or why it could not be had.
    position: Result<Option<u64>, String>,
}

impl LeaderCheck {
    /// Whether a caller that arrived at `arrived`, has to be done by `deadline` and has been
    /// silent since `silent_since` can take this result.
    ///
    /// A success can be taken if the check was still running as the caller arrived, or if it
    /// started after the silence began and less than `max_age` ago. A check from before the
    /// silence says nothing about it, and taking one would let a cut-off member go unnoticed for
    /// longer. A failure can be taken only if the check was still running as the caller arrived
    /// and had at least as long as the caller has, so that a short `es-read-catchup-timeout`
    /// does not end the subscription of a caller with a longer one.
    fn answers(
        &self,
        arrived: Instant,
        deadline: Instant,
        silent_since: Instant,
        max_age: Duration,
    ) -> bool {
        let ran_alongside = self.finished >= arrived;
        match self.position {
            Ok(_) => {
                ran_alongside || (self.started > silent_since && self.started.elapsed() < max_age)
            }
            Err(_) => ran_alongside && deadline <= self.deadline,
        }
    }
}

impl EventSorcererNode {
    /// Returns once this member may answer a read in `mode` from its own applied state. The
    /// leader check and the wait to catch up take at most `timeout` together.
    pub async fn prepare_read(&self, mode: ReadMode, timeout: Duration) -> Result<(), ReadRefusal> {
        if mode == ReadMode::Local {
            return Ok(());
        }
        let deadline = Instant::now() + timeout;
        if mode == ReadMode::LinearRedirect && !self.metrics().state.is_leader() {
            return Err(self.redirect_or("this member is not the leader".to_string()));
        }
        let position = self.ask_read_position(timeout).await;
        self.apply_read_mode(mode, position, deadline).await
    }

    /// The check that a subscription in `mode` repeats, when it has been silent since
    /// `silent_since`. It uses a leader check that another subscription in the group made, when
    /// that check started after `silent_since` and less than `max_age` ago. Returns when the
    /// check that it used started.
    pub async fn recheck_read(
        &self,
        mode: ReadMode,
        silent_since: std::time::Instant,
        max_age: Duration,
        timeout: Duration,
    ) -> Result<Instant, ReadRefusal> {
        if mode == ReadMode::Local {
            return Ok(Instant::now());
        }
        let deadline = Instant::now() + timeout;
        if mode == ReadMode::LinearRedirect && !self.metrics().state.is_leader() {
            return Err(self.redirect_or("this member is no longer the leader".to_string()));
        }
        let check = self
            .shared_check(Instant::from_std(silent_since), max_age, timeout)
            .await;
        self.apply_read_mode(mode, check.position, deadline).await?;
        Ok(check.started)
    }

    /// The read position of this member, which has to be the leader: the log index that a read
    /// has to include, after a quorum has confirmed that this member still leads. The peer route
    /// `read-index` answers with it.
    pub(crate) async fn confirm_read_position(&self) -> Result<Option<u64>, String> {
        let (read_log_id, _) = self
            .raft
            .get_read_log_id()
            .await
            .map_err(|e| format!("the leader check failed: {e}"))?;
        Ok(read_log_id.map(|log_id| log_id.index))
    }

    /// The leader's read position, asked by any member.
    async fn ask_read_position(&self, timeout: Duration) -> Result<Option<u64>, String> {
        let asked = async {
            let metrics = self.metrics();
            if metrics.state.is_leader() {
                return self.confirm_read_position().await;
            }
            let leader = metrics
                .current_leader
                .filter(|leader| *leader != self.id)
                .ok_or("no leader is known")?;
            let node = metrics
                .membership_config
                .membership()
                .get_node(&leader)
                .ok_or_else(|| format!("the address of leader {leader} is not known"))?;
            network::fetch_read_position(&self.peer_client, leader, node)
                .await
                .map_err(|e| format!("could not ask leader {leader} for its read position: {e:#}"))
        };
        tokio::time::timeout(timeout, asked)
            .await
            .unwrap_or_else(|_| {
                Err(format!(
                    "the leader check did not finish within {timeout:?}"
                ))
            })
    }

    /// A leader check for the idle checks. One runs at a time in a group, and a caller takes
    /// the previous result when [`LeaderCheck::answers`] says so.
    async fn shared_check(
        &self,
        silent_since: Instant,
        max_age: Duration,
        timeout: Duration,
    ) -> LeaderCheck {
        let arrived = Instant::now();
        let deadline = arrived + timeout;
        let Ok(mut last) = tokio::time::timeout(timeout, self.leader_check.lock()).await else {
            return LeaderCheck {
                started: arrived,
                finished: Instant::now(),
                deadline,
                position: Err(format!(
                    "the leader check did not finish within {timeout:?}"
                )),
            };
        };
        if let Some(check) = last.as_ref() {
            if check.answers(arrived, deadline, silent_since, max_age) {
                return check.clone();
            }
        }
        let started = Instant::now();
        let position = self
            .ask_read_position(timeout.saturating_sub(arrived.elapsed()))
            .await;
        let check = LeaderCheck {
            started,
            finished: Instant::now(),
            deadline,
            position,
        };
        *last = Some(check.clone());
        check
    }

    /// What `mode` does with the leader's `position`.
    async fn apply_read_mode(
        &self,
        mode: ReadMode,
        position: Result<Option<u64>, String>,
        deadline: Instant,
    ) -> Result<(), ReadRefusal> {
        let position = match position {
            Ok(position) => position,
            Err(why) => {
                // Logged here because a redirect does not carry the reason.
                tracing::warn!(
                    group = %self.group_id,
                    mode = mode.as_str(),
                    why,
                    "the leader check of a read failed"
                );
                return Err(match mode {
                    ReadMode::LinearCatchup => ReadRefusal::Unavailable(why),
                    // A redirecting mode sends the client on when another member now leads.
                    _ => self.redirect_or(why),
                });
            }
        };
        // A leader with nothing committed gives no position, so there is nothing to wait for.
        let Some(position) = position else {
            return Ok(());
        };
        let metrics = self.metrics();
        if metrics
            .last_applied
            .is_some_and(|applied| applied.index >= position)
        {
            return Ok(());
        }
        // The leader has nowhere to redirect to, so it waits in every mode.
        if mode == ReadMode::NearLinearRedirect && !metrics.state.is_leader() {
            return Err(self.redirect_or(format!(
                "this member has not applied log index {position}, the leader's read position"
            )));
        }
        let wait = deadline.saturating_duration_since(Instant::now());
        self.raft
            .wait(Some(wait))
            .applied_index_at_least(Some(position), "es-read-mode")
            .await
            .map(drop)
            .map_err(|e| {
                ReadRefusal::Unavailable(format!(
                    "this member did not apply log index {position}, the leader's read position, \
                     in time: {e}"
                ))
            })
    }

    /// A redirect to the leader when another member is known to lead, and otherwise
    /// `Unavailable`, for `why`.
    fn redirect_or(&self, why: String) -> ReadRefusal {
        let metrics = self.metrics();
        let leader = metrics
            .current_leader
            .filter(|leader| *leader != self.id)
            .and_then(|leader| metrics.membership_config.membership().get_node(&leader));
        match leader {
            Some(node) => ReadRefusal::Redirect(node.clone()),
            None => ReadRefusal::Unavailable(why),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX_AGE: Duration = Duration::from_secs(30);

    fn after(start: Instant, seconds: u64) -> Instant {
        start + Duration::from_secs(seconds)
    }

    /// A check that started at `start`, had five seconds and took one.
    fn check(start: Instant, position: Result<Option<u64>, String>) -> LeaderCheck {
        LeaderCheck {
            started: start,
            finished: after(start, 1),
            deadline: after(start, 5),
            position,
        }
    }

    /// Idle subscriptions share a successful check that started during their silence, but not
    /// one from before it, nor one that is `max_age` old.
    #[test]
    fn a_check_is_shared_only_if_it_started_during_the_silence() {
        let before = Instant::now() - Duration::from_secs(11);
        let started = after(before, 1);
        let arrived = after(started, 10);
        let passed = check(started, Ok(None));
        let deadline = after(arrived, 120);
        assert!(passed.answers(arrived, deadline, before, MAX_AGE));
        assert!(!passed.answers(arrived, deadline, started, MAX_AGE));
        assert!(!passed.answers(arrived, deadline, after(started, 5), MAX_AGE));
        assert!(!passed.answers(arrived, deadline, before, Duration::from_secs(5)));
    }

    /// A failed check is shared only with callers that arrived while it was running.
    #[test]
    fn a_failed_check_is_shared_only_while_it_runs() {
        let started = Instant::now();
        let before = started - Duration::from_secs(1);
        let failed = check(started, Err("no quorum".to_string()));
        let deadline = after(started, 5);
        assert!(failed.answers(started, deadline, before, MAX_AGE));
        assert!(!failed.answers(after(started, 2), deadline, before, MAX_AGE));
    }

    /// A caller with longer to wait than a failed check had does not take its failure. It does
    /// take a success.
    #[test]
    fn a_failed_check_is_not_shared_with_a_later_deadline() {
        let started = Instant::now();
        let before = started - Duration::from_secs(1);
        let failed = check(started, Err("timed out".to_string()));
        assert!(failed.answers(started, after(started, 1), before, MAX_AGE));
        assert!(!failed.answers(started, after(started, 120), before, MAX_AGE));
        let passed = check(started, Ok(None));
        assert!(passed.answers(started, after(started, 120), before, MAX_AGE));
    }
}
