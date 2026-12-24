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
    /// The leader's read position, or why it could not be had.
    position: Result<Option<u64>, String>,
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

    /// The check that a subscription in `mode` repeats. It uses a leader check that another
    /// subscription in the group made, when that check started less than `max_age` ago. Returns
    /// when the check that it used started.
    pub async fn recheck_read(
        &self,
        mode: ReadMode,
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
        let check = self.shared_check(max_age, timeout).await;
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

    /// A leader check for the idle checks. One runs at a time in a group. A caller takes the
    /// previous result when that succeeded and started less than `max_age` ago, or when it was
    /// still running as the caller arrived.
    async fn shared_check(&self, max_age: Duration, timeout: Duration) -> LeaderCheck {
        let arrived = Instant::now();
        let Ok(mut last) = tokio::time::timeout(timeout, self.leader_check.lock()).await else {
            return LeaderCheck {
                started: arrived,
                finished: Instant::now(),
                position: Err(format!(
                    "the leader check did not finish within {timeout:?}"
                )),
            };
        };
        if let Some(check) = last.as_ref() {
            let recent = check.position.is_ok() && check.started.elapsed() < max_age;
            if recent || check.finished >= arrived {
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
            Err(why) if mode == ReadMode::LinearCatchup => {
                return Err(ReadRefusal::Unavailable(why))
            }
            // A redirecting mode sends the client on when another member now leads.
            Err(why) => return Err(self.redirect_or(why)),
        };
        let metrics = self.metrics();
        if metrics.last_applied.map(|log_id| log_id.index) >= position {
            return Ok(());
        }
        // The leader has nowhere to redirect to, so it waits in every mode.
        if mode == ReadMode::NearLinearRedirect && !metrics.state.is_leader() {
            return Err(self.redirect_or(format!(
                "this member has not applied the leader's read position {position:?}"
            )));
        }
        let wait = deadline.saturating_duration_since(Instant::now());
        self.raft
            .wait(Some(wait))
            .applied_index_at_least(position, "es-read-mode")
            .await
            .map(drop)
            .map_err(|e| {
                ReadRefusal::Unavailable(format!(
                    "this member did not apply the leader's read position {position:?} in time: {e}"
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
