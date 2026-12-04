//! `api`'s side of `event-sorcerer-sdk-metrics`: the reference [`MetricsForwarder`] over HTTP, and
//! starting the emitter and the health projector for one hosted group.

use std::sync::Arc;
use std::time::Duration;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::EventSorcererNode;
use event_sorcerer_sdk_metrics::spawn_emitter;
use event_sorcerer_sdk_metrics::spawn_health_projector;
use event_sorcerer_sdk_metrics::while_leader;
use event_sorcerer_sdk_metrics::EmitterConfig;
use event_sorcerer_sdk_metrics::EmitterHandle;
use event_sorcerer_sdk_metrics::HealthConfig;
use event_sorcerer_sdk_metrics::HealthProjectorHandle;
use event_sorcerer_sdk_metrics::LocalForwarder;
use event_sorcerer_sdk_metrics::MetricsForwarder;
use event_sorcerer_sdk_metrics::NoLeader;
use futures::future::BoxFuture;

/// How long one delivery to the leader may take before it is dropped.
const FORWARD_TIMEOUT: Duration = Duration::from_secs(5);

/// Submits locally when this node leads its group, and otherwise posts the bundle to the
/// leader's `POST /events/v1/{group}`.
///
/// The leader's address comes from its RAFT `base_url` in the membership, the same address that
/// a follower's 503 on `/events/v1/{group}` names. Like the admin routes' redirect, this assumes
/// that the leader serves `api`'s routes at that scheme, host and port, with no path prefix.
///
/// The leader's publish route applies `--allowed-event-kinds`, so a narrowed list must include
/// `metrics.sampled` for followers' samples to land.
pub struct HttpForwarder {
    node: Arc<EventSorcererNode>,
    local: LocalForwarder,
    client: reqwest::Client,
}

impl HttpForwarder {
    pub fn new(node: Arc<EventSorcererNode>) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(FORWARD_TIMEOUT)
            .build()?;
        Ok(Self {
            local: LocalForwarder::new(node.clone()),
            node,
            client,
        })
    }

    async fn post_to_leader(&self, bundle: Bundle<'static>) -> anyhow::Result<()> {
        let metrics = self.node.metrics();
        let leader = metrics
            .current_leader
            .and_then(|leader| {
                metrics
                    .membership_config
                    .membership()
                    .get_node(&leader)
                    .cloned()
            })
            .ok_or(NoLeader)?;
        let url = leader
            .base_url()
            .join(&format!("/events/v1/{}", self.node.group_id))?;

        let message = bundle::encode(&bundle);
        let (headers, body) = split_message(&message)?;
        let mut request = self.client.post(url.clone());
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let response = request.body(body.to_vec()).send().await?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        // A 503 means the node no longer leads (`submission_error`); a new leader is on its way.
        if status == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            return Err(NoLeader.into());
        }
        let text: String = response
            .text()
            .await
            .unwrap_or_else(|e| format!("<body unreadable: {e}>"))
            .trim()
            .chars()
            .take(500)
            .collect();
        anyhow::bail!("{url} answered {status}: {text}")
    }
}

impl MetricsForwarder for HttpForwarder {
    fn forward(&self, bundle: Bundle<'static>) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            if self.node.metrics().state.is_leader() {
                self.local.forward(bundle).await
            } else {
                self.post_to_leader(bundle).await
            }
        })
    }
}

/// Header names and values, in order.
type HeaderLines<'a> = Vec<(&'a str, &'a str)>;

/// An encoded message's outer header block, as name-value pairs, and its body: what an HTTP
/// request carries out-of-band and in-band. `message_from_request` on the receiving side puts
/// them back together.
fn split_message(message: &[u8]) -> anyhow::Result<(HeaderLines<'_>, &[u8])> {
    let end = message
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| anyhow::anyhow!("an encoded bundle has no header block"))?;
    let block = std::str::from_utf8(&message[..end])?;
    let headers = block
        .split("\r\n")
        .map(|line| {
            line.split_once(':')
                .map(|(name, value)| (name.trim(), value.trim()))
                .ok_or_else(|| anyhow::anyhow!("malformed header line {line:?}"))
        })
        .collect::<anyhow::Result<_>>()?;
    Ok((headers, &message[end + 4..]))
}

/// The metrics pieces running for one group. Dropping it stops them.
pub struct GroupMetrics {
    _emitter: EmitterHandle,
    _health: HealthProjectorHandle,
}

/// Starts, for `node`'s group, the emitter (sampling every `interval`) and the health projector,
/// which is active only while this node leads.
///
/// The emitter writes through an [`HttpForwarder`], so that a follower's samples reach the
/// leader. The projector writes through a [`LocalForwarder`]: it is active only on the leader,
/// and if the node loses leadership mid-write, the write must fail (as routine
/// `ForwardToLeader`) rather than reach the new leader, whose projector would never correct a
/// stale record that arrived after it rebuilt.
pub fn start(node: Arc<EventSorcererNode>, interval: Duration) -> anyhow::Result<GroupMetrics> {
    let forwarder: Arc<dyn MetricsForwarder> = Arc::new(HttpForwarder::new(node.clone())?);
    Ok(GroupMetrics {
        _emitter: spawn_emitter(node.clone(), forwarder, EmitterConfig::every(interval)),
        _health: spawn_health_projector(
            node.clone(),
            Arc::new(LocalForwarder::new(node)),
            HealthConfig::for_interval(interval),
            while_leader(),
        ),
    })
}

#[cfg(test)]
mod tests {
    use event_sorcerer_sdk::bundle::Headers;
    use event_sorcerer_sdk::bundle::Part;

    use super::*;

    #[test]
    fn a_split_message_composes_back_into_the_same_bundle() {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, "metrics.sampled");
        headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
        headers.push(bundle::ES_TOPIC, "metrics");
        let original = Bundle::single(Part::new(headers, b"{\"a\":1}".to_vec()));
        let message = bundle::encode(&original);

        let (split, body) = split_message(&message).expect("splits");
        let mut outer = Headers::new();
        for (name, value) in split {
            outer.push(name.to_string(), value.to_string());
        }
        let recomposed = bundle::compose_message(&outer, body);
        let decoded = bundle::decode(&recomposed).expect("decodes");
        assert_eq!(decoded.parts, original.parts);
    }
}
