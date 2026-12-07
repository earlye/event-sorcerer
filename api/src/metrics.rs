//! `api`'s side of `event-sorcerer-sdk-metrics`: the reference [`MetricsForwarder`] over HTTP, and
//! starting the emitter and the health projector for one hosted group.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::EventSorcererNode;
use event_sorcerer_sdk_metrics::always;
use event_sorcerer_sdk_metrics::spawn_emitter;
use event_sorcerer_sdk_metrics::spawn_health_projector;
use event_sorcerer_sdk_metrics::AlreadyReported;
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
/// `metrics.sampled` for followers' samples to land, and the health projector's kinds
/// (`projection-entry.upserted`, `projection-entry.deleted` and `topic.created`) for followers'
/// health rows to land. A refused follower write is dropped, and the leader's own projector,
/// which submits locally and so skips that check, still writes the rows. The first refusal is
/// logged as a warning; later ones fail as [`AlreadyReported`], which callers log quietly.
pub struct HttpForwarder {
    node: Arc<EventSorcererNode>,
    local: LocalForwarder,
    client: reqwest::Client,
    /// Whether a refusal by the leader's allow-list has been logged.
    refusal_reported: AtomicBool,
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
            refusal_reported: AtomicBool::new(false),
        })
    }

    async fn post_to_leader(&self, bundle: Bundle<'static>) -> anyhow::Result<()> {
        let metrics = self.node.metrics();
        let leader_id = metrics.current_leader.ok_or(NoLeader)?;
        let leader = metrics
            .membership_config
            .membership()
            .get_node(&leader_id)
            .cloned()
            .ok_or_else(|| {
                anyhow::anyhow!("leader {leader_id} is not in this node's membership")
            })?;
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
            let content_type = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_string();
            let body = response.bytes().await?;
            let rejected = rejections(&content_type, &body)?;
            anyhow::ensure!(
                rejected.is_empty(),
                "{url} rejected {}",
                rejected.join("; ")
            );
            return Ok(());
        }
        let text: String = response
            .text()
            .await
            .unwrap_or_else(|e| format!("<body unreadable: {e}>"))
            .trim()
            .chars()
            .take(500)
            .collect();
        // `submission_error` answers 503 "not the leader" when that node no longer leads, so this
        // node's view of the leader is out of date, which is routine during a leader change. Any
        // other 503 (a group refused on that instance, a proxy) is a fault.
        if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
            && text.starts_with(crate::routes::NOT_THE_LEADER)
        {
            return Err(NoLeader.into());
        }
        let message = format!("{url} answered {status}: {text}");
        // The leader's allow-list refuses the same kinds on every delivery, so only the first
        // refusal is a warning.
        if status == reqwest::StatusCode::BAD_REQUEST
            && text.contains(crate::routes::KIND_NOT_ALLOWED)
            && self.refusal_reported.swap(true, Ordering::Relaxed)
        {
            return Err(AlreadyReported(message).into());
        }
        anyhow::bail!(message)
    }
}

/// The `es-reason` of every rejected part in a publish route's `multipart/mixed` response.
fn rejections(content_type: &str, body: &[u8]) -> anyhow::Result<Vec<String>> {
    let boundary = content_type
        .strip_prefix(bundle::MIXED_MEDIA_TYPE)
        .and_then(|rest| rest.strip_prefix("; boundary="))
        .ok_or_else(|| anyhow::anyhow!("the response is not multipart/mixed: {content_type:?}"))?;
    let mut outer = Headers::new();
    outer.push(
        bundle::CONTENT_TYPE,
        format!("{}; boundary={boundary}", bundle::ENVELOPE_MEDIA_TYPE),
    );
    let message = bundle::compose_message(&outer, body);
    let response = bundle::decode(&message)?;
    Ok(response
        .parts
        .iter()
        .enumerate()
        .filter(|(_, part)| part.headers.get(bundle::ES_OUTCOME) == Some("rejected"))
        .map(|(index, part)| {
            let reason = part
                .headers
                .get(bundle::ES_REASON)
                .map(|reason| bundle::percent_decode(reason).unwrap_or_else(|_| reason.into()))
                .unwrap_or_default();
            format!("part {index}: {reason}")
        })
        .collect())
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

/// Starts, for `node`'s group, the emitter (sampling every `interval`, and stamping `sample_ttl`
/// on each sample as its `es-ttl` unless it is `None`) and the health projector.
///
/// Every member runs the projector, and both pieces write through the same [`HttpForwarder`], so
/// that a follower's samples and health rows reach the leader. [`event_sorcerer_sdk_metrics::health`]
/// explains why projectors on several members do not fight over the rows.
pub fn start(
    node: Arc<EventSorcererNode>,
    interval: Duration,
    sample_ttl: Option<Duration>,
) -> anyhow::Result<GroupMetrics> {
    let forwarder: Arc<dyn MetricsForwarder> = Arc::new(HttpForwarder::new(node.clone())?);
    let emitter = EmitterConfig {
        sample_ttl,
        ..EmitterConfig::every(interval)
    };
    Ok(GroupMetrics {
        _emitter: spawn_emitter(node.clone(), forwarder.clone(), emitter),
        _health: spawn_health_projector(
            node,
            forwarder,
            HealthConfig::for_interval(interval),
            always(),
        ),
    })
}

#[cfg(test)]
mod tests {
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

    #[test]
    fn a_rejected_part_in_a_publish_response_is_reported_with_its_reason() {
        let part = |outcome: &str, reason: Option<&str>| {
            let mut headers = Headers::new();
            headers.push(bundle::ES_ID, uuid::Uuid::now_v7().to_string());
            headers.push(bundle::ES_OUTCOME, outcome.to_string());
            if let Some(reason) = reason {
                headers.push(bundle::ES_REASON, bundle::percent_encode(reason));
            }
            Part::new(headers, Vec::new())
        };
        let (content_type, body) = bundle::encode_mixed(&[
            part("applied", None),
            part("rejected", Some("bad ttl; too large")),
        ]);
        assert_eq!(
            rejections(&content_type, &body).expect("decodes"),
            vec!["part 1: bad ttl; too large".to_string()]
        );

        let (content_type, body) = bundle::encode_mixed(&[part("applied", None)]);
        assert!(rejections(&content_type, &body)
            .expect("decodes")
            .is_empty());
    }
}
