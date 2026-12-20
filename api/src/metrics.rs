//! `api`'s side of `event-sorcerer-sdk-metrics`: the reference [`MetricsForwarder`] over HTTP, and
//! starting the emitter and the health projector for one hosted group.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::EventSorcererNode;
use event_sorcerer_sdk_metrics::always;
use event_sorcerer_sdk_metrics::spawn_emitter;
use event_sorcerer_sdk_metrics::spawn_health_projector;
use event_sorcerer_sdk_metrics::while_leader;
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
/// health rows to land (only followers run with `--health-projector on` post those). A refused
/// follower write is dropped. A projector that runs on the leader submits locally, so it skips
/// that check and still writes the rows. The first refusal of
/// each kind is logged as a warning; a later refusal that names only kinds already refused fails
/// as [`AlreadyReported`], which callers log quietly. See [`RefusedKinds`].
pub struct HttpForwarder {
    node: Arc<EventSorcererNode>,
    local: LocalForwarder,
    client: reqwest::Client,
    refused: RefusedKinds,
}

/// The event kinds that a leader's allow-list has refused, so that each one is warned about
/// once rather than on every delivery.
///
/// The set never shrinks, even when the leader changes: a kind that one leader refused and a
/// later leader also refuses is not warned about again. The emitter and the health projector
/// write different kinds, so a refusal of one writer's kinds does not hide the other's.
#[derive(Default)]
struct RefusedKinds(Mutex<HashSet<String>>);

impl RefusedKinds {
    /// Whether a delivery of a bundle carrying `kinds`, answered with `status` and `text`, was a
    /// refusal by the allow-list that names only kinds already refused. Records every kind that
    /// `text` names as refused.
    fn already_reported<'a>(
        &self,
        status: reqwest::StatusCode,
        text: &str,
        kinds: impl IntoIterator<Item = &'a str>,
    ) -> bool {
        if status != reqwest::StatusCode::BAD_REQUEST {
            return false;
        }
        let mut refused = kinds
            .into_iter()
            .filter(|kind| text.contains(&crate::routes::kind_not_allowed(kind)))
            .peekable();
        if refused.peek().is_none() {
            return false;
        }
        let mut reported = self.0.lock().unwrap_or_else(|e| e.into_inner());
        // `count` visits every refused kind, so each new one is recorded.
        refused
            .filter(|kind| reported.insert(kind.to_string()))
            .count()
            == 0
    }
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
            refused: RefusedKinds::default(),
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
        let full_text = response
            .text()
            .await
            .unwrap_or_else(|e| format!("<body unreadable: {e}>"));
        let text: String = full_text.trim().chars().take(500).collect();
        // `submission_error` answers 503 "not the leader" when that node no longer leads, so this
        // node's view of the leader is out of date, which is routine during a leader change. Any
        // other 503 (a group refused on that instance, a proxy) is a fault.
        if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
            && text.starts_with(crate::routes::NOT_THE_LEADER)
        {
            return Err(NoLeader.into());
        }
        let message = format!("{url} answered {status}: {text}");
        // A leader's allow-list refuses the same kinds on every delivery, so only a refusal that
        // names a kind not refused before is a warning. Matching on the whole body, not the
        // truncated `text`, keeps a long list of refused parts from hiding a kind.
        let kinds = bundle
            .parts
            .iter()
            .filter_map(|part| part.headers.get(bundle::ES_EVENT_KIND));
        if self.refused.already_reported(status, &full_text, kinds) {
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

/// Where this node runs a group's health projector: the value of `--health-projector`.
///
/// Several nodes may run the projector at once without fighting over its rows;
/// [`event_sorcerer_sdk_metrics::health`] ("Why several members can run it") explains why.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum HealthProjector {
    /// Run it on this node whatever its role. While this node follows, its writes are forwarded
    /// to the leader.
    On,
    /// Do not run it on this node.
    Off,
    /// Run it only while this node leads the group.
    #[default]
    WhenLeader,
}

/// The metrics pieces running for one group. Dropping it stops them.
pub struct GroupMetrics {
    _emitter: EmitterHandle,
    _health: Option<HealthProjectorHandle>,
}

/// Starts, for `node`'s group, the emitter (sampling every `interval`, and stamping `sample_ttl`
/// on each sample as its `es-ttl`, which is `null` for `None`) and, as `health` says, the health
/// projector: always for [`HealthProjector::On`], only while `node` leads for
/// [`HealthProjector::WhenLeader`], and not at all for [`HealthProjector::Off`].
///
/// Both pieces write through the same [`HttpForwarder`]. It submits locally while `node` leads,
/// and otherwise posts to the leader, so a follower's samples, and its `metrics.health` rows
/// under `On`, reach the leader. A `WhenLeader` write that races a loss of leadership is posted to
/// the new leader, where the `es-source-index` guard keeps it from replacing a newer row.
/// [`event_sorcerer_sdk_metrics::health`] explains why projectors on several members do not
/// fight over the rows.
pub fn start(
    node: Arc<EventSorcererNode>,
    interval: Duration,
    sample_ttl: Option<Duration>,
    health: HealthProjector,
) -> anyhow::Result<GroupMetrics> {
    let forwarder: Arc<dyn MetricsForwarder> = Arc::new(HttpForwarder::new(node.clone())?);
    let emitter = EmitterConfig {
        sample_ttl,
        ..EmitterConfig::every(interval)
    };
    let active = match health {
        HealthProjector::On => Some(always()),
        HealthProjector::WhenLeader => Some(while_leader()),
        HealthProjector::Off => None,
    };
    Ok(GroupMetrics {
        _emitter: spawn_emitter(node.clone(), forwarder.clone(), emitter),
        _health: active.map(|active| {
            spawn_health_projector(
                node,
                forwarder,
                HealthConfig::for_interval(interval),
                active,
            )
        }),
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
        headers.push(bundle::ES_TOPIC, event_sorcerer_sdk_metrics::METRICS_TOPIC);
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
    fn each_refused_kind_is_reported_once() {
        let bad = reqwest::StatusCode::BAD_REQUEST;
        let refusal = |kinds: &[&str]| {
            kinds
                .iter()
                .enumerate()
                .map(|(i, kind)| format!("part {i}: {}", crate::routes::kind_not_allowed(kind)))
                .collect::<Vec<_>>()
                .join("; ")
        };
        let sampled = "metrics.sampled";
        let upserted = "projection-entry.upserted";
        let deleted = "projection-entry.deleted";
        let refused = RefusedKinds::default();

        // The first refusal of a kind warns; later ones are quiet.
        assert!(!refused.already_reported(bad, &refusal(&[upserted]), [upserted]));
        assert!(refused.already_reported(bad, &refusal(&[upserted]), [upserted]));

        // A refusal of the other writer's kind still warns once.
        assert!(!refused.already_reported(bad, &refusal(&[sampled]), [sampled]));
        assert!(refused.already_reported(bad, &refusal(&[sampled]), [sampled]));

        // A refusal that adds a new kind to known ones warns, and records it.
        let both = refusal(&[upserted, deleted]);
        assert!(!refused.already_reported(bad, &both, [upserted, deleted]));
        assert!(refused.already_reported(bad, &both, [upserted, deleted]));

        // A kind the bundle carries but the response does not name is not recorded.
        let fresh = RefusedKinds::default();
        assert!(!fresh.already_reported(bad, &refusal(&[upserted]), [upserted, deleted]));
        assert!(!fresh.already_reported(bad, &refusal(&[deleted]), [deleted]));

        // Other 400s, and the same text with another status, are never already reported.
        for _ in 0..2 {
            assert!(!refused.already_reported(bad, "part 0: bad ttl", [upserted]));
            assert!(!refused.already_reported(
                reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                &refusal(&[upserted]),
                [upserted]
            ));
        }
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
