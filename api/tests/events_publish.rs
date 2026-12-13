//! `POST /events/v1/{group}`, driven over real HTTP against a single-member group: its
//! `multipart/mixed` response, and the checks it shares with the WebSocket's publishes.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use api::routes::EventKindAllowList;
use api::routes::Groups;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::PositionEntry;
use event_sorcerer_sdk::ttl::TtlChunkBody;
use event_sorcerer_sdk::ttl::EVENTS_TTL_CHUNK;
use event_sorcerer_sdk::ttl::PROJECTION_ENTRY_TTL_CHUNK;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::{EventSorcererNode, NodeConfig, RaftTimeouts};
use reqwest::StatusCode;
use uuid::Uuid;

mod common;

const GROUP: &str = "019f6760-0000-7000-8000-0000000000e2";
const BOUNDARY: &str = "BOUNDARY";

struct Server {
    addr: String,
    http: reqwest::Client,
    _server: tokio::task::JoinHandle<()>,
}

/// A bootstrapped single-member group, with the publish routes' limit and allow-list as given.
async fn serve_with(
    storage_root: &Path,
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<EventKindAllowList>,
) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("local addr").to_string();
    let group = GROUP.parse().expect("group id");
    let base_url = url::Url::parse(&format!(
        "http://{addr}{}",
        api::routes::raft_mount(api::routes::DEFAULT_RAFT_PREFIX, group)
    ))
    .expect("url");
    let storage = api::platform_storage(storage_root, group).expect("storage");
    let node = Arc::new(
        EventSorcererNode::new(NodeConfig {
            group_id: group,
            instance_id: Uuid::now_v7(),
            base_url: Node::new(base_url).expect("valid RAFT URL"),
            storage,
            raft_timeouts: RaftTimeouts::default(),
            checkpoints: Default::default(),
        })
        .await
        .expect("open node"),
    );
    let app = api::routes::router(
        Groups::new([node.clone()]),
        api::routes::DEFAULT_RAFT_PREFIX,
        max_bundle_bytes,
        event_kinds,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    node.bootstrap(BTreeMap::from([node.self_as_member()]))
        .await
        .expect("bootstrap");
    tokio::time::timeout(Duration::from_secs(10), async {
        while node.metrics().current_leader.is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("single member did not become leader");
    Server {
        addr,
        http: reqwest::Client::new(),
        _server: server,
    }
}

async fn serve(storage_root: &Path) -> Server {
    serve_with(storage_root, None, None).await
}

/// One event to publish, either as a part of a hand-written wrapped bundle ([`Server::publish`])
/// or unwrapped as request headers ([`Server::publish_one`]). The bundle is written out by hand so
/// that a test can send a header that the codec would place differently.
struct Event<'a> {
    id: String,
    kind: &'a str,
    topic: &'a str,
    extra: Vec<(&'a str, String)>,
    body: Vec<u8>,
}

impl<'a> Event<'a> {
    fn new(topic: &'a str, body: &str) -> Self {
        Self {
            id: Uuid::now_v7().to_string(),
            kind: "test.happened",
            topic,
            extra: Vec::new(),
            body: body.as_bytes().to_vec(),
        }
    }

    fn with_id(mut self, id: &str) -> Self {
        self.id = id.to_string();
        self
    }

    fn with_header(mut self, name: &'a str, value: impl Into<String>) -> Self {
        self.extra.push((name, value.into()));
        self
    }

    /// A part that Gate 2 rejects: a projection TTL chunk for a type with no table.
    fn rejected_at_gate_two(topic: &'a str) -> Self {
        Self {
            kind: PROJECTION_ENTRY_TTL_CHUNK,
            body: TtlChunkBody::projection("nonexistent", 10).encode(),
            ..Self::new(topic, "")
        }
    }
}

/// The body of a wrapped bundle whose envelope boundary is [`BOUNDARY`].
fn wrapped(events: &[Event]) -> Vec<u8> {
    let mut body = Vec::new();
    for event in events {
        body.extend_from_slice(format!("--{BOUNDARY}\r\n").as_bytes());
        let mut headers = vec![
            (bundle::ES_EVENT_KIND, event.kind.to_string()),
            (bundle::ES_ID, event.id.clone()),
            (bundle::ES_TOPIC, event.topic.to_string()),
        ];
        if !event.extra.iter().any(|(name, _)| *name == bundle::ES_TTL) {
            headers.push((bundle::ES_TTL, "null".to_string()));
        }
        headers.extend(event.extra.iter().cloned());
        for (name, value) in headers {
            body.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        body.extend_from_slice(b"\r\n");
        body.extend_from_slice(&event.body);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{BOUNDARY}--\r\n").as_bytes());
    body
}

/// One part of a publish response.
struct Outcome {
    headers: Headers<'static>,
    body: Vec<u8>,
}

impl Outcome {
    fn get(&self, name: &str) -> Option<&str> {
        self.headers.get(name)
    }

    fn outcome(&self) -> &str {
        self.get(bundle::ES_OUTCOME).expect("es-outcome")
    }

    fn position(&self) -> Option<PositionEntry> {
        let value = self.get(bundle::ES_POSITIONS)?;
        let entries: Vec<PositionEntry> = serde_json::from_str(value).expect("es-positions");
        assert_eq!(entries.len(), 1, "{value}");
        entries.into_iter().next()
    }

    fn reason(&self) -> Option<String> {
        self.get(bundle::ES_REASON)
            .map(|r| bundle::percent_decode(r).expect("percent-encoded reason"))
    }
}

impl Server {
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    /// Publishes one unwrapped event, its extra headers sent as request headers.
    async fn publish_one(&self, event: &Event<'_>) -> reqwest::Response {
        let mut request = self
            .http
            .post(self.url(&format!("/events/v1/{GROUP}")))
            .header(bundle::ES_EVENT_KIND, event.kind)
            .header(bundle::ES_ID, &event.id)
            .header(bundle::ES_TOPIC, event.topic)
            .body(event.body.clone());
        if !event.extra.iter().any(|(name, _)| *name == bundle::ES_TTL) {
            request = request.header(bundle::ES_TTL, "null");
        }
        for (name, value) in &event.extra {
            request = request.header(*name, value);
        }
        request.send().await.expect("publish")
    }

    /// Publishes a wrapped bundle, with `outer` as headers on the outer message.
    async fn publish(&self, events: &[Event<'_>], outer: &[(&str, &str)]) -> reqwest::Response {
        let mut request = self
            .http
            .post(self.url(&format!("/events/v1/{GROUP}")))
            .header(
                "content-type",
                format!("{}; boundary={BOUNDARY}", bundle::ENVELOPE_MEDIA_TYPE),
            )
            .body(wrapped(events));
        for (name, value) in outer {
            request = request.header(*name, *value);
        }
        request.send().await.expect("publish")
    }

    /// Every event stored in the group, read through `/ws/v1`.
    async fn stored(&self) -> Vec<common::Delivered> {
        common::read_group(&self.addr, GROUP).await.expect("read")
    }
}

/// The parts of a 200 publish response.
async fn outcomes(response: reqwest::Response) -> Vec<Outcome> {
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response.headers()["content-type"]
        .to_str()
        .expect("ascii")
        .to_string();
    let body = response.bytes().await.expect("body");
    let boundary = content_type
        .strip_prefix(bundle::MIXED_MEDIA_TYPE)
        .and_then(|rest| rest.strip_prefix("; boundary="))
        .unwrap_or_else(|| panic!("not multipart/mixed: {content_type}"));
    let mut outer = Headers::new();
    outer.push(
        bundle::CONTENT_TYPE,
        format!("{}; boundary={boundary}", bundle::ENVELOPE_MEDIA_TYPE),
    );
    let message = bundle::compose_message(&outer, &body);
    bundle::decode(&message)
        .expect("decode the response")
        .parts
        .into_iter()
        .map(|part| {
            let mut headers = Headers::new();
            for (name, value) in part.headers.iter() {
                headers.push(name.to_string(), value.to_string());
            }
            Outcome {
                headers,
                body: part.body.into_owned(),
            }
        })
        .collect()
}

#[tokio::test]
async fn an_applied_event_reports_where_it_landed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let event = Event::new("orders", "{\"total\":3}");

    let parts = outcomes(server.publish_one(&event).await).await;

    assert_eq!(parts.len(), 1);
    let part = &parts[0];
    assert_eq!(part.get(bundle::ES_ID), Some(event.id.as_str()));
    assert_eq!(part.outcome(), "applied");
    assert_eq!(part.get(bundle::ES_REASON), None);
    assert!(part.body.is_empty());

    let stored = server.stored().await;
    assert_eq!(stored.len(), 1);
    assert_eq!(
        part.position(),
        Some(PositionEntry {
            group: GROUP.parse().expect("group id"),
            index: stored[0].log_index,
            part: 0,
            topic: "orders".to_string(),
            observed_at: stored[0].ingested_at,
            group_observed_at: stored[0].ingested_at,
        })
    );
    // The documented key spelling and order, not just a value that round-trips through serde.
    let raw = part.get(bundle::ES_POSITIONS).expect("es-positions");
    assert!(
        raw.starts_with(r#"[{"group":"#)
            && raw.contains(r#","index":"#)
            && raw.contains(r#","part":0,"topic":"orders","observed-at":"#)
            && raw.contains(r#","group-observed-at":"#),
        "{raw}"
    );
}

#[tokio::test]
async fn each_part_of_a_bundle_gets_its_own_response_part_in_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let events = [
        Event::new("orders", "a"),
        Event::new("invoices", "b"),
        Event::new("orders", "c"),
    ];

    let parts = outcomes(server.publish(&events, &[]).await).await;

    assert_eq!(parts.len(), 3);
    let index = parts[0].position().expect("position").index;
    for (n, (part, event)) in parts.iter().zip(&events).enumerate() {
        assert_eq!(part.get(bundle::ES_ID), Some(event.id.as_str()));
        assert_eq!(part.outcome(), "applied");
        let position = part.position().expect("position");
        assert_eq!(position.index, index, "one bundle is one entry");
        assert_eq!(position.part, n as u32);
        assert_eq!(position.topic, event.topic);
    }
}

/// A duplicate reports the stored copy's position, not its own entry's, so that racing
/// duplicate submitters converge on one answer.
#[tokio::test]
async fn a_duplicate_reports_the_stored_copy_s_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let original = Event::new("orders", "original");
    let first = outcomes(
        server
            .publish(&[Event::new("orders", "filler"), original], &[])
            .await,
    )
    .await;
    let stored_at = first[1].position().expect("position");
    assert_eq!(stored_at.part, 1);

    let resent = Event::new("orders", "resent").with_id(first[1].get(bundle::ES_ID).unwrap());
    let fresh = Event::new("orders", "fresh");
    let parts = outcomes(server.publish(&[fresh, resent], &[]).await).await;

    assert_eq!(parts[0].outcome(), "applied");
    assert_eq!(parts[1].outcome(), "duplicate");
    assert_eq!(parts[1].get(bundle::ES_REASON), None);
    assert_eq!(parts[1].position(), Some(stored_at.clone()));
    assert_ne!(
        parts[0].position().expect("position").index,
        stored_at.index,
        "the duplicate's own entry is a later one"
    );
}

/// Dedup is by `es-id` alone, so an id resubmitted under another topic is still a duplicate, and
/// its position names the topic that the stored copy is in.
#[tokio::test]
async fn a_duplicate_under_another_topic_reports_the_stored_copy_s_topic() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let original = Event::new("orders", "original");
    let id = original.id.clone();
    let first = outcomes(server.publish_one(&original).await).await;
    let stored_at = first[0].position().expect("position");

    let resent = Event::new("invoices", "resent").with_id(&id);
    let parts = outcomes(server.publish_one(&resent).await).await;

    assert_eq!(parts[0].outcome(), "duplicate");
    let position = parts[0].position().expect("position");
    assert_eq!(position.topic, "orders");
    assert_eq!(position, stored_at);
}

/// Two parts of one non-atomic bundle sharing an id: the second is a duplicate of the first, and
/// its position is the first part's, read back after the entry that holds both committed.
#[tokio::test]
async fn a_duplicate_within_one_bundle_reports_the_earlier_part_s_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let first = Event::new("orders", "first");
    let second = Event::new("orders", "second").with_id(&first.id);

    let parts = outcomes(
        server
            .publish(&[first, second], &[(bundle::ES_ATOMIC, "false")])
            .await,
    )
    .await;

    assert_eq!(parts[0].outcome(), "applied");
    assert_eq!(parts[1].outcome(), "duplicate");
    let landed = parts[0].position().expect("position");
    assert_eq!(landed.part, 0);
    assert_eq!(parts[1].position(), Some(landed));
}

#[tokio::test]
async fn es_get_duplicate_position_false_omits_the_duplicate_s_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let event = Event::new("orders", "x");
    let id = event.id.clone();
    outcomes(server.publish_one(&event).await).await;

    // On an unwrapped event, the header travels beside the event's own.
    let resent = Event::new("orders", "x")
        .with_id(&id)
        .with_header(bundle::ES_GET_DUPLICATE_POSITION, "false");
    let parts = outcomes(server.publish_one(&resent).await).await;
    assert_eq!(parts[0].outcome(), "duplicate");
    assert_eq!(parts[0].get(bundle::ES_POSITIONS), None);

    // On a wrapped bundle, it is a request header; an applied part still gets its position.
    let parts = outcomes(
        server
            .publish(
                &[
                    Event::new("orders", "x").with_id(&id),
                    Event::new("orders", "new"),
                ],
                &[(bundle::ES_GET_DUPLICATE_POSITION, "false")],
            )
            .await,
    )
    .await;
    assert_eq!(parts[0].outcome(), "duplicate");
    assert_eq!(parts[0].get(bundle::ES_POSITIONS), None);
    assert_eq!(parts[1].outcome(), "applied");
    assert!(parts[1].position().is_some());

    // `true` is the default, spelled out.
    let parts = outcomes(
        server
            .publish(
                &[Event::new("orders", "x").with_id(&id)],
                &[(bundle::ES_GET_DUPLICATE_POSITION, "true")],
            )
            .await,
    )
    .await;
    assert!(parts[0].position().is_some());
}

/// A Gate 2 rejection commits an entry, so the call is a 200 with a per-part verdict. A rejected
/// part never carries a position, including the parts an atomic rollback took down with it.
#[tokio::test]
async fn rejected_parts_carry_a_reason_and_no_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;

    let atomic = [
        Event::new("orders", "first"),
        Event::rejected_at_gate_two("orders"),
        Event::new("orders", "third"),
    ];
    let parts = outcomes(server.publish(&atomic, &[]).await).await;
    assert_eq!(parts.len(), 3);
    for (part, event) in parts.iter().zip(&atomic) {
        assert_eq!(part.get(bundle::ES_ID), Some(event.id.as_str()));
        assert_eq!(part.outcome(), "rejected");
        assert_eq!(part.get(bundle::ES_POSITIONS), None);
        assert!(part.body.is_empty());
    }
    assert!(parts[1]
        .reason()
        .is_some_and(|r| r.contains("nonexistent_projections")));
    // The reason is free text, sent percent-encoded: its spaces arrive as `%20`.
    let raw = parts[1].get(bundle::ES_REASON).expect("es-reason");
    assert!(raw.contains("%20") && !raw.contains(' '), "{raw}");
    assert!(parts[0]
        .reason()
        .is_some_and(|r| r.starts_with("bundle rolled back: part 1 was rejected")));
    assert!(server.stored().await.is_empty());

    let lenient = [
        Event::new("orders", "first"),
        Event::rejected_at_gate_two("orders"),
        Event::new("orders", "third"),
    ];
    let parts = outcomes(
        server
            .publish(&lenient, &[(bundle::ES_ATOMIC, "false")])
            .await,
    )
    .await;
    assert_eq!(parts[0].outcome(), "applied");
    assert_eq!(parts[1].outcome(), "rejected");
    assert_eq!(parts[2].outcome(), "applied");
    assert_eq!(parts[1].get(bundle::ES_POSITIONS), None);
    assert_eq!(parts[2].position().expect("position").part, 2);
}

/// A TTL chunk applies by running its eviction and is then discarded, so nothing is stored at its
/// position, and its part reports none. An ordinary event in the same bundle still does.
#[tokio::test]
async fn an_applied_part_that_is_not_stored_reports_no_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let chunk = Event {
        kind: EVENTS_TTL_CHUNK,
        body: TtlChunkBody::events(10).encode(),
        ..Event::new("orders", "")
    };

    let parts = outcomes(
        server
            .publish(&[chunk, Event::new("orders", "kept")], &[])
            .await,
    )
    .await;

    assert_eq!(parts[0].outcome(), "applied");
    assert_eq!(parts[0].get(bundle::ES_POSITIONS), None);
    assert_eq!(parts[1].outcome(), "applied");
    assert_eq!(parts[1].position().expect("position").part, 1);
    let stored = server.stored().await;
    assert_eq!(stored.len(), 1, "only the ordinary event is stored");
    assert_eq!(stored[0].part, 1);
}

/// Gate 1 refuses before anything is proposed: a 400, and nothing stored.
#[tokio::test]
async fn gate_one_refusals_are_400s_and_store_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;

    let incomplete_position = serde_json::json!([{
        "group": GROUP, "index": 3, "topic": "orders",
        "observed-at": 1, "group-observed-at": 1,
    }])
    .to_string();
    let refusals = [
        (
            "es-get-duplicate-position must be `true` or `false`",
            server
                .publish(
                    &[Event::new("orders", "x")],
                    &[(bundle::ES_GET_DUPLICATE_POSITION, "maybe")],
                )
                .await,
        ),
        (
            "es-get-duplicate-position is only accepted on the outer message",
            server
                .publish(
                    &[Event::new("orders", "x")
                        .with_header(bundle::ES_GET_DUPLICATE_POSITION, "false".to_string())],
                    &[],
                )
                .await,
        ),
        (
            "es-positions[0] is not a complete position: missing field `part`",
            server
                .publish_one(
                    &Event::new("orders", "x")
                        .with_header(bundle::ES_POSITIONS, incomplete_position),
                )
                .await,
        ),
        (
            "es-id is empty",
            server
                .publish(&[Event::new("orders", "x").with_id("")], &[])
                .await,
        ),
    ];

    for (expected, response) in refusals {
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{expected}");
        let text = response.text().await.expect("body");
        assert!(
            text.starts_with("bundle rejected") && text.contains(expected),
            "{expected}: {text}"
        );
    }
    assert!(server.stored().await.is_empty());
}

/// The bytes that a client sends are the bytes that the log keeps, so a submission that they
/// would misdescribe is refused with a 400 before it is proposed: a header name that is not
/// lowercase, a `content-length` that does not match its body, and a stamp header that only the
/// server may write.
#[tokio::test]
async fn submissions_that_the_log_could_not_keep_as_sent_are_400s() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;

    let refusals = [
        (
            "header name \"Es-Note\" is not lowercase",
            server
                .publish(
                    &[Event::new("orders", "x").with_header("Es-Note", "hello")],
                    &[],
                )
                .await,
        ),
        (
            "content-length is \"9\", but the body is 1 bytes",
            server
                .publish(
                    &[Event::new("orders", "x").with_header("content-length", "9")],
                    &[],
                )
                .await,
        ),
        (
            "es-ingested-at is assigned by the server and must not be supplied",
            server
                .publish(
                    &[Event::new("orders", "x")],
                    &[(bundle::ES_INGESTED_AT, "1")],
                )
                .await,
        ),
        (
            "es-governing-ttl is assigned by the server and must not be supplied",
            server
                .publish_one(
                    &Event::new("orders", "x").with_header(bundle::ES_GOVERNING_TTL, "1000"),
                )
                .await,
        ),
    ];

    for (expected, response) in refusals {
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{expected}");
        let text = response.text().await.expect("body");
        assert!(text.contains(expected), "{expected}: {text}");
    }
    assert!(server.stored().await.is_empty());

    // A matching `content-length` is accepted.
    let accepted = server
        .publish(
            &[Event::new("orders", "x").with_header("content-length", "1")],
            &[],
        )
        .await;
    assert_eq!(outcomes(accepted).await[0].outcome(), "applied");
}

/// The allow-list and the body limit guard `/events/v1`. The route calls `events::publish`, which
/// applies the allow-list, and the route also carries the `events::body_limit` layer.
#[tokio::test]
async fn the_allow_list_and_body_limit_apply_to_events_v1() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve_with(
        dir.path(),
        Some(4096),
        Some(EventKindAllowList::new(["test.*"])),
    )
    .await;

    let refused = server
        .publish_one(&Event::rejected_at_gate_two("orders"))
        .await;
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    assert!(refused
        .text()
        .await
        .expect("body")
        .contains("is not allowed"));

    let too_big = server
        .publish_one(&Event::new("orders", &"x".repeat(8192)))
        .await;
    assert_eq!(too_big.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let parts = outcomes(server.publish_one(&Event::new("orders", "fits")).await).await;
    assert_eq!(parts[0].outcome(), "applied");
    assert_eq!(server.stored().await.len(), 1);
}
