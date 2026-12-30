//! The client WebSocket, `GET /ws/v1`, driven over a real connection against a single-member
//! group. See `docs/adr/0012-one-multiplexed-websocket-per-client.md`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use api::routes::Groups;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::document::write_document;
use event_sorcerer_sdk::bundle::document::Document;
use event_sorcerer_sdk::bundle::document::MAX_HEADER_BYTES;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::storage::PROJECTION_FEED_CAPACITY;
use event_sorcerer_sdk::topic::ProjectionType;
use event_sorcerer_sdk::topic::PROJECTION_ENTRY_DELETED;
use event_sorcerer_sdk::topic::PROJECTION_ENTRY_UPSERTED;
use event_sorcerer_sdk::topic::REGISTRY_TYPE;
use event_sorcerer_sdk::topic::TOPIC_CREATED;
use event_sorcerer_sdk::ttl::TtlManager;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::{EventSorcererNode, NodeConfig, RaftTimeouts};
use futures::SinkExt;
use futures::StreamExt;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

mod common;

use common::deleted;
use common::op;
use common::receive;
use common::sorted_ids;
use common::subscribe;
use common::upserted;
use common::Socket;
use common::CONSUMER;
use common::DELETED_BY;
use common::WIDGETS;

const GROUP: &str = "019f6923-0000-7000-8000-0000000000e1";
const OTHER_GROUP: &str = "019f6923-0000-7000-8000-0000000000e2";

const MAX_BUNDLE_BYTES: usize = 1024 * 1024;

struct Server {
    addr: String,
    http: reqwest::Client,
    nodes: Vec<Arc<EventSorcererNode>>,
    _server: tokio::task::JoinHandle<()>,
}

/// A bootstrapped single-member group serving the full router, on a port the OS picks.
async fn serve(storage_root: &Path) -> Server {
    serve_with(
        storage_root,
        &[GROUP],
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    )
    .await
}

/// A bootstrapped single-member group for each of `groups`, all on one server.
async fn serve_with(
    storage_root: &Path,
    groups: &[&str],
    subscription_lag_limit: u64,
    until_grace: Duration,
) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("local addr").to_string();
    let mut nodes = Vec::new();
    for group in groups {
        let group = group.parse().expect("group id");
        let base_url = url::Url::parse(&format!(
            "http://{addr}{}",
            api::routes::raft_mount(api::routes::DEFAULT_RAFT_PREFIX, group)
        ))
        .expect("url");
        let storage = api::platform_storage(storage_root, group).expect("storage");
        nodes.push(Arc::new(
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
        ));
    }
    let app = api::routes::router(
        Groups::new(nodes.clone()),
        api::routes::DEFAULT_RAFT_PREFIX,
        Some(MAX_BUNDLE_BYTES),
        None,
        subscription_lag_limit,
        until_grace,
    );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    for node in &nodes {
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
    }
    Server {
        addr,
        http: reqwest::Client::new(),
        nodes,
        _server: server,
    }
}

impl Server {
    async fn connect(&self) -> Socket {
        common::connect(&self.addr).await
    }

    /// Publishes one event and returns its log index.
    async fn publish(&self, topic: &str, id: &str, body: &str) -> u64 {
        self.publish_to(GROUP, topic, id, body).await
    }

    /// Publishes one event to `group`, on a connection of its own, and returns its log index.
    async fn publish_to(&self, group: &str, topic: &str, id: &str, body: &str) -> u64 {
        let published = common::publish(
            &self.addr,
            group,
            &[
                (bundle::ES_EVENT_KIND, "test.happened"),
                (bundle::ES_TTL, "null"),
                (bundle::ES_ID, id),
                (bundle::ES_TOPIC, topic),
            ],
            body,
        )
        .await
        .expect("publish");
        assert_eq!(published.outcome(0), "applied", "{published:?}");
        published.index()
    }

    /// Publishes `count` events to `topic` in one bundle, so in one log entry, on a connection of
    /// its own. Returns the entry's log index and the events' ids, in part order.
    async fn publish_bundle(&self, topic: &str, count: usize) -> (u64, Vec<String>) {
        let ids: Vec<String> = (0..count).map(|_| Uuid::now_v7().to_string()).collect();
        let parts: Vec<Part> = ids
            .iter()
            .map(|id| {
                let mut headers = Headers::new();
                headers.push(bundle::ES_EVENT_KIND, "test.happened");
                headers.push(bundle::ES_TTL, "null");
                headers.push(bundle::ES_ID, id.clone());
                headers.push(bundle::ES_TOPIC, topic.to_string());
                Part::new(headers, id.as_bytes().to_vec())
            })
            .collect();
        let (content_type, body) = bundle::encode_mixed(&parts);
        let content_type =
            content_type.replacen(bundle::MIXED_MEDIA_TYPE, bundle::ENVELOPE_MEDIA_TYPE, 1);
        let published = common::publish(
            &self.addr,
            GROUP,
            &[(bundle::CONTENT_TYPE, &content_type)],
            body,
        )
        .await
        .expect("publish");
        assert_eq!(published.parts.len(), count, "{published:?}");
        assert!(
            published.outcomes().all(|o| o == "applied"),
            "{published:?}"
        );
        (published.index(), ids)
    }
}

/// One document: `headers`, then `meta`, then `body`.
fn document(meta: &[(&str, &str)], headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
    let collect = |pairs: &[(&str, &str)]| {
        let mut out = Headers::new();
        for (name, value) in pairs {
            out.push(name.to_string(), value.to_string());
        }
        out
    };
    let mut out = Vec::new();
    write_document(&mut out, &collect(headers), &collect(meta), body);
    out
}

async fn send(socket: &mut Socket, document: Vec<u8>) {
    socket.send(Message::Binary(document)).await.expect("send");
}

fn header<'d>(document: &'d Document, name: &str) -> &'d str {
    document
        .headers
        .get(name)
        .unwrap_or_else(|| panic!("no {name} in {:?}", document.headers))
}

/// Asserts that `document` is the event `id` delivered to `sub`, and returns it.
fn assert_event<'d>(document: &'d Document, sub: &str, id: &str) -> &'d Document {
    assert_eq!(op(document), "event", "{:?}", document.headers);
    assert_eq!(header(document, "es-meta-sub"), sub);
    assert_eq!(header(document, bundle::ES_ID), id);
    document
}

#[tokio::test]
async fn a_publish_on_the_socket_is_answered_with_published() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    let id = Uuid::now_v7().to_string();

    send(
        &mut socket,
        document(
            &[
                ("es-meta-op", "publish"),
                ("es-meta-req", "r1"),
                ("es-meta-group", GROUP),
            ],
            &[
                (bundle::ES_EVENT_KIND, "test.happened"),
                (bundle::ES_TTL, "null"),
                (bundle::ES_ID, &id),
                (bundle::ES_TOPIC, "orders"),
            ],
            b"hello",
        ),
    )
    .await;

    let published = receive(&mut socket).await;
    assert_eq!(op(&published), "published");
    assert_eq!(header(&published, "es-meta-req"), "r1");
    assert_eq!(header(&published, "es-meta-group"), GROUP);
    let own_url = server.nodes[0]
        .topology()
        .leader
        .expect("a leader")
        .base_url()
        .origin()
        .ascii_serialization();
    assert_eq!(header(&published, "es-meta-leader"), own_url);
    assert_eq!(header(&published, "es-meta-voters"), own_url);
    let parts = common::parts_of(header(&published, "content-type"), &published.body);
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].get(bundle::ES_ID), Some(id.as_str()));
    assert_eq!(parts[0].get(bundle::ES_OUTCOME), Some("applied"));
    assert!(parts[0].contains(bundle::ES_POSITIONS));

    let stored = server
        .http
        .get(format!(
            "http://{}/topics/v1/{GROUP}/orders/entry/{id}",
            server.addr
        ))
        .send()
        .await
        .expect("get");
    assert_eq!(stored.status(), reqwest::StatusCode::OK);
    assert_eq!(stored.text().await.expect("body"), "hello");
}

/// History comes first, then `caught-up`, then events that commit afterwards. The topic's events
/// are not consecutive in the log, and the other topic's event is not delivered.
#[tokio::test]
async fn a_subscription_sends_history_then_caught_up_then_live_events() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let first = Uuid::now_v7().to_string();
    let first_index = server.publish("orders", &first, "one").await;
    server
        .publish("other", &Uuid::now_v7().to_string(), "noise")
        .await;
    let second = Uuid::now_v7().to_string();
    server.publish("orders", &second, "two").await;

    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s1"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;

    let delivered = receive(&mut socket).await;
    assert_event(&delivered, "s1", &first);
    assert_eq!(&delivered.body[..], b"one");
    assert_eq!(header(&delivered, bundle::ES_TOPIC), "orders");
    assert_eq!(
        header(&delivered, "es-meta-log-index"),
        first_index.to_string()
    );
    assert_eq!(header(&delivered, "es-meta-part"), "0");
    assert_eq!(header(&delivered, bundle::ES_HOP_COUNT), "0");
    let positions: serde_json::Value =
        serde_json::from_str(header(&delivered, bundle::ES_POSITIONS)).expect("json");
    let own = positions.as_array().expect("array").last().expect("own");
    assert_eq!(own["group"], GROUP);
    assert_eq!(own["index"], first_index);
    assert_eq!(own["topic"], "orders");

    assert_event(&receive(&mut socket).await, "s1", &second);
    let caught_up = receive(&mut socket).await;
    assert_eq!(op(&caught_up), "caught-up");
    assert_eq!(header(&caught_up, "es-meta-sub"), "s1");

    server
        .publish("other", &Uuid::now_v7().to_string(), "noise")
        .await;
    let live = Uuid::now_v7().to_string();
    server.publish("orders", &live, "three").await;
    let delivered = receive(&mut socket).await;
    assert_event(&delivered, "s1", &live);
    assert_eq!(&delivered.body[..], b"three");
}

#[tokio::test]
async fn a_subscription_without_a_topic_covers_the_whole_group() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let order = Uuid::now_v7().to_string();
    server.publish("orders", &order, "x").await;
    let invoice = Uuid::now_v7().to_string();
    server.publish("invoices", &invoice, "y").await;

    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "all"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
        ],
    )
    .await;

    assert_event(&receive(&mut socket).await, "all", &order);
    let delivered = receive(&mut socket).await;
    assert_event(&delivered, "all", &invoice);
    assert_eq!(header(&delivered, bundle::ES_TOPIC), "invoices");
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    let live = Uuid::now_v7().to_string();
    server.publish("shipments", &live, "z").await;
    assert_event(&receive(&mut socket).await, "all", &live);
}

/// `length` counts delivered events, an index `until` is inclusive, and either ends the
/// subscription with `end`. A subscription that ends inside its history never sends `caught-up`.
#[tokio::test]
async fn until_and_length_end_a_subscription() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut published = Vec::new();
    for n in 0..3 {
        let id = Uuid::now_v7().to_string();
        let index = server.publish("orders", &id, &format!("{n}")).await;
        published.push((index, id));
    }

    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "by-length"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-length", "2"),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "by-length", &published[0].1);
    assert_event(&receive(&mut socket).await, "by-length", &published[1].1);
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "by-length");

    let since = published[0].0.to_string();
    let until = published[1].0.to_string();
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "by-until"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-since", &since),
            ("es-meta-until", &until),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "by-until", &published[1].1);
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "by-until");

    // An `until` past the history ends the subscription once the live tail reaches it.
    let until = (published[2].0 + 1).to_string();
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "live-until"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-since", &published[2].0.to_string()),
            ("es-meta-until", &until),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    let live = Uuid::now_v7().to_string();
    server.publish("orders", &live, "live").await;
    assert_event(&receive(&mut socket).await, "live-until", &live);
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "live-until");
}

/// The RFC 3339 time `offset_millis` milliseconds from now, for `es-meta-until`.
fn time_from_now(offset_millis: i64) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock is after the epoch");
    let now = i64::try_from(now.as_millis()).expect("now fits in i64");
    chrono::DateTime::from_timestamp_millis(now + offset_millis)
        .expect("a representable time")
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// A time `until` on a topic that no event reaches ends the subscription with `end` once the
/// server's clock passes `until` plus the grace period. Without the deadline, it would wait for
/// an event stamped after `until`, which never comes.
#[tokio::test]
async fn a_time_until_on_a_quiet_topic_ends_at_the_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve_with(
        dir.path(),
        &[GROUP],
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        Duration::from_millis(200),
    )
    .await;
    let mut socket = server.connect().await;
    let started = std::time::Instant::now();
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "quiet"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "quiet"),
            ("es-meta-until", &time_from_now(300)),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "quiet");
    assert!(
        started.elapsed() >= Duration::from_millis(400),
        "`end` came {:?} after subscribing, before `until` plus the grace period",
        started.elapsed()
    );
}

/// An event stamped at or before a time `until`, and applied before the deadline, is delivered
/// before `end`. An `until` whose deadline has already passed ends the subscription right after
/// its history, with no `caught-up`.
#[tokio::test]
async fn a_time_until_delivers_events_stamped_before_it_then_ends() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve_with(
        dir.path(),
        &[GROUP],
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        Duration::from_millis(200),
    )
    .await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "live"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-until", &time_from_now(3_000)),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "in range").await;
    assert_event(&receive(&mut socket).await, "live", &id);
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "live");

    let until = time_from_now(0);
    tokio::time::sleep(Duration::from_millis(300)).await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "past"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-until", &until),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "past", &id);
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "past");
}

/// An event stamped after a time `until` ends the subscription with `end` at once, without being
/// delivered, even while the grace period still has a long way to run.
#[tokio::test]
async fn an_event_stamped_after_a_time_until_ends_the_subscription_before_the_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve_with(
        dir.path(),
        &[GROUP],
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        Duration::from_secs(60),
    )
    .await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "late"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-until", &time_from_now(300)),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    tokio::time::sleep(Duration::from_millis(400)).await;
    let published = std::time::Instant::now();
    server
        .publish("orders", &Uuid::now_v7().to_string(), "after until")
        .await;
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "late");
    assert!(
        published.elapsed() < Duration::from_secs(10),
        "`end` came {:?} after the event, so the timer ended the subscription, not the event",
        published.elapsed()
    );
}

/// A time `until` thousands of years off neither ends the subscription nor breaks the
/// connection's timer: the subscription stays live and delivers events.
#[tokio::test]
async fn a_far_future_time_until_stays_live() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "far"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-until", "9999-12-31T23:59:59Z"),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "far").await;
    assert_event(&receive(&mut socket).await, "far", &id);
}

/// A subscription with `length: 0` is answered with `end` at once, with no `caught-up` before it.
#[tokio::test]
async fn length_zero_ends_a_subscription_at_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    server
        .publish("orders", &Uuid::now_v7().to_string(), "x")
        .await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "none"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-length", "0"),
        ],
    )
    .await;
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "none");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "probe"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
        ],
    )
    .await;
    let next = receive(&mut socket).await;
    assert_eq!(header(&next, "es-meta-sub"), "probe");
}

/// A message over the WebSocket size limit closes the connection with close code 1009.
#[tokio::test]
async fn a_message_over_the_size_limit_closes_with_1009() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let (mut sink, mut stream) = server.connect().await.split();
    let oversized = vec![b'x'; MAX_BUNDLE_BYTES + MAX_HEADER_BYTES + 1];
    tokio::spawn(async move {
        let _ = sink.send(Message::Binary(oversized)).await;
    });
    let close = loop {
        let message = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("a message within 10 s")
            .expect("a close frame before the connection ends")
            .expect("a message");
        match message {
            Message::Close(frame) => break frame.expect("a close code"),
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("expected a close frame, got {other:?}"),
        }
    };
    assert_eq!(close.code, CloseCode::Size);
}

/// A request naming a group that this instance does not hold gets an `error` naming that request,
/// and the connection stays open for the next one.
#[tokio::test]
async fn an_unknown_group_is_an_error_and_the_connection_stays_open() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;

    for group in [Uuid::now_v7().to_string(), "not-a-uuid".to_string()] {
        subscribe(
            &mut socket,
            &[
                ("es-meta-sub", "s1"),
                ("es-meta-kind", "events"),
                ("es-meta-consumer", CONSUMER),
                ("es-meta-group", &group),
            ],
        )
        .await;
        let error = receive(&mut socket).await;
        assert_eq!(op(&error), "error");
        assert_eq!(header(&error, "es-meta-code"), "unknown-group");
        assert_eq!(header(&error, "es-meta-sub"), "s1");
    }

    send(
        &mut socket,
        document(
            &[
                ("es-meta-op", "publish"),
                ("es-meta-req", "r1"),
                ("es-meta-group", &Uuid::now_v7().to_string()),
            ],
            &[
                (bundle::ES_EVENT_KIND, "test.happened"),
                (bundle::ES_TTL, "null"),
                (bundle::ES_ID, &Uuid::now_v7().to_string()),
                (bundle::ES_TOPIC, "orders"),
            ],
            b"x",
        ),
    )
    .await;
    let error = receive(&mut socket).await;
    assert_eq!(header(&error, "es-meta-code"), "unknown-group");
    assert_eq!(header(&error, "es-meta-req"), "r1");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s1"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    let caught_up = receive(&mut socket).await;
    assert_eq!(op(&caught_up), "caught-up");
    assert_eq!(header(&caught_up, "es-meta-sub"), "s1");
}

/// `unsubscribe` is answered with `end`, and nothing more is sent for that subscription, while
/// another subscription on the same topic carries on.
#[tokio::test]
async fn unsubscribe_ends_only_that_subscription() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    for sub in ["a", "b"] {
        subscribe(
            &mut socket,
            &[
                ("es-meta-sub", sub),
                ("es-meta-kind", "events"),
                ("es-meta-consumer", CONSUMER),
                ("es-meta-group", GROUP),
                ("es-meta-topic", "orders"),
            ],
        )
        .await;
    }
    for _ in 0..2 {
        assert_eq!(op(&receive(&mut socket).await), "caught-up");
    }

    send(
        &mut socket,
        document(
            &[("es-meta-op", "unsubscribe"), ("es-meta-sub", "a")],
            &[],
            b"",
        ),
    )
    .await;
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "a");

    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "x").await;
    assert_event(&receive(&mut socket).await, "b", &id);

    send(
        &mut socket,
        document(
            &[("es-meta-op", "unsubscribe"), ("es-meta-sub", "a")],
            &[],
            b"",
        ),
    )
    .await;
    let error = receive(&mut socket).await;
    assert_eq!(header(&error, "es-meta-code"), "unknown-sub");
    assert_eq!(header(&error, "es-meta-sub"), "a");
}

/// A text message is answered with an `error` naming no request, and the connection stays open.
#[tokio::test]
async fn a_text_message_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;

    socket
        .send(Message::Text("es-meta-op: subscribe\r\n\r\n".to_string()))
        .await
        .expect("send");
    let error = receive(&mut socket).await;
    assert_eq!(op(&error), "error");
    assert_eq!(header(&error, "es-meta-code"), "malformed");
    assert!(error.headers.get("es-meta-sub").is_none());

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s1"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// A `publish` document for one event in `GROUP`.
fn publish_document(req: &str, id: &str, body: &[u8]) -> Vec<u8> {
    document(
        &[
            ("es-meta-op", "publish"),
            ("es-meta-req", req),
            ("es-meta-group", GROUP),
        ],
        &[
            (bundle::ES_EVENT_KIND, "test.happened"),
            (bundle::ES_TTL, "null"),
            (bundle::ES_ID, id),
            (bundle::ES_TOPIC, "orders"),
        ],
        body,
    )
}

/// A subscription that reads one page of a multi-part entry, then ends on `length`, resumes
/// partway through that entry with `es-meta-since-part`.
#[tokio::test]
async fn since_part_resumes_partway_through_an_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let (index, ids) = server.publish_bundle("orders", 70).await;

    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "first"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-length", "64"),
        ],
    )
    .await;
    for id in &ids[..63] {
        assert_event(&receive(&mut socket).await, "first", id);
    }
    let last = receive(&mut socket).await;
    assert_event(&last, "first", &ids[63]);
    assert_eq!(header(&last, "es-meta-log-index"), index.to_string());
    assert_eq!(header(&last, "es-meta-part"), "63");
    assert_eq!(op(&receive(&mut socket).await), "end");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "rest"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-since", &index.to_string()),
            ("es-meta-since-part", "63"),
        ],
    )
    .await;
    for id in &ids[64..] {
        assert_event(&receive(&mut socket).await, "rest", id);
    }
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "no-since"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-since-part", "0"),
        ],
    )
    .await;
    let error = receive(&mut socket).await;
    assert_eq!(header(&error, "es-meta-code"), "malformed");
    assert_eq!(header(&error, "es-meta-sub"), "no-since");
}

/// A live subscription that falls more than the lag limit behind gets `lagged` with the position
/// of the last event delivered. Only it is dropped, and resubscribing from that position delivers
/// everything after it.
#[tokio::test]
async fn a_subscription_that_falls_behind_is_dropped_with_lagged() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve_with(dir.path(), &[GROUP], 8, api::routes::DEFAULT_WS_UNTIL_GRACE).await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "slow"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    let first = Uuid::now_v7().to_string();
    let first_index = server.publish("orders", &first, "x").await;
    assert_event(&receive(&mut socket).await, "slow", &first);

    let (_, ids) = server.publish_bundle("orders", 70).await;
    let lagged = receive(&mut socket).await;
    assert_eq!(op(&lagged), "error");
    assert_eq!(header(&lagged, "es-meta-code"), "lagged");
    assert_eq!(header(&lagged, "es-meta-sub"), "slow");
    assert_eq!(
        header(&lagged, "es-meta-log-index"),
        first_index.to_string()
    );
    assert_eq!(header(&lagged, "es-meta-part"), "0");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "slow"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-since", header(&lagged, "es-meta-log-index")),
            ("es-meta-since-part", header(&lagged, "es-meta-part")),
        ],
    )
    .await;
    for id in &ids {
        assert_event(&receive(&mut socket).await, "slow", id);
    }
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// A `subscribe` that reuses an open subscription's id ends both with one `sub-in-use` error,
/// and nothing more is delivered for that id.
#[tokio::test]
async fn a_reused_subscription_id_ends_both() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    let orders = |sub| {
        [
            ("es-meta-sub", sub),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ]
    };
    subscribe(&mut socket, &orders("dup")).await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    subscribe(&mut socket, &orders("dup")).await;
    let error = receive(&mut socket).await;
    assert_eq!(header(&error, "es-meta-code"), "sub-in-use");
    assert_eq!(header(&error, "es-meta-sub"), "dup");

    subscribe(&mut socket, &orders("probe")).await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "x").await;
    assert_event(&receive(&mut socket).await, "probe", &id);
}

/// A publish body over `max_bundle_bytes`, in a message that the WebSocket layer still takes, is
/// answered with `too-large`, and the connection stays open.
#[tokio::test]
async fn an_oversized_publish_body_is_too_large() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;

    let body = vec![b'x'; MAX_BUNDLE_BYTES + 1];
    send(
        &mut socket,
        publish_document("big", &Uuid::now_v7().to_string(), &body),
    )
    .await;
    let error = receive(&mut socket).await;
    assert_eq!(op(&error), "error");
    assert_eq!(header(&error, "es-meta-code"), "too-large");
    assert_eq!(header(&error, "es-meta-req"), "big");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s1"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// A publish that the bundle checks refuse is answered with `rejected`, and publishes sent back
/// to back are answered in the order that they were sent.
#[tokio::test]
async fn publishes_are_answered_in_order_and_a_refused_one_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;

    send(
        &mut socket,
        document(
            &[
                ("es-meta-op", "publish"),
                ("es-meta-req", "no-id"),
                ("es-meta-group", GROUP),
            ],
            &[
                (bundle::ES_EVENT_KIND, "test.happened"),
                (bundle::ES_TTL, "null"),
                (bundle::ES_TOPIC, "orders"),
            ],
            b"x",
        ),
    )
    .await;
    let error = receive(&mut socket).await;
    assert_eq!(op(&error), "error");
    assert_eq!(header(&error, "es-meta-code"), "rejected");
    assert_eq!(header(&error, "es-meta-req"), "no-id");

    let ids = [Uuid::now_v7().to_string(), Uuid::now_v7().to_string()];
    send(&mut socket, publish_document("r1", &ids[0], b"one")).await;
    send(&mut socket, publish_document("r2", &ids[1], b"two")).await;
    for (req, id) in ["r1", "r2"].into_iter().zip(&ids) {
        let published = receive(&mut socket).await;
        assert_eq!(op(&published), "published");
        assert_eq!(header(&published, "es-meta-req"), req);
        let parts = common::parts_of(header(&published, "content-type"), &published.body);
        assert_eq!(parts[0].get(bundle::ES_ID), Some(id.as_str()));
    }
}

/// The `error` that answers a publish carries `es-meta-group`, `es-meta-leader` and
/// `es-meta-voters`, and so does the `too-large` one. A delivered event carries neither
/// `es-meta-leader` nor `es-meta-voters`.
#[tokio::test]
async fn a_publish_error_carries_the_group_metadata_and_a_delivered_event_does_not() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    let own_url = server.nodes[0]
        .topology()
        .leader
        .expect("a leader")
        .base_url()
        .origin()
        .ascii_serialization();

    let no_id = document(
        &[
            ("es-meta-op", "publish"),
            ("es-meta-req", "no-id"),
            ("es-meta-group", GROUP),
        ],
        &[
            (bundle::ES_EVENT_KIND, "test.happened"),
            (bundle::ES_TTL, "null"),
            (bundle::ES_TOPIC, "orders"),
        ],
        b"x",
    );
    let big = publish_document(
        "big",
        &Uuid::now_v7().to_string(),
        &vec![b'x'; MAX_BUNDLE_BYTES + 1],
    );
    // Each error is awaited before the next publish is sent, because the read loop answers
    // `too-large` itself while `rejected` comes back later through the ordered publish task.
    for (request, req, code) in [(no_id, "no-id", "rejected"), (big, "big", "too-large")] {
        send(&mut socket, request).await;
        let error = receive(&mut socket).await;
        assert_eq!(op(&error), "error");
        assert_eq!(header(&error, "es-meta-code"), code);
        assert_eq!(header(&error, "es-meta-req"), req);
        assert_eq!(header(&error, "es-meta-group"), GROUP);
        assert_eq!(header(&error, "es-meta-leader"), own_url);
        assert_eq!(header(&error, "es-meta-voters"), own_url);
    }

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s1"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    let id = Uuid::now_v7().to_string();
    send(&mut socket, publish_document("r1", &id, b"one")).await;
    let mut documents = [receive(&mut socket).await, receive(&mut socket).await];
    documents.sort_by_key(|d| op(d) != "event");
    let event = assert_event(&documents[0], "s1", &id);
    assert!(event.headers.get("es-meta-leader").is_none());
    assert!(event.headers.get("es-meta-voters").is_none());
    assert_eq!(op(&documents[1]), "published");
}

/// One socket carries subscriptions to two groups that the instance holds, and each delivers its
/// own group's live events.
#[tokio::test]
async fn one_socket_subscribes_to_two_groups() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve_with(
        dir.path(),
        &[GROUP, OTHER_GROUP],
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    )
    .await;
    let mut socket = server.connect().await;
    for (sub, group) in [("one", GROUP), ("two", OTHER_GROUP)] {
        subscribe(
            &mut socket,
            &[
                ("es-meta-sub", sub),
                ("es-meta-kind", "events"),
                ("es-meta-consumer", CONSUMER),
                ("es-meta-group", group),
                ("es-meta-topic", "orders"),
            ],
        )
        .await;
    }
    let mut caught_up = Vec::new();
    for _ in 0..2 {
        let document = receive(&mut socket).await;
        assert_eq!(op(&document), "caught-up");
        caught_up.push(header(&document, "es-meta-sub").to_string());
    }
    caught_up.sort();
    assert_eq!(caught_up, ["one", "two"]);

    for (sub, group) in [("two", OTHER_GROUP), ("one", GROUP)] {
        let id = Uuid::now_v7().to_string();
        server.publish_to(group, "orders", &id, "x").await;
        let delivered = receive(&mut socket).await;
        assert_event(&delivered, sub, &id);
        let positions: serde_json::Value =
            serde_json::from_str(header(&delivered, bundle::ES_POSITIONS)).expect("json");
        assert_eq!(
            positions.as_array().expect("array").last().expect("own")["group"],
            group
        );
    }
}

/// A topic created as a projection type in one group does not end an `events` subscription to a
/// topic of the same name in another group on the same connection. A topic subscription in the
/// first group attaches the connection to that group's feed, so the registry write reaches the
/// connection and only the check of each subscription's group keeps it from the other group.
#[tokio::test]
async fn a_registry_write_in_one_group_leaves_another_groups_subscriptions_alone() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve_with(
        dir.path(),
        &[GROUP, OTHER_GROUP],
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    )
    .await;
    let mut socket = server.connect().await;
    for (sub, group, topic) in [("here", GROUP, "orders"), ("s1", OTHER_GROUP, WIDGETS)] {
        subscribe(
            &mut socket,
            &[
                ("es-meta-sub", sub),
                ("es-meta-kind", "events"),
                ("es-meta-consumer", CONSUMER),
                ("es-meta-group", group),
                ("es-meta-topic", topic),
            ],
        )
        .await;
        let caught_up = receive(&mut socket).await;
        assert_eq!(op(&caught_up), "caught-up");
        assert_eq!(header(&caught_up, "es-meta-sub"), sub);
    }

    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let id = Uuid::now_v7().to_string();
    server.publish_to(OTHER_GROUP, WIDGETS, &id, "one").await;
    assert_event(&receive(&mut socket).await, "s1", &id);
}

/// When a group's raft stops, its subscriptions end with `unavailable`.
#[tokio::test]
async fn a_stopped_group_ends_its_subscriptions_with_unavailable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s1"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    server.nodes[0].raft.shutdown().await.expect("shutdown");
    let error = receive(&mut socket).await;
    assert_eq!(op(&error), "error");
    assert_eq!(header(&error, "es-meta-code"), "unavailable");
    assert_eq!(header(&error, "es-meta-sub"), "s1");
}

// --- projection types ---

/// The headers of a `subscribe` to [`WIDGETS`] with id `sub`.
fn widgets_subscription(sub: &str) -> [(&str, &str); 4] {
    [
        ("es-meta-sub", sub),
        ("es-meta-kind", "projections"),
        ("es-meta-group", GROUP),
        ("es-meta-topic", WIDGETS),
    ]
}

/// Asserts that `document` is the `current-rows` that starts the current rows for `sub`.
fn assert_current_rows(document: &Document, sub: &str) {
    assert_eq!(op(document), "current-rows", "{:?}", document.headers);
    assert_eq!(header(document, "es-meta-sub"), sub);
    assert!(document.body.is_empty());
}

/// Asserts that `document` is a projection entry of `kind` for row `id` at `source_index`,
/// sent to `sub`, and returns its body.
fn assert_entry(
    document: &Document,
    sub: &str,
    kind: &str,
    id: &str,
    source_index: u64,
) -> Vec<u8> {
    assert_eq!(op(document), "event", "{:?}", document.headers);
    assert_eq!(header(document, "es-meta-sub"), sub);
    assert_eq!(header(document, bundle::ES_EVENT_KIND), kind);
    assert_eq!(header(document, bundle::ES_TOPIC), WIDGETS);
    assert_eq!(header(document, bundle::ES_ID), id);
    assert_eq!(
        header(document, bundle::ES_SOURCE_INDEX),
        source_index.to_string()
    );
    document.body.to_vec()
}

/// A subscription to a projection type sends `current-rows`, the current rows in `es-id` order,
/// then `caught-up`, then each applied upsert and delete. A write to another topic, and a write
/// that loses the ordering guard, send nothing.
#[tokio::test]
async fn a_projection_subscription_sends_the_current_rows_then_live_writes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(3);
    common::post_applied(
        &server.addr,
        GROUP,
        &[upserted(&ids[1], 1, "b"), upserted(&ids[0], 1, "a")],
    )
    .await;

    let mut socket = server.connect().await;
    subscribe(&mut socket, &widgets_subscription("rows")).await;
    assert_current_rows(&receive(&mut socket).await, "rows");
    let first = receive(&mut socket).await;
    assert_eq!(
        assert_entry(&first, "rows", PROJECTION_ENTRY_UPSERTED, &ids[0], 1),
        b"a"
    );
    assert_eq!(header(&first, bundle::CONTENT_TYPE), "text/plain");
    assert_eq!(
        assert_entry(
            &receive(&mut socket).await,
            "rows",
            PROJECTION_ENTRY_UPSERTED,
            &ids[1],
            1
        ),
        b"b"
    );
    let caught_up = receive(&mut socket).await;
    assert_eq!(op(&caught_up), "caught-up");
    assert_eq!(header(&caught_up, "es-meta-sub"), "rows");

    server
        .publish("orders", &Uuid::now_v7().to_string(), "x")
        .await;
    common::post_applied(&server.addr, GROUP, &[upserted(&ids[0], 1, "stale")]).await;
    common::post_applied(
        &server.addr,
        GROUP,
        &[
            upserted(&ids[0], 2, "a2"),
            deleted(&ids[1], 2),
            upserted(&ids[2], 1, "c"),
        ],
    )
    .await;
    assert_eq!(
        assert_entry(
            &receive(&mut socket).await,
            "rows",
            PROJECTION_ENTRY_UPSERTED,
            &ids[0],
            2
        ),
        b"a2"
    );
    let delete = receive(&mut socket).await;
    assert_eq!(
        assert_entry(&delete, "rows", PROJECTION_ENTRY_DELETED, &ids[1], 2),
        b""
    );
    assert_eq!(header(&delete, bundle::ES_DELETED_BY), DELETED_BY);
    assert_eq!(
        assert_entry(
            &receive(&mut socket).await,
            "rows",
            PROJECTION_ENTRY_UPSERTED,
            &ids[2],
            1
        ),
        b"c"
    );

    send(
        &mut socket,
        document(
            &[("es-meta-op", "unsubscribe"), ("es-meta-sub", "rows")],
            &[],
            b"",
        ),
    )
    .await;
    let end = receive(&mut socket).await;
    assert_eq!(op(&end), "end");
    assert_eq!(header(&end, "es-meta-sub"), "rows");
}

/// A subscription with `es-meta-expiries: true` is told of an expired event of its topic, and of
/// no other topic. A subscription without it is told nothing.
#[tokio::test]
async fn a_subscription_that_asks_hears_of_an_event_that_expires() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let events = |sub: &'static str| {
        vec![
            ("es-meta-sub", sub),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ]
    };

    let mut asking = server.connect().await;
    let mut meta = events("asking");
    meta.push(("es-meta-expiries", "true"));
    subscribe(&mut asking, &meta).await;
    assert_eq!(op(&receive(&mut asking).await), "caught-up");
    let mut silent = server.connect().await;
    subscribe(&mut silent, &events("silent")).await;
    assert_eq!(op(&receive(&mut silent).await), "caught-up");
    // The whole group, with a query that no event here matches.
    let mut wide = server.connect().await;
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("q", r#"(where: {status: "open"})"#)
        .finish();
    let mut meta = events("wide");
    meta.retain(|(name, _)| *name != "es-meta-topic");
    meta.push(("es-meta-expiries", "true"));
    meta.push(("es-meta-query", &query));
    subscribe(&mut wide, &meta).await;
    assert_eq!(op(&receive(&mut wide).await), "caught-up");

    let expiring = Uuid::now_v7().to_string();
    let other = Uuid::now_v7().to_string();
    let mut indexes = Vec::new();
    for (topic, id) in [("other", &other), ("orders", &expiring)] {
        let published = common::publish(
            &server.addr,
            GROUP,
            &[
                (bundle::ES_EVENT_KIND, "test.happened"),
                (bundle::ES_TTL, "PT0.2S"),
                (bundle::ES_ID, id),
                (bundle::ES_TOPIC, topic),
            ],
            "short-lived",
        )
        .await
        .expect("publish");
        assert_eq!(published.outcome(0), "applied", "{published:?}");
        indexes.push(published.index());
    }
    assert_event(&receive(&mut asking).await, "asking", &expiring);
    assert_event(&receive(&mut silent).await, "silent", &expiring);

    // It starts after both events, and its `length` of 1 ends it after one more. The notice must
    // not count as that one.
    let mut bounded = server.connect().await;
    let since = indexes[1].to_string();
    let mut meta = events("bounded");
    meta.push(("es-meta-expiries", "true"));
    meta.push(("es-meta-since", &since));
    meta.push(("es-meta-length", "1"));
    subscribe(&mut bounded, &meta).await;
    assert_eq!(op(&receive(&mut bounded).await), "caught-up");

    tokio::time::sleep(Duration::from_millis(400)).await;
    TtlManager::new(server.nodes[0].clone())
        .run_once()
        .await
        .expect("ttl pass");

    let notice = receive(&mut bounded).await;
    assert_eq!(op(&notice), "event-expired", "{:?}", notice.headers);
    assert_eq!(header(&notice, bundle::ES_ID), expiring);

    let notice = receive(&mut asking).await;
    assert_eq!(op(&notice), "event-expired", "{:?}", notice.headers);
    assert_eq!(header(&notice, "es-meta-sub"), "asking");
    assert_eq!(header(&notice, bundle::ES_ID), expiring);
    assert_eq!(header(&notice, bundle::ES_TOPIC), "orders");
    assert_eq!(header(&notice, "es-meta-log-index"), indexes[1].to_string());
    assert_eq!(header(&notice, "es-meta-part"), "0");

    // `wide` was sent neither event, because its query matches nothing, but it is told that
    // both expired.
    for expired in [&other, &expiring] {
        let notice = receive(&mut wide).await;
        assert_eq!(op(&notice), "event-expired", "{:?}", notice.headers);
        assert_eq!(header(&notice, bundle::ES_ID), expired.as_str());
    }

    // The next document of `asking` and of `silent` is the next event, so neither was sent
    // anything else.
    let next = Uuid::now_v7().to_string();
    server.publish("orders", &next, "kept").await;
    assert_event(&receive(&mut asking).await, "asking", &next);
    assert_event(&receive(&mut silent).await, "silent", &next);
    // The notice did not count against its length.
    assert_event(&receive(&mut bounded).await, "bounded", &next);
    assert_eq!(op(&receive(&mut bounded).await), "end");
}

/// A row that passes its type's TTL is sent as an ordinary delete when a TTL chunk runs, with
/// the row's own `es-source-index` and the TTL time check as `es-deleted-by` (ADR 0018).
#[tokio::test]
async fn a_projection_subscription_hears_of_a_row_that_expires() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type_with_ttl(
        &server.addr,
        GROUP,
        WIDGETS,
        Some(std::time::Duration::from_millis(1)),
    )
    .await;
    let ids = sorted_ids(1);

    let mut socket = server.connect().await;
    subscribe(&mut socket, &widgets_subscription("rows")).await;
    assert_current_rows(&receive(&mut socket).await, "rows");
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    common::post_applied(&server.addr, GROUP, &[upserted(&ids[0], 7, "a")]).await;
    assert_eq!(
        assert_entry(
            &receive(&mut socket).await,
            "rows",
            PROJECTION_ENTRY_UPSERTED,
            &ids[0],
            7
        ),
        b"a"
    );

    // The row expires one millisecond after it was ingested; the chunk's cutoff must pass that.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let proposed = TtlManager::new(server.nodes[0].clone())
        .with_projection_type(WIDGETS)
        .run_once()
        .await
        .expect("ttl pass");
    assert!(proposed >= 1, "the pass proposed no TTL chunk");
    let widgets = ProjectionType::new(WIDGETS).expect("type name");
    // A rejected chunk still counts as proposed, so check the row directly. That fails with a
    // clear message instead of a socket timeout.
    assert_eq!(
        server.nodes[0]
            .read_projection_row(&widgets, &ids[0])
            .await
            .expect("read row"),
        None,
        "the TTL chunk left the row live"
    );

    let delete = receive(&mut socket).await;
    assert_eq!(
        assert_entry(&delete, "rows", PROJECTION_ENTRY_DELETED, &ids[0], 7),
        b""
    );
    assert_eq!(
        header(&delete, bundle::ES_DELETED_BY),
        bundle::ES_TTL_TIME_CHECK
    );
}

/// The current rows leave out the tombstones that deletes leave, whether a row was deleted or
/// the delete named an id with no row.
#[tokio::test]
async fn a_projection_subscription_leaves_tombstones_out_of_the_current_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(4);
    common::post_applied(
        &server.addr,
        GROUP,
        &[
            upserted(&ids[0], 1, "a"),
            upserted(&ids[1], 1, "b"),
            upserted(&ids[2], 1, "c"),
        ],
    )
    .await;
    common::post_applied(
        &server.addr,
        GROUP,
        &[deleted(&ids[1], 2), deleted(&ids[3], 2)],
    )
    .await;

    let mut socket = server.connect().await;
    subscribe(&mut socket, &widgets_subscription("rows")).await;
    assert_current_rows(&receive(&mut socket).await, "rows");
    for (id, body) in [(&ids[0], b"a"), (&ids[2], b"c")] {
        assert_eq!(
            assert_entry(
                &receive(&mut socket).await,
                "rows",
                PROJECTION_ENTRY_UPSERTED,
                id,
                1
            ),
            body
        );
    }
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// A projection type's rows have no log position, so a subscription to one takes no bounds.
#[tokio::test]
async fn a_projection_subscription_takes_no_bounds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let mut socket = server.connect().await;
    for bound in [
        "es-meta-since",
        "es-meta-since-part",
        "es-meta-until",
        "es-meta-length",
        "es-meta-expiries",
    ] {
        let [sub, kind, group, topic] = widgets_subscription("rows");
        subscribe(&mut socket, &[sub, kind, group, topic, (bound, "1")]).await;
        let error = receive(&mut socket).await;
        assert_eq!(op(&error), "error");
        assert_eq!(header(&error, "es-meta-code"), "malformed", "{bound}");
        assert_eq!(header(&error, "es-meta-sub"), "rows");
    }
}

/// More than one page of current rows: one `current-rows`, then each row once, in `es-id`
/// order, and then one `caught-up`. Two full pages and the empty read after them.
#[tokio::test]
async fn a_projection_subscription_sends_every_page_of_current_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(128);
    let parts: Vec<_> = ids.iter().map(|id| upserted(id, 1, "x")).collect();
    common::post_applied(&server.addr, GROUP, &parts).await;

    let mut socket = server.connect().await;
    subscribe(&mut socket, &widgets_subscription("rows")).await;
    assert_current_rows(&receive(&mut socket).await, "rows");
    for id in &ids {
        assert_entry(
            &receive(&mut socket).await,
            "rows",
            PROJECTION_ENTRY_UPSERTED,
            id,
            1,
        );
    }
    let caught_up = receive(&mut socket).await;
    assert_eq!(op(&caught_up), "caught-up", "{:?}", caught_up.headers);
}

/// The registry is a projection type, so a subscription to it sends its rows and then each topic
/// that is declared, here by publishing to a topic that has no row yet.
#[tokio::test]
async fn a_registry_subscription_sends_each_new_topic() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;

    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "topics"),
            ("es-meta-kind", "projections"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", REGISTRY_TYPE),
        ],
    )
    .await;
    assert_current_rows(&receive(&mut socket).await, "topics");
    let registry_row = |document: &Document| {
        assert_eq!(op(document), "event", "{:?}", document.headers);
        assert_eq!(header(document, "es-meta-sub"), "topics");
        assert_eq!(
            header(document, bundle::ES_EVENT_KIND),
            PROJECTION_ENTRY_UPSERTED
        );
        assert_eq!(header(document, bundle::ES_TOPIC), REGISTRY_TYPE);
        header(document, bundle::ES_ID).to_string()
    };
    assert_eq!(registry_row(&receive(&mut socket).await), REGISTRY_TYPE);
    assert_eq!(registry_row(&receive(&mut socket).await), WIDGETS);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    server
        .publish("orders", &Uuid::now_v7().to_string(), "x")
        .await;
    assert_eq!(registry_row(&receive(&mut socket).await), "orders");
}

/// A `subscribe` that reuses the id of an open row subscription ends both with one
/// `sub-in-use` error, and nothing more is sent for that id.
#[tokio::test]
async fn a_reused_row_subscription_id_ends_both() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let mut socket = server.connect().await;
    subscribe(&mut socket, &widgets_subscription("dup")).await;
    assert_current_rows(&receive(&mut socket).await, "dup");
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    subscribe(&mut socket, &widgets_subscription("dup")).await;
    let error = receive(&mut socket).await;
    assert_eq!(header(&error, "es-meta-code"), "sub-in-use");
    assert_eq!(header(&error, "es-meta-sub"), "dup");

    subscribe(&mut socket, &widgets_subscription("probe")).await;
    assert_current_rows(&receive(&mut socket).await, "probe");
    let caught_up = receive(&mut socket).await;
    assert_eq!(op(&caught_up), "caught-up");
    assert_eq!(header(&caught_up, "es-meta-sub"), "probe");
    let id = Uuid::now_v7().to_string();
    common::post_applied(&server.addr, GROUP, &[upserted(&id, 1, "x")]).await;
    assert_entry(
        &receive(&mut socket).await,
        "probe",
        PROJECTION_ENTRY_UPSERTED,
        &id,
        1,
    );
}

/// When a group's raft stops, its row subscriptions end with `unavailable`.
#[tokio::test]
async fn a_stopped_group_ends_its_row_subscriptions_with_unavailable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let mut socket = server.connect().await;
    subscribe(&mut socket, &widgets_subscription("rows")).await;
    assert_current_rows(&receive(&mut socket).await, "rows");
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    server.nodes[0].raft.shutdown().await.expect("shutdown");
    let error = receive(&mut socket).await;
    assert_eq!(op(&error), "error");
    assert_eq!(header(&error, "es-meta-code"), "unavailable");
    assert_eq!(header(&error, "es-meta-sub"), "rows");
}

// --- es-meta-consumer ---

/// Publishes an ack of `acked` from `consumer`, on a connection of its own, and returns its log
/// index.
async fn ack(server: &Server, consumer: &str, acked: &str) -> u64 {
    let id = Uuid::now_v7().to_string();
    let links = format!(r#"{{"acks":"{acked}"}}"#);
    let published = common::publish(
        &server.addr,
        GROUP,
        &[
            (bundle::ES_EVENT_KIND, "ack"),
            (bundle::ES_TTL, "null"),
            (bundle::ES_ID, &id),
            (bundle::ES_TOPIC, "es.acks"),
            (bundle::ES_LINKS, &links),
            (bundle::ES_CONSUMER, consumer),
        ],
        "",
    )
    .await
    .expect("publish");
    assert_eq!(published.outcome(0), "applied", "{published:?}");
    published.index()
}

/// An `events` subscription without `es-meta-consumer`, or with one that is not a UUID, is
/// `malformed`, and the connection stays open. A `projections` subscription does not need one.
#[tokio::test]
async fn an_events_subscribe_needs_a_uuid_consumer() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "none"),
            ("es-meta-kind", "events"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    let error = receive(&mut socket).await;
    assert_error(&error, "malformed", "none");
    let message = String::from_utf8_lossy(&error.body).to_string();
    assert!(message.contains("es-meta-consumer"), "{message}");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "bad"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", "not-a-uuid"),
            ("es-meta-group", GROUP),
        ],
    )
    .await;
    assert_error(&receive(&mut socket).await, "malformed", "bad");

    // An explicit start does not make the consumer optional.
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "since"),
            ("es-meta-kind", "events"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-since", "0"),
        ],
    )
    .await;
    assert_error(&receive(&mut socket).await, "malformed", "since");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "expiries"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-expiries", "yes"),
        ],
    )
    .await;
    assert_error(&receive(&mut socket).await, "malformed", "expiries");

    subscribe(&mut socket, &widgets_subscription("rows")).await;
    assert_current_rows(&receive(&mut socket).await, "rows");
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// A subscription starts after its consumer's position, which an ack sets to the acked event's
/// position. `es-meta-since` overrides it for one subscription without moving it, and a
/// consumer with no position starts at the start of the log.
#[tokio::test]
async fn an_events_subscription_resumes_after_its_consumers_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let consumer = Uuid::now_v7().to_string();
    let mut published = Vec::new();
    for n in 0..3 {
        let id = Uuid::now_v7().to_string();
        let index = server.publish("orders", &id, &format!("{n}")).await;
        published.push((index, id));
    }
    ack(&server, &consumer, &published[1].1).await;

    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "resumed"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", &consumer),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "resumed", &published[2].1);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    let since = published[0].0.to_string();
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "overridden"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", &consumer),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-since", &since),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "overridden", &published[1].1);
    assert_event(&receive(&mut socket).await, "overridden", &published[2].1);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    // The override did not move the stored position.
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "again"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", &consumer),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "again", &published[2].1);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    let fresh = Uuid::now_v7().to_string();
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "fresh"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", &fresh),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    for (_, id) in &published {
        assert_event(&receive(&mut socket).await, "fresh", id);
    }
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// A consumer's position is a group-log position, not a position within a topic: after an ack on
/// `orders`, the same consumer reading `invoices` starts after that ack's event.
#[tokio::test]
async fn a_consumers_position_spans_topics() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let consumer = Uuid::now_v7().to_string();
    let early = Uuid::now_v7().to_string();
    server.publish("invoices", &early, "0").await;
    let acked = Uuid::now_v7().to_string();
    server.publish("orders", &acked, "1").await;
    let late = Uuid::now_v7().to_string();
    server.publish("invoices", &late, "2").await;
    ack(&server, &consumer, &acked).await;

    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "invoices"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", &consumer),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "invoices"),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "invoices", &late);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// A subscribe finds its consumer's position whatever the UUID's case: the row is keyed by the
/// lowercase hyphenated form, and an uppercase `es-meta-consumer` resumes from it.
#[tokio::test]
async fn an_uppercase_consumer_resumes_from_its_lowercase_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let consumer = Uuid::now_v7().to_string();
    let acked = Uuid::now_v7().to_string();
    server.publish("orders", &acked, "0").await;
    let next = Uuid::now_v7().to_string();
    server.publish("orders", &next, "1").await;
    ack(&server, &consumer, &acked).await;

    let mut socket = server.connect().await;
    let upper = consumer.to_ascii_uppercase();
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "upper"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", &upper),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "upper", &next);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// A position partway through an entry resumes partway through it: after an ack of part 1 of a
/// three-part entry, the consumer's next subscription starts at part 2.
#[tokio::test]
async fn a_consumer_resumes_partway_through_an_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let consumer = Uuid::now_v7().to_string();
    let (_, ids) = server.publish_bundle("orders", 3).await;
    ack(&server, &consumer, &ids[1]).await;

    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "resumed"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", &consumer),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "resumed", &ids[2]);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// `es.consumers` reads like any projection type: a consumer's row holds the position of the
/// highest event that it acked, and a nack does not move it.
#[tokio::test]
async fn a_consumers_position_is_readable_as_a_projection_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let consumer = Uuid::now_v7().to_string();
    let url = format!(
        "http://{}/topics/v1/{GROUP}/es.consumers/entry/{consumer}",
        server.addr
    );
    let missing = server.http.get(&url).send().await.expect("get");
    assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);

    let first = Uuid::now_v7().to_string();
    let first_index = server.publish("orders", &first, "one").await;
    let second = Uuid::now_v7().to_string();
    server.publish("orders", &second, "two").await;
    let ack_index = ack(&server, &consumer, &first).await;
    let nack = common::publish(
        &server.addr,
        GROUP,
        &[
            (bundle::ES_EVENT_KIND, "nack"),
            (bundle::ES_TTL, "null"),
            (bundle::ES_ID, &Uuid::now_v7().to_string()),
            (bundle::ES_TOPIC, "es.acks"),
            (bundle::ES_LINKS, &format!(r#"{{"acks":"{second}"}}"#)),
            (bundle::ES_CONSUMER, &consumer),
        ],
        "",
    )
    .await
    .expect("publish");
    assert_eq!(nack.outcome(0), "applied", "{nack:?}");

    let row = server.http.get(&url).send().await.expect("get");
    assert_eq!(row.status(), reqwest::StatusCode::OK);
    assert_eq!(
        row.headers()
            .get(bundle::ES_SOURCE_INDEX)
            .and_then(|value| value.to_str().ok()),
        Some(ack_index.to_string().as_str())
    );
    let body: serde_json::Value = row.json().await.expect("json");
    assert_eq!(body, serde_json::json!({ "index": first_index, "part": 0 }));
}

/// A `projections` subscription to `es.consumers` sends no rows before any ack, then each
/// position that an ack moves, and the stored rows to a later subscription. An `events`
/// subscription to it is `wrong-kind`.
#[tokio::test]
async fn a_projections_subscription_to_es_consumers_hears_each_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let consumers_subscription = |sub| {
        [
            ("es-meta-sub", sub),
            ("es-meta-kind", "projections"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "es.consumers"),
        ]
    };
    let assert_position = |document: &Document, sub: &str, consumer: &str, index: u64| {
        assert_eq!(op(document), "event", "{:?}", document.headers);
        assert_eq!(header(document, "es-meta-sub"), sub);
        assert_eq!(
            header(document, bundle::ES_EVENT_KIND),
            PROJECTION_ENTRY_UPSERTED
        );
        assert_eq!(header(document, bundle::ES_TOPIC), "es.consumers");
        assert_eq!(header(document, bundle::ES_ID), consumer);
        let body: serde_json::Value = serde_json::from_slice(&document.body).expect("json");
        assert_eq!(body, serde_json::json!({ "index": index, "part": 0 }));
    };
    let mut socket = server.connect().await;

    subscribe(&mut socket, &consumers_subscription("before")).await;
    assert_current_rows(&receive(&mut socket).await, "before");
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    let consumer = Uuid::now_v7().to_string();
    let acked = Uuid::now_v7().to_string();
    let acked_index = server.publish("orders", &acked, "one").await;
    ack(&server, &consumer, &acked).await;
    assert_position(
        &receive(&mut socket).await,
        "before",
        &consumer,
        acked_index,
    );

    subscribe(&mut socket, &consumers_subscription("after")).await;
    assert_current_rows(&receive(&mut socket).await, "after");
    assert_position(&receive(&mut socket).await, "after", &consumer, acked_index);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "events"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "es.consumers"),
        ],
    )
    .await;
    assert_error(&receive(&mut socket).await, "wrong-kind", "events");
}

// --- es-meta-kind ---

/// Asserts that `document` is an `error` of `code` about subscription `sub`.
fn assert_error(document: &Document, code: &str, sub: &str) {
    assert_eq!(op(document), "error", "{:?}", document.headers);
    assert_eq!(header(document, "es-meta-code"), code);
    assert_eq!(header(document, "es-meta-sub"), sub);
}

/// A `subscribe` with no `es-meta-kind`, with a value other than `events` or `projections`, with
/// `projections` and no topic, or with `projections` and an unlisted topic that cannot name a
/// projection type, is `malformed`, and the connection stays open.
#[tokio::test]
async fn a_subscribe_without_a_usable_kind_is_malformed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    let cases: [&[(&str, &str)]; 5] = [
        &[("es-meta-group", GROUP), ("es-meta-topic", "orders")],
        &[("es-meta-group", GROUP)],
        &[
            ("es-meta-kind", "rows"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
        &[("es-meta-kind", "projections"), ("es-meta-group", GROUP)],
        &[
            ("es-meta-kind", "projections"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "sqlite_x"),
        ],
    ];
    for case in cases {
        let mut meta = vec![("es-meta-sub", "s1")];
        meta.extend_from_slice(case);
        subscribe(&mut socket, &meta).await;
        assert_error(&receive(&mut socket).await, "malformed", "s1");
    }

    subscribe(&mut socket, &widgets_subscription("probe")).await;
    assert_current_rows(&receive(&mut socket).await, "probe");
    let caught_up = receive(&mut socket).await;
    assert_eq!(op(&caught_up), "caught-up");
    assert_eq!(header(&caught_up, "es-meta-sub"), "probe");
}

/// A `subscribe` whose kind contradicts what the registry already lists is refused with
/// `wrong-kind`, both ways round.
#[tokio::test]
async fn a_subscribe_that_contradicts_a_known_topic_is_wrong_kind() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    server
        .publish("orders", &Uuid::now_v7().to_string(), "x")
        .await;
    let mut socket = server.connect().await;

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "events"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", WIDGETS),
        ],
    )
    .await;
    assert_error(&receive(&mut socket).await, "wrong-kind", "events");

    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "rows"),
            ("es-meta-kind", "projections"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    assert_error(&receive(&mut socket).await, "wrong-kind", "rows");
}

/// A `projections` subscription to a type that does not exist yet sends `current-rows`, no rows
/// and `caught-up` at once, and then the type's writes once the type is created.
#[tokio::test]
async fn a_projections_subscription_before_its_type_exists_sends_its_later_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    subscribe(&mut socket, &widgets_subscription("rows")).await;
    assert_current_rows(&receive(&mut socket).await, "rows");
    let caught_up = receive(&mut socket).await;
    assert_eq!(op(&caught_up), "caught-up");
    assert_eq!(header(&caught_up, "es-meta-sub"), "rows");

    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let id = Uuid::now_v7().to_string();
    common::post_applied(&server.addr, GROUP, &[upserted(&id, 1, "a")]).await;
    assert_eq!(
        assert_entry(
            &receive(&mut socket).await,
            "rows",
            PROJECTION_ENTRY_UPSERTED,
            &id,
            1
        ),
        b"a"
    );
}

/// An `events` subscription ends with `wrong-kind` when its topic is later created as a
/// projection type. The subscription has ended, so its id can be used again.
#[tokio::test]
async fn an_events_subscription_ends_with_wrong_kind_when_its_topic_becomes_a_projection_type() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s1"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", WIDGETS),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    assert_error(&receive(&mut socket).await, "wrong-kind", "s1");

    subscribe(&mut socket, &widgets_subscription("s1")).await;
    assert_current_rows(&receive(&mut socket).await, "s1");
    let caught_up = receive(&mut socket).await;
    assert_eq!(op(&caught_up), "caught-up");
    assert_eq!(header(&caught_up, "es-meta-sub"), "s1");
}

/// An `events` subscription ends with `wrong-kind` when its topic's `topic.created` is lost
/// because the connection fell behind the projection feed. One applied bundle creates the topic
/// as a projection type and then writes more rows than the feed holds, all announced before the
/// idle connection wakes, so the registry write is overwritten and only the lookup that follows
/// the lag can end the subscription. An `events` subscription to a topic that the registry does
/// not list looks its topic up too, finds that its kind holds, and keeps delivering.
#[tokio::test]
async fn an_events_subscription_ends_with_wrong_kind_after_the_feed_lags_past_its_topic_created() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let mut socket = server.connect().await;
    for (sub, topic) in [("s1", "gadgets"), ("s2", "orders")] {
        subscribe(
            &mut socket,
            &[
                ("es-meta-sub", sub),
                ("es-meta-kind", "events"),
                ("es-meta-consumer", CONSUMER),
                ("es-meta-group", GROUP),
                ("es-meta-topic", topic),
            ],
        )
        .await;
        let caught_up = receive(&mut socket).await;
        assert_eq!(op(&caught_up), "caught-up");
        assert_eq!(header(&caught_up, "es-meta-sub"), sub);
    }

    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, TOPIC_CREATED);
    headers.push(bundle::ES_TTL, "null");
    headers.push(bundle::ES_ID, Uuid::now_v7().to_string());
    headers.push(bundle::ES_TOPIC, GROUP);
    headers.push(bundle::CONTENT_TYPE, "application/json");
    let created = serde_json::json!({
        "name": "gadgets",
        "asProjection": true,
        "ttl": null,
        "tombstoneTtl": null,
    });
    let mut parts = vec![Part::new(headers, created.to_string().into_bytes())];
    parts.extend(
        sorted_ids(PROJECTION_FEED_CAPACITY + 64)
            .iter()
            .map(|id| upserted(id, 1, "x")),
    );
    common::post_applied(&server.addr, GROUP, &parts).await;
    assert_error(&receive(&mut socket).await, "wrong-kind", "s1");

    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "one").await;
    assert_event(&receive(&mut socket).await, "s2", &id);
}

/// An `events` subscription to a topic that does not exist yet stays open when the topic is
/// auto-created as an event topic, and when another topic is: the registry writes agree with its
/// kind or are for another topic, so it delivers the event.
#[tokio::test]
async fn an_events_subscription_survives_the_auto_create_of_its_topic() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    // Creates the registry, without which publishing to a topic writes no registry row.
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s1"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    server
        .publish("other", &Uuid::now_v7().to_string(), "noise")
        .await;
    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "one").await;
    assert_event(&receive(&mut socket).await, "s1", &id);
}

/// A `projections` subscription ends with `wrong-kind` when its topic is later created as an
/// event topic, here by publishing an event to it.
#[tokio::test]
async fn a_projections_subscription_ends_with_wrong_kind_when_its_topic_becomes_an_event_topic() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    // Creates the registry, without which publishing to `gadgets` writes no registry row.
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let mut socket = server.connect().await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "rows"),
            ("es-meta-kind", "projections"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "gadgets"),
        ],
    )
    .await;
    assert_current_rows(&receive(&mut socket).await, "rows");
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    server
        .publish("gadgets", &Uuid::now_v7().to_string(), "x")
        .await;
    assert_error(&receive(&mut socket).await, "wrong-kind", "rows");
}

/// A subscriber's copy of a projection type's rows: each row's source index and body, and the
/// held rows that no document has confirmed since the last `current-rows`.
#[derive(Default)]
struct Rows {
    held: BTreeMap<String, (u64, Vec<u8>)>,
    unconfirmed: BTreeSet<String>,
}

/// Applies `document` as the module doc of `ws.rs` tells a client to: in arrival order, skipping
/// an upsert whose source index is lower than the row's, and replacing the copy by mark and sweep
/// from each `current-rows` to the next `caught-up`. A row or a write carries no `es-meta-op`,
/// which [`op`] reads as `event`.
fn apply_entry(rows: &mut Rows, document: &Document) {
    match op(document) {
        "current-rows" => rows.unconfirmed = rows.held.keys().cloned().collect(),
        "caught-up" => {
            for id in std::mem::take(&mut rows.unconfirmed) {
                rows.held.remove(&id);
            }
        }
        "error" | "end" => panic!(
            "subscription ended before the copy was complete: {:?}",
            document.headers
        ),
        "event" => {
            let id = header(document, bundle::ES_ID).to_string();
            let index: u64 = header(document, bundle::ES_SOURCE_INDEX)
                .parse()
                .expect("index");
            rows.unconfirmed.remove(&id);
            if header(document, bundle::ES_EVENT_KIND) == PROJECTION_ENTRY_DELETED {
                rows.held.remove(&id);
            } else if rows.held.get(&id).is_none_or(|(held, _)| *held <= index) {
                rows.held.insert(id, (index, document.body.to_vec()));
            }
        }
        other => panic!("unexpected {other} document: {:?}", document.headers),
    }
}

/// Applies each document of `ops` in order: `current-rows`, `caught-up`, the id of a row to
/// upsert at source index 1, or `-` and the id of a row to delete at source index 2. Returns the
/// ids that the copy holds afterwards.
fn apply_all(rows: &mut Rows, ops: &[&str]) -> Vec<String> {
    for &step in ops {
        let bytes = match (step, step.strip_prefix('-')) {
            ("current-rows" | "caught-up", _) => document(&[("es-meta-op", step)], &[], b""),
            (_, Some(id)) => document(
                &[],
                &[
                    (bundle::ES_ID, id),
                    (bundle::ES_TOPIC, WIDGETS),
                    (bundle::ES_EVENT_KIND, PROJECTION_ENTRY_DELETED),
                    (bundle::ES_SOURCE_INDEX, "2"),
                    (bundle::ES_DELETED_BY, DELETED_BY),
                ],
                b"",
            ),
            (id, None) => document(
                &[],
                &[
                    (bundle::ES_ID, id),
                    (bundle::ES_EVENT_KIND, PROJECTION_ENTRY_UPSERTED),
                    (bundle::ES_SOURCE_INDEX, "1"),
                ],
                b"",
            ),
        };
        apply_entry(rows, &Document::parse(&bytes).expect("document"));
    }
    rows.held.keys().cloned().collect()
}

/// A copy that holds rows a and b, then is sent current rows that hold only a, keeps only a.
#[test]
fn caught_up_drops_the_rows_that_the_current_rows_left_out() {
    let mut rows = Rows::default();
    apply_all(&mut rows, &["a", "b"]);
    assert_eq!(
        apply_all(&mut rows, &["current-rows", "a", "caught-up"]),
        ["a"]
    );
}

/// A second `current-rows` before `caught-up` marks every row again, so b, which only the pass
/// that was cut short confirmed, is dropped.
#[test]
fn a_second_current_rows_marks_every_row_again() {
    let mut rows = Rows::default();
    apply_all(&mut rows, &["a", "b"]);
    assert_eq!(
        apply_all(
            &mut rows,
            &["current-rows", "b", "current-rows", "a", "caught-up"]
        ),
        ["a"]
    );
}

/// A delete during a pass of current rows removes its row, even one that the pass has already
/// confirmed, so the sweep on `caught-up` would keep it.
#[test]
fn a_delete_during_the_current_rows_removes_its_row() {
    let mut rows = Rows::default();
    apply_all(&mut rows, &["a", "b"]);
    assert_eq!(
        apply_all(&mut rows, &["current-rows", "a", "b", "-b", "caught-up"]),
        ["a"]
    );
}

/// Writes made after subscribing reach the subscriber, whether they arrive before or after
/// `caught-up`: to the first row, to the last row of each full page, to the last row, a new row,
/// and a delete. A client that applies each document in arrival order ends with the current
/// state.
///
/// The rows are large, so that the server most likely blocks partway through sending them while
/// the test is not reading, and the writes commit while the current rows are still being sent.
/// That is the case in which the server drops a write to a row still to come; `row_sent`'s unit
/// tests pin the rule itself.
#[tokio::test]
async fn writes_after_subscribing_reach_the_subscriber() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(201);
    let (new, ids) = (&ids[200], &ids[..200]);
    let large = "x".repeat(48 * 1024);
    for chunk in ids.chunks(16) {
        let parts: Vec<_> = chunk.iter().map(|id| upserted(id, 1, &large)).collect();
        common::post_applied(&server.addr, GROUP, &parts).await;
    }

    let mut socket = server.connect().await;
    subscribe(&mut socket, &widgets_subscription("rows")).await;
    let mut rows = Rows::default();
    let current_rows = receive(&mut socket).await;
    assert_current_rows(&current_rows, "rows");
    apply_entry(&mut rows, &current_rows);
    let changed = [0, 63, 127, 199];
    let mut parts: Vec<_> = changed
        .iter()
        .map(|&row| upserted(&ids[row], 2, "changed"))
        .collect();
    parts.push(upserted(new, 1, "new"));
    parts.push(deleted(&ids[100], 2));
    common::post_applied(&server.addr, GROUP, &parts).await;

    let body = |rows: &Rows, id: &String| rows.held.get(id).map(|(_, body)| body.clone());
    let expected = |rows: &Rows| {
        rows.held.len() == 200
            && changed
                .iter()
                .all(|&row| body(rows, &ids[row]).as_deref() == Some(b"changed".as_slice()))
            && body(rows, new).as_deref() == Some(b"new".as_slice())
            && !rows.held.contains_key(&ids[100])
    };
    let mut caught_up = false;
    while !(caught_up && expected(&rows)) {
        let document = receive(&mut socket).await;
        if op(&document) == "caught-up" {
            assert!(!caught_up, "one caught-up");
            caught_up = true;
        }
        apply_entry(&mut rows, &document);
    }
}

/// A read mode changes when a subscription starts reading, not what it delivers. The idle check
/// of a healthy member passes, so the subscription outlives it.
#[tokio::test(flavor = "multi_thread")]
async fn a_linear_subscription_delivers_and_outlives_its_idle_check() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let first = Uuid::now_v7().to_string();
    server.publish("linear", &first, "a").await;
    let mut socket = server.connect().await;
    common::subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "s"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "linear"),
            (bundle::ES_READ_MODE, "linear-catchup"),
            (bundle::ES_READ_IDLE_CHECK, "PT1S"),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "subscribed");
    assert_event(&receive(&mut socket).await, "s", &first);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    tokio::time::sleep(Duration::from_millis(2500)).await;
    let second = Uuid::now_v7().to_string();
    server.publish("linear", &second, "b").await;
    assert_event(&receive(&mut socket).await, "s", &second);
}

/// A subscription in a read mode other than `local` is told that it has opened before anything
/// else, even when it has nothing to deliver. A `local` one is not.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_subscription_with_a_read_mode_is_told_that_it_opened() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    for (sub, mode, expected) in [
        ("events-local", "local", &["caught-up"][..]),
        (
            "events",
            "linear-redirect",
            &["subscribed", "caught-up"][..],
        ),
    ] {
        common::subscribe(
            &mut socket,
            &[
                ("es-meta-sub", sub),
                ("es-meta-kind", "events"),
                ("es-meta-consumer", CONSUMER),
                ("es-meta-group", GROUP),
                ("es-meta-topic", "nothing"),
                (bundle::ES_READ_MODE, mode),
            ],
        )
        .await;
        for expected in expected {
            let document = receive(&mut socket).await;
            assert_eq!(op(&document), *expected, "{:?}", document.headers);
            assert_eq!(document.headers.get("es-meta-sub"), Some(sub));
        }
    }

    common::subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "rows"),
            ("es-meta-kind", "projections"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", common::WIDGETS),
            (bundle::ES_READ_MODE, "linear-catchup"),
        ],
    )
    .await;
    for expected in ["subscribed", "current-rows", "caught-up"] {
        let document = receive(&mut socket).await;
        assert_eq!(op(&document), expected, "{:?}", document.headers);
        assert_eq!(document.headers.get("es-meta-sub"), Some("rows"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subscribe_with_a_bad_read_header_is_malformed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    for (name, value) in [
        (bundle::ES_READ_MODE, "linear"),
        (bundle::ES_READ_IDLE_CHECK, "PT121S"),
        (bundle::ES_READ_CATCHUP_TIMEOUT, "PT0S"),
    ] {
        common::subscribe(
            &mut socket,
            &[
                ("es-meta-sub", "s"),
                ("es-meta-kind", "events"),
                ("es-meta-consumer", CONSUMER),
                ("es-meta-group", GROUP),
                (name, value),
            ],
        )
        .await;
        assert_error(&receive(&mut socket).await, "malformed", "s");
    }
}

/// Publishes one event with an `es-compaction-key` to `orders`.
async fn publish_keyed(server: &Server, id: &str, key: &str, body: &str) {
    let published = common::publish(
        &server.addr,
        GROUP,
        &[
            (bundle::ES_EVENT_KIND, "test.happened"),
            (bundle::ES_TTL, "null"),
            (bundle::ES_ID, id),
            (bundle::ES_TOPIC, "orders"),
            (bundle::ES_COMPACTION_KEY, key),
            (bundle::CONTENT_TYPE, "application/json"),
        ],
        body,
    )
    .await
    .expect("publish");
    assert_eq!(published.outcome(0), "applied", "{published:?}");
}

/// Subscribes to `orders` as `sub`, with the extra `es-meta-` headers `extra`.
async fn subscribe_orders(socket: &mut Socket, sub: &str, extra: &[(&str, &str)]) {
    let mut meta = vec![
        ("es-meta-sub", sub),
        ("es-meta-kind", "events"),
        ("es-meta-consumer", CONSUMER),
        ("es-meta-group", GROUP),
        ("es-meta-topic", "orders"),
    ];
    meta.extend_from_slice(extra);
    subscribe(socket, &meta).await;
}

/// One `orders` event, for a bundle.
fn order_part(id: &str, key: Option<&str>, ttl: &str) -> Part<'static> {
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, "test.happened");
    headers.push(bundle::ES_TTL, ttl.to_string());
    headers.push(bundle::ES_ID, id.to_string());
    headers.push(bundle::ES_TOPIC, "orders");
    if let Some(key) = key {
        headers.push(bundle::ES_COMPACTION_KEY, key.to_string());
    }
    Part::new(headers, b"live".to_vec())
}

fn new_ids(count: usize) -> Vec<String> {
    (0..count).map(|_| Uuid::now_v7().to_string()).collect()
}

/// A compacted history carries the newest event of each key and every event without one, in log
/// order, before `caught-up`. Live events then come in batches. Resubscribing from the first
/// event received, partway through a batch, loses no key.
#[tokio::test]
async fn batched_delivery_drops_superseded_events_and_resumes_without_losing_a_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = new_ids(7);
    publish_keyed(&server, &ids[0], "truck-1", "{}").await;
    publish_keyed(&server, &ids[1], "truck-2", "{}").await;
    server.publish("orders", &ids[2], "no key").await;
    publish_keyed(&server, &ids[3], "truck-1", "{}").await;

    let mut socket = server.connect().await;
    subscribe_orders(&mut socket, "s", &[("es-meta-interval", "PT2S")]).await;
    let first = receive(&mut socket).await;
    assert_event(&first, "s", &ids[1]);
    assert_eq!(header(&first, bundle::ES_COMPACTION_KEY), "truck-2");
    for id in &ids[2..4] {
        assert_event(&receive(&mut socket).await, "s", id);
    }
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    // One bundle, so the three are read together and fall in one batch.
    let parts: Vec<Part> = [(4, "truck-1"), (5, "truck-2"), (6, "truck-1")]
        .into_iter()
        .map(|(n, key)| order_part(&ids[n], Some(key), "null"))
        .collect();
    common::post_applied(&server.addr, GROUP, &parts).await;
    for id in &ids[5..] {
        assert_event(&receive(&mut socket).await, "s", id);
    }

    subscribe_orders(
        &mut socket,
        "again",
        &[
            ("es-meta-interval", "PT2S"),
            ("es-meta-since", header(&first, "es-meta-log-index")),
            ("es-meta-since-part", header(&first, "es-meta-part")),
        ],
    )
    .await;
    for n in [2, 5, 6] {
        assert_event(&receive(&mut socket).await, "again", &ids[n]);
    }
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// `es-meta-history: full` sends the history as it is. `length` counts the events sent, not
/// those that were superseded.
#[tokio::test]
async fn batched_delivery_sends_full_history_and_counts_only_sent_events() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = new_ids(3);
    for id in &ids {
        publish_keyed(&server, id, "truck-1", "{}").await;
    }

    let mut socket = server.connect().await;
    subscribe_orders(
        &mut socket,
        "full",
        &[("es-meta-interval", "PT1S"), ("es-meta-history", "full")],
    )
    .await;
    for id in &ids {
        assert_event(&receive(&mut socket).await, "full", id);
    }
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    subscribe_orders(
        &mut socket,
        "one",
        &[("es-meta-interval", "PT1S"), ("es-meta-length", "1")],
    )
    .await;
    assert_event(&receive(&mut socket).await, "one", &ids[2]);
    assert_eq!(op(&receive(&mut socket).await), "end");
}

/// An event that the query leaves out supersedes nothing.
#[tokio::test]
async fn an_event_that_the_query_leaves_out_supersedes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = new_ids(2);
    publish_keyed(&server, &ids[0], "truck-1", r#"{"status":"open"}"#).await;
    publish_keyed(&server, &ids[1], "truck-1", r#"{"status":"closed"}"#).await;
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("q", r#"(where: {status: "open"})"#)
        .finish();

    let mut socket = server.connect().await;
    subscribe_orders(
        &mut socket,
        "s",
        &[("es-meta-interval", "PT1S"), ("es-meta-query", &query)],
    )
    .await;
    assert_event(&receive(&mut socket).await, "s", &ids[0]);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// An `until` sends the held batch before `end`, long before the interval is over.
#[tokio::test]
async fn until_sends_the_held_batch_before_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    let until = time_from_now(8_000);
    subscribe_orders(
        &mut socket,
        "s",
        &[("es-meta-interval", "PT1H"), ("es-meta-until", &until)],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    let ids = new_ids(2);
    for id in &ids {
        publish_keyed(&server, id, "truck-1", "{}").await;
    }
    assert_event(&receive(&mut socket).await, "s", &ids[1]);
    assert_eq!(op(&receive(&mut socket).await), "end");
}

/// An index `until` sends the held batch before `end`.
#[tokio::test]
async fn an_index_until_sends_the_held_batch_before_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = new_ids(3);
    let index = server.publish("orders", &ids[0], "history").await;

    let mut socket = server.connect().await;
    subscribe_orders(
        &mut socket,
        "s",
        &[
            ("es-meta-interval", "PT1H"),
            ("es-meta-until", &(index + 1).to_string()),
        ],
    )
    .await;
    assert_event(&receive(&mut socket).await, "s", &ids[0]);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    let parts = [
        order_part(&ids[1], Some("truck-1"), "null"),
        order_part(&ids[2], Some("truck-1"), "null"),
    ];
    common::post_applied(&server.addr, GROUP, &parts).await;
    assert_event(&receive(&mut socket).await, "s", &ids[2]);
    assert_eq!(op(&receive(&mut socket).await), "end");
}

/// A load that drops an ordinary subscription with `lagged` does not drop a batching one.
#[tokio::test]
async fn a_batching_subscription_is_not_lagged_by_what_drops_an_ordinary_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve_with(dir.path(), &[GROUP], 8, api::routes::DEFAULT_WS_UNTIL_GRACE).await;
    let mut socket = server.connect().await;
    subscribe_orders(&mut socket, "plain", &[]).await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    subscribe_orders(&mut socket, "batched", &[("es-meta-interval", "PT1S")]).await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    let (_, ids) = server.publish_bundle("orders", 70).await;
    assert_error(&receive(&mut socket).await, "lagged", "plain");
    for id in &ids {
        assert_event(&receive(&mut socket).await, "batched", id);
    }
}

/// A compacted history longer than one page is one batch, and `caught-up` follows its last event,
/// with and without compaction keys.
#[tokio::test]
async fn a_compacted_history_longer_than_a_page_is_one_batch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = new_ids(70);
    // Every other event has the same key, so only the last of those is sent.
    let parts: Vec<Part> = ids
        .iter()
        .enumerate()
        .map(|(n, id)| order_part(id, (n % 2 == 1).then_some("truck-1"), "null"))
        .collect();
    common::post_applied(&server.addr, GROUP, &parts).await;

    let mut socket = server.connect().await;
    subscribe_orders(&mut socket, "s", &[("es-meta-interval", "PT1S")]).await;
    for (n, id) in ids.iter().enumerate() {
        if n % 2 == 0 || n == 69 {
            assert_event(&receive(&mut socket).await, "s", id);
        }
    }
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    let (_, unkeyed) = server.publish_bundle("invoices", 70).await;
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "unkeyed"),
            ("es-meta-kind", "events"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "invoices"),
            ("es-meta-interval", "PT1S"),
        ],
    )
    .await;
    for id in &unkeyed {
        assert_event(&receive(&mut socket).await, "unkeyed", id);
    }
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}

/// The notice of a held event that expires follows the event. Only the notice of a superseded
/// event that comes before every held event goes out without waiting for the batch.
#[tokio::test]
async fn expiry_notices_of_held_and_superseded_events() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    subscribe_orders(
        &mut socket,
        "s",
        &[("es-meta-interval", "PT5S"), ("es-meta-expiries", "true")],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    let ids = new_ids(2);
    let parts = [
        order_part(&ids[0], Some("truck-1"), "PT0.2S"),
        order_part(&ids[1], Some("truck-1"), "PT0.2S"),
    ];
    common::post_applied(&server.addr, GROUP, &parts).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    TtlManager::new(server.nodes[0].clone())
        .run_once()
        .await
        .expect("ttl pass");

    let notice = receive(&mut socket).await;
    assert_eq!(op(&notice), "event-expired", "{:?}", notice.headers);
    assert_eq!(header(&notice, bundle::ES_ID), ids[0]);
    assert_event(&receive(&mut socket).await, "s", &ids[1]);
    let notice = receive(&mut socket).await;
    assert_eq!(op(&notice), "event-expired", "{:?}", notice.headers);
    assert_eq!(header(&notice, bundle::ES_ID), ids[1]);
}

/// A `since` time newer than every stored event sends nothing stored before that time.
#[tokio::test]
async fn a_since_time_ahead_of_every_event_skips_what_comes_before_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = new_ids(3);
    server.publish("orders", &ids[0], "stored").await;

    let mut socket = server.connect().await;
    let since = time_from_now(3_000);
    subscribe_orders(&mut socket, "s", &[("es-meta-since", &since)]).await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
    server.publish("orders", &ids[1], "too early").await;
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    server.publish("orders", &ids[2], "late enough").await;
    assert_event(&receive(&mut socket).await, "s", &ids[2]);
}

/// `es-meta-since` as a time, a duration or `now`, without batching.
#[tokio::test]
async fn since_takes_a_time_a_duration_or_now() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let old = Uuid::now_v7().to_string();
    server.publish("orders", &old, "old").await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let between = time_from_now(0);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let recent = Uuid::now_v7().to_string();
    server.publish("orders", &recent, "recent").await;

    let mut socket = server.connect().await;
    subscribe_orders(&mut socket, "time", &[("es-meta-since", &between)]).await;
    assert_event(&receive(&mut socket).await, "time", &recent);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    subscribe_orders(&mut socket, "duration", &[("es-meta-since", "PT1H")]).await;
    assert_event(&receive(&mut socket).await, "duration", &old);
    assert_event(&receive(&mut socket).await, "duration", &recent);
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    let mut live = server.connect().await;
    subscribe_orders(&mut live, "now", &[("es-meta-since", "now")]).await;
    assert_eq!(op(&receive(&mut live).await), "caught-up");
    let next = Uuid::now_v7().to_string();
    server.publish("orders", &next, "next").await;
    assert_event(&receive(&mut live).await, "now", &next);
}

#[tokio::test]
async fn bad_batching_headers_are_malformed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut socket = server.connect().await;
    for extra in [
        &[("es-meta-interval", "PT0S")][..],
        &[("es-meta-interval", "2")],
        &[("es-meta-history", "some")],
        &[("es-meta-since", "yesterday")],
        &[("es-meta-since", "now"), ("es-meta-since-part", "0")],
    ] {
        subscribe_orders(&mut socket, "bad", extra).await;
        assert_error(&receive(&mut socket).await, "malformed", "bad");
    }
    for name in ["es-meta-interval", "es-meta-history"] {
        let mut meta = widgets_subscription("rows").to_vec();
        meta.push((name, "PT1S"));
        subscribe(&mut socket, &meta).await;
        assert_error(&receive(&mut socket).await, "malformed", "rows");
    }
}
