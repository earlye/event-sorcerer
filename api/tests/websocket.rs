//! The client WebSocket, `GET /ws/v1`, driven over a real connection against a single-member
//! group. See `docs/adr/0012-one-multiplexed-websocket-per-client.md`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use api::routes::Groups;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::document::write_document;
use event_sorcerer_sdk::bundle::document::Document;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::{EventSorcererNode, NodeConfig, RaftTimeouts};
use futures::SinkExt;
use futures::StreamExt;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const GROUP: &str = "019f6923-0000-7000-8000-0000000000e1";

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Server {
    addr: String,
    http: reqwest::Client,
    _server: tokio::task::JoinHandle<()>,
}

/// A bootstrapped single-member group serving the full router, on a port the OS picks.
async fn serve(storage_root: &Path) -> Server {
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
        Some(1024 * 1024),
        None,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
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

impl Server {
    async fn connect(&self) -> Socket {
        let (socket, _) = tokio_tungstenite::connect_async(format!("ws://{}/ws/v1", self.addr))
            .await
            .expect("connect");
        socket
    }

    /// Publishes one event over HTTP and returns its log index.
    async fn publish(&self, topic: &str, id: &str, body: &str) -> u64 {
        let response: serde_json::Value = self
            .http
            .post(format!("http://{}/client/{GROUP}/write", self.addr))
            .header(bundle::ES_EVENT_KIND, "test.happened")
            .header(bundle::ES_ID, id)
            .header(bundle::ES_TOPIC, topic)
            .body(body.to_string())
            .send()
            .await
            .expect("write")
            .json()
            .await
            .expect("write response");
        assert_eq!(response["parts"][0]["outcome"], "applied", "{response}");
        response["index"].as_u64().expect("index")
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

async fn subscribe(socket: &mut Socket, meta: &[(&str, &str)]) {
    let mut all = vec![("es-meta-op", "subscribe")];
    all.extend_from_slice(meta);
    send(socket, document(&all, &[], b"")).await;
}

/// The next document the server sends, which must be a binary message.
async fn receive(socket: &mut Socket) -> Document {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(10), socket.next())
            .await
            .expect("a document within 10 s")
            .expect("the connection stays open")
            .expect("a message");
        match message {
            Message::Binary(bytes) => return Document::parse(&bytes).expect("one document"),
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("expected a binary message, got {other:?}"),
        }
    }
}

fn header<'d>(document: &'d Document, name: &str) -> &'d str {
    document
        .headers
        .get(name)
        .unwrap_or_else(|| panic!("no {name} in {:?}", document.headers))
}

/// `es-meta-op`, or `event` for an event document, which has none.
fn op(document: &Document) -> &str {
    document.headers.get("es-meta-op").unwrap_or("event")
}

/// Asserts that `document` is the event `id` delivered to `sub`, and returns it.
fn assert_event<'d>(document: &'d Document, sub: &str, id: &str) -> &'d Document {
    assert_eq!(op(document), "event", "{:?}", document.headers);
    assert_eq!(header(document, "es-meta-sub"), sub);
    assert_eq!(header(document, bundle::ES_ID), id);
    document
}

/// The parts of a `multipart/mixed` body. `bundle::decode` splits only the envelope media type,
/// so the boundary is carried over to that type first.
fn parts_of(content_type: &str, body: &[u8]) -> Vec<Headers<'static>> {
    let boundary = content_type
        .strip_prefix(bundle::MIXED_MEDIA_TYPE)
        .and_then(|rest| rest.strip_prefix("; boundary="))
        .unwrap_or_else(|| panic!("not multipart/mixed: {content_type}"));
    let mut outer = Headers::new();
    outer.push(
        bundle::CONTENT_TYPE,
        format!("{}; boundary={boundary}", bundle::ENVELOPE_MEDIA_TYPE),
    );
    let message = bundle::compose_message(&outer, body);
    bundle::decode(&message)
        .expect("decode the published body")
        .parts
        .into_iter()
        .map(|part| {
            let mut headers = Headers::new();
            for (name, value) in part.headers.iter() {
                headers.push(name.to_string(), value.to_string());
            }
            headers
        })
        .collect()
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
    let parts = parts_of(header(&published, "content-type"), &published.body);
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
        &[("es-meta-sub", "all"), ("es-meta-group", GROUP)],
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
            &[("es-meta-sub", "s1"), ("es-meta-group", &group)],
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
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "caught-up");
}
