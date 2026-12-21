//! Filtering and selecting entries with the default query language (`q` and `gql`), on the topic
//! reads over HTTP and on a WebSocket `subscribe` (`es-meta-query`), driven against a
//! single-member group. See `api::query`.

#![cfg(feature = "query-graphql")]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use api::routes::Groups;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::document::Document;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::{EventSorcererNode, NodeConfig, RaftTimeouts};
use reqwest::StatusCode;
use uuid::Uuid;

mod common;

use common::deleted;
use common::op;
use common::receive;
use common::sorted_ids;
use common::subscribe;
use common::upserted;
use common::CONSUMER;
use common::WIDGETS;

const GROUP: &str = "019f6760-0000-7000-8000-0000000000f1";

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
    let app = api::routes::router_with_query_language(
        Groups::new([node.clone()]),
        api::routes::DEFAULT_RAFT_PREFIX,
        None,
        None,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
        api::query::default_query_language(),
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

/// What a read returned: its status, its parts as `(headers, body)`, and its decoded
/// `es-query-warning` headers.
struct Read {
    status: StatusCode,
    parts: Vec<(Headers<'static>, Vec<u8>)>,
    warnings: Vec<String>,
    text: String,
}

impl Read {
    fn ids(&self) -> Vec<String> {
        self.parts
            .iter()
            .map(|(headers, _)| headers.get(bundle::ES_ID).expect("es-id").to_string())
            .collect()
    }

    fn bodies(&self) -> Vec<String> {
        self.parts
            .iter()
            .map(|(_, body)| String::from_utf8(body.clone()).expect("utf8"))
            .collect()
    }
}

fn decoded_warnings(response: &reqwest::Response) -> Vec<String> {
    response
        .headers()
        .get_all("es-query-warning")
        .iter()
        .map(|value| {
            bundle::percent_decode(value.to_str().expect("ascii")).expect("percent-encoded")
        })
        .collect()
}

/// Splits a `multipart/mixed` body into `(headers, body)` per part; see `topics_read.rs`.
fn parts_of(content_type: &str, body: &[u8]) -> Vec<(Headers<'static>, Vec<u8>)> {
    let boundary = content_type
        .strip_prefix(bundle::MIXED_MEDIA_TYPE)
        .and_then(|rest| rest.strip_prefix("; boundary="))
        .unwrap_or_else(|| panic!("not multipart/mixed: {content_type}"));
    if body == format!("--{boundary}--\r\n").as_bytes() {
        return Vec::new();
    }
    let mut outer = Headers::new();
    outer.push(
        bundle::CONTENT_TYPE,
        format!("{}; boundary={boundary}", bundle::ENVELOPE_MEDIA_TYPE),
    );
    let message = bundle::compose_message(&outer, body);
    bundle::decode(&message)
        .expect("decode the response")
        .parts
        .into_iter()
        .map(|part| {
            let mut headers = Headers::new();
            for (name, value) in part.headers.iter() {
                headers.push(name.to_string(), value.to_string());
            }
            (headers, part.body.into_owned())
        })
        .collect()
}

impl Server {
    /// `GET path` with the query parameters `params`, read as a collection.
    async fn read(&self, path: &str, params: &[(&str, &str)]) -> Read {
        let response = self
            .http
            .get(format!("http://{}{path}", self.addr))
            .query(params)
            .send()
            .await
            .expect("get");
        let status = response.status();
        let warnings = decoded_warnings(&response);
        let content_type = response
            .headers()
            .get("content-type")
            .map(|value| value.to_str().expect("ascii").to_string())
            .unwrap_or_default();
        let body = response.bytes().await.expect("body");
        if status != StatusCode::OK {
            return Read {
                status,
                parts: Vec::new(),
                warnings,
                text: String::from_utf8_lossy(&body).into_owned(),
            };
        }
        Read {
            status,
            parts: parts_of(&content_type, &body),
            warnings,
            text: String::new(),
        }
    }

    /// Publishes one event to `topic` and returns its log index.
    async fn publish(&self, topic: &str, id: &str, body: &str) -> u64 {
        let published = common::publish(
            &self.addr,
            GROUP,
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
}

fn widgets_path() -> String {
    format!("/topics/v1/{GROUP}/{WIDGETS}")
}

/// A projection type with three rows: two open, one closed.
async fn widgets(server: &Server) -> Vec<String> {
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(3);
    common::post_applied(
        &server.addr,
        GROUP,
        &[
            upserted(&ids[0], 1, r#"{"status":"open","name":"a","n":1}"#),
            upserted(&ids[1], 1, r#"{"status":"closed","name":"b","n":2}"#),
            upserted(&ids[2], 1, r#"{"status":"open","name":"c","n":3}"#),
        ],
    )
    .await;
    ids
}

const OPEN_NAME: &str = r#"(where: {status: "open"}) { name }"#;

/// A collection read keeps the rows that match and replaces each body with the selection.
#[tokio::test]
async fn a_collection_read_filters_and_selects() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = widgets(&server).await;

    let read = server.read(&widgets_path(), &[("q", OPEN_NAME)]).await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.text);
    assert_eq!(read.ids(), [ids[0].clone(), ids[2].clone()]);
    assert_eq!(read.bodies(), [r#"{"name":"a"}"#, r#"{"name":"c"}"#]);
    let (headers, _) = &read.parts[0];
    assert_eq!(headers.get(bundle::CONTENT_TYPE), Some("application/json"));
    assert_eq!(headers.get(bundle::ES_SOURCE_INDEX), Some("1"));
    assert!(read.warnings.is_empty());

    // The filter alone leaves each body as stored.
    let read = server
        .read(&widgets_path(), &[("q", r#"(where: {status: "closed"})"#)])
        .await;
    assert_eq!(read.ids(), [ids[1].clone()]);
    assert_eq!(
        read.bodies(),
        [r#"{"status":"closed","name":"b","n":2}"#.to_string()]
    );
    assert_eq!(
        read.parts[0].0.get(bundle::CONTENT_TYPE),
        Some("text/plain")
    );

    // A selection alone keeps every row.
    let read = server.read(&widgets_path(), &[("q", "{ n }")]).await;
    assert_eq!(read.ids(), ids);

    // `gql` is the same query as a full document.
    let read = server
        .read(
            &widgets_path(),
            &[("gql", r#"{ entries(where: {status: "open"}) { name } }"#)],
        )
        .await;
    assert_eq!(read.ids(), [ids[0].clone(), ids[2].clone()]);
}

/// A query can use the entry's headers, under their hyphen-free names.
#[tokio::test]
async fn a_query_reads_headers_by_their_underscore_names() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = widgets(&server).await;

    let query = format!(r#"(where: {{es_id: "{}"}}) {{ name es_topic }}"#, ids[1]);
    let read = server.read(&widgets_path(), &[("q", &query)]).await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.text);
    assert_eq!(read.ids(), [ids[1].clone()]);
    assert_eq!(
        read.bodies(),
        [r#"{"es_topic":"widgets","name":"b"}"#.to_string()]
    );
}

/// An event topic's collection read filters its events the same way.
#[tokio::test]
async fn an_event_range_is_filtered_too() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = sorted_ids(3);
    server
        .publish("orders", &ids[0], r#"{"status":"open"}"#)
        .await;
    server
        .publish("orders", &ids[1], r#"{"status":"closed"}"#)
        .await;
    server
        .publish("orders", &ids[2], r#"{"status":"open"}"#)
        .await;

    let path = format!("/topics/v1/{GROUP}/orders");
    let read = server
        .read(&path, &[("q", r#"(where: {status: "open"}) { status }"#)])
        .await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.text);
    assert_eq!(read.ids(), [ids[0].clone(), ids[2].clone()]);
    assert_eq!(read.bodies(), [r#"{"status":"open"}"#; 2]);
}

/// A point lookup of an event takes a selection, and refuses a filter.
#[tokio::test]
async fn an_event_point_lookup_takes_a_selection_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let id = sorted_ids(1).remove(0);
    server
        .publish("orders", &id, r#"{"status":"open","n":1}"#)
        .await;
    let path = format!("/topics/v1/{GROUP}/orders/entry/{id}");

    let response = server
        .http
        .get(format!("http://{}{path}", server.addr))
        .query(&[("q", "{ status }")])
        .send()
        .await
        .expect("get");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(response.headers()["es-id"], id.as_str());
    assert_eq!(response.text().await.expect("body"), r#"{"status":"open"}"#);

    let read = server
        .read(&path, &[("q", r#"(where: {status: "open"})"#)])
        .await;
    assert_eq!(read.status, StatusCode::BAD_REQUEST);
}

/// The API's own parameters keep working beside a query, and a parameter that nothing owns is
/// ignored rather than refused.
#[tokio::test]
async fn reserved_and_unknown_parameters_do_not_disturb_a_query() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = widgets(&server).await;

    let read = server
        .read(
            &widgets_path(),
            &[("q", OPEN_NAME), ("after", &ids[0]), ("whatever", "1")],
        )
        .await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.text);
    assert_eq!(read.ids(), [ids[2].clone()]);

    // The API still checks its own parameters.
    let read = server.read(&widgets_path(), &[("length", "lots")]).await;
    assert_eq!(read.status, StatusCode::BAD_REQUEST);
}

/// A bad query is a 400 whatever the entries hold, and says why.
#[tokio::test]
async fn a_bad_query_is_a_400() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    widgets(&server).await;

    for params in [
        vec![("q", "(where: {a: {_bogus: 1}})")],
        vec![("q", "(where: ")],
        vec![("gql", "not graphql")],
        vec![("q", "{ id }"), ("gql", "{ entries { id } }")],
    ] {
        let read = server.read(&widgets_path(), &params).await;
        assert_eq!(read.status, StatusCode::BAD_REQUEST, "{params:?}");
        assert!(read.text.starts_with("bad query: "), "{}", read.text);
    }
    // The point lookup refuses a bad query too, even for an entry that does not exist.
    let read = server
        .read(
            &format!("{}/entry/{}", widgets_path(), Uuid::now_v7()),
            &[("q", "(where: ")],
        )
        .await;
    assert_eq!(read.status, StatusCode::BAD_REQUEST);
}

/// A comparison with the wrong type does not match, and the response carries a warning.
#[tokio::test]
async fn a_type_mismatch_is_an_es_query_warning_header() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(2);
    common::post_applied(
        &server.addr,
        GROUP,
        &[
            upserted(&ids[0], 1, r#"{"n":"three"}"#),
            upserted(&ids[1], 1, r#"{"n":3}"#),
        ],
    )
    .await;

    let read = server
        .read(&widgets_path(), &[("q", "(where: {n: {_gt: 2}})")])
        .await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.text);
    assert_eq!(read.ids(), [ids[1].clone()]);
    assert_eq!(read.warnings.len(), 1, "{:?}", read.warnings);
    assert!(read.warnings[0].starts_with("n: "), "{:?}", read.warnings);
}

/// Two keys that map to one query name are both hidden from the query, with a warning.
#[tokio::test]
async fn colliding_names_are_hidden_and_warned_about() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let id = Uuid::now_v7().to_string();
    // The body field `es_id` maps to the same name as the header `es-id`.
    common::post_applied(
        &server.addr,
        GROUP,
        &[upserted(&id, 1, r#"{"es_id":"shadow","status":"open"}"#)],
    )
    .await;

    let read = server
        .read(
            &widgets_path(),
            &[("q", r#"(where: {es_id: "shadow"}) { status }"#)],
        )
        .await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.text);
    assert!(read.ids().is_empty(), "the query must not read either key");
    assert_eq!(read.warnings.len(), 1, "{:?}", read.warnings);
    assert!(
        read.warnings[0].contains("`es-id`") && read.warnings[0].contains("`es_id`"),
        "{:?}",
        read.warnings
    );
}

/// A point lookup applies a selection, and refuses a filter.
#[tokio::test]
async fn a_point_lookup_takes_a_selection_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = widgets(&server).await;
    let path = format!("{}/entry/{}", widgets_path(), ids[0]);

    let response = server
        .http
        .get(format!("http://{}{path}", server.addr))
        .query(&[("q", "{ name n }")])
        .send()
        .await
        .expect("get");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(response.headers()["es-id"], ids[0].as_str());
    assert_eq!(
        response.text().await.expect("body"),
        r#"{"n":1,"name":"a"}"#
    );

    let read = server
        .read(&path, &[("q", r#"(where: {status: "open"})"#)])
        .await;
    assert_eq!(read.status, StatusCode::BAD_REQUEST);
    assert!(read.text.contains("selection only"), "{}", read.text);

    // Without a query the entry is returned as stored.
    let response = server
        .http
        .get(format!("http://{}{path}", server.addr))
        .send()
        .await
        .expect("get");
    assert_eq!(response.headers()["content-type"], "text/plain");
}

// --- WebSocket ---

/// The raw query string that a `subscribe` carries for the default language's `q`.
fn query_header(q: &str) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .append_pair("q", q)
        .finish()
}

fn header<'d>(document: &'d Document, name: &str) -> &'d str {
    document
        .headers
        .get(name)
        .unwrap_or_else(|| panic!("no {name} in {:?}", document.headers))
}

fn kind_and_id(document: &Document) -> (String, String) {
    assert_eq!(op(document), "event", "{:?}", document.headers);
    (
        header(document, bundle::ES_EVENT_KIND).to_string(),
        header(document, bundle::ES_ID).to_string(),
    )
}

/// A filtered projection subscription sends the matching current rows, then compares each write
/// to the row that the subscriber has: an upsert while the new row matches, `left-view` when the
/// row stops matching, and a delete only for a row that matched.
#[tokio::test]
async fn a_projection_subscription_with_a_filter_sends_upserts_left_views_and_deletes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(4);
    common::post_applied(
        &server.addr,
        GROUP,
        &[
            upserted(&ids[0], 1, r#"{"status":"open","name":"a"}"#),
            upserted(&ids[1], 1, r#"{"status":"closed","name":"b"}"#),
        ],
    )
    .await;

    let mut socket = common::connect(&server.addr).await;
    let query = query_header(OPEN_NAME);
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "rows"),
            ("es-meta-kind", "projections"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", WIDGETS),
            ("es-meta-query", &query),
        ],
    )
    .await;
    assert_eq!(op(&receive(&mut socket).await), "current-rows");
    let first = receive(&mut socket).await;
    assert_eq!(
        kind_and_id(&first),
        ("projection-entry.upserted".to_string(), ids[0].clone())
    );
    assert_eq!(first.body.as_ref(), br#"{"name":"a"}"#);
    assert_eq!(header(&first, "content-type"), "application/json");
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    let upserted_row = |id: &str, index: u64, status: &str| {
        upserted(id, index, &format!(r#"{{"status":"{status}","name":"n"}}"#))
    };
    // b enters the view; a leaves it; then a is closed again and b is deleted.
    common::post_applied(&server.addr, GROUP, &[upserted_row(&ids[1], 2, "open")]).await;
    common::post_applied(&server.addr, GROUP, &[upserted_row(&ids[0], 2, "closed")]).await;
    common::post_applied(&server.addr, GROUP, &[upserted_row(&ids[0], 3, "closed")]).await;
    common::post_applied(&server.addr, GROUP, &[deleted(&ids[0], 4)]).await;
    common::post_applied(&server.addr, GROUP, &[deleted(&ids[1], 3)]).await;
    // A row that never matched, deleted, then a matching row as the last word.
    common::post_applied(&server.addr, GROUP, &[upserted_row(&ids[2], 1, "closed")]).await;
    common::post_applied(&server.addr, GROUP, &[deleted(&ids[2], 2)]).await;
    common::post_applied(&server.addr, GROUP, &[upserted_row(&ids[3], 1, "open")]).await;

    let mut seen = Vec::new();
    for _ in 0..4 {
        seen.push(kind_and_id(&receive(&mut socket).await));
    }
    assert_eq!(
        seen,
        [
            ("projection-entry.upserted".to_string(), ids[1].clone()),
            ("projection-entry.left-view".to_string(), ids[0].clone()),
            ("projection-entry.deleted".to_string(), ids[1].clone()),
            ("projection-entry.upserted".to_string(), ids[3].clone()),
        ]
    );
}

/// A filtered events subscription sends the matching events, history and live, with the
/// selection applied, and skips the rest without ending or miscounting `length`.
#[tokio::test]
async fn an_events_subscription_with_a_query_filters_and_selects() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let ids = sorted_ids(6);
    server
        .publish("orders", &ids[0], r#"{"status":"closed"}"#)
        .await;
    server
        .publish("orders", &ids[1], r#"{"status":"open","n":"x"}"#)
        .await;
    server
        .publish("orders", &ids[2], r#"{"status":"open"}"#)
        .await;

    let mut socket = common::connect(&server.addr).await;
    let query = query_header(r#"(where: {_or: [{n: {_gt: 2}}, {status: "open"}]}) { status }"#);
    subscribe(
        &mut socket,
        &[
            ("es-meta-sub", "ev"),
            ("es-meta-kind", "events"),
            ("es-meta-group", GROUP),
            ("es-meta-topic", "orders"),
            ("es-meta-consumer", CONSUMER),
            ("es-meta-length", "3"),
            ("es-meta-query", &query),
        ],
    )
    .await;

    let second = receive(&mut socket).await;
    assert_eq!(header(&second, bundle::ES_ID), ids[1]);
    assert_eq!(second.body.as_ref(), br#"{"status":"open"}"#);
    assert_eq!(header(&second, "content-type"), "application/json");
    // The comparison of the string `n` with a number was a warning, and the event still
    // matched through the other branch.
    assert!(
        second.headers.contains(bundle::ES_QUERY_WARNING),
        "{:?}",
        second.headers
    );
    let third = receive(&mut socket).await;
    assert_eq!(header(&third, bundle::ES_ID), ids[2]);
    assert!(!third.headers.contains(bundle::ES_QUERY_WARNING));
    assert_eq!(op(&receive(&mut socket).await), "caught-up");

    // Live: the closed event is skipped, the open one is the third delivery, which ends the
    // subscription at `length`.
    server
        .publish("orders", &ids[3], r#"{"status":"closed"}"#)
        .await;
    server
        .publish("orders", &ids[4], r#"{"status":"open"}"#)
        .await;
    let live = receive(&mut socket).await;
    assert_eq!(header(&live, bundle::ES_ID), ids[4]);
    assert_eq!(op(&receive(&mut socket).await), "end");
}

/// A query that the language refuses is an `error` of code `rejected` for that subscription.
#[tokio::test]
async fn a_bad_query_on_subscribe_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;

    let mut socket = common::connect(&server.addr).await;
    let query = query_header("(where: {a: {_bogus: 1}})");
    for (sub, kind, topic) in [("e", "events", "orders"), ("p", "projections", WIDGETS)] {
        subscribe(
            &mut socket,
            &[
                ("es-meta-sub", sub),
                ("es-meta-kind", kind),
                ("es-meta-group", GROUP),
                ("es-meta-topic", topic),
                ("es-meta-consumer", CONSUMER),
                ("es-meta-query", &query),
            ],
        )
        .await;
        let error = receive(&mut socket).await;
        assert_eq!(op(&error), "error", "{:?}", error.headers);
        assert_eq!(header(&error, "es-meta-code"), "rejected");
        assert_eq!(header(&error, "es-meta-sub"), sub);
        assert!(
            String::from_utf8_lossy(&error.body).starts_with("bad query: "),
            "{:?}",
            error.body
        );
    }
}
