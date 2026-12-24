//! The plain-HTTP topic reads, `GET`/`HEAD /topics/v1/{group}/{topic}/entry/{id}` with its
//! `/links` routes, and `GET`/`HEAD /topics/v1/{group}/{topic}`, driven over real HTTP against a
//! single-member group whose events were published through `/ws/v1`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use api::routes::Groups;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::topic::PROJECTION_ENTRY_UPSERTED;
use event_sorcerer_sdk::topic::REGISTRY_TYPE;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::{EventSorcererNode, NodeConfig, RaftTimeouts};
use reqwest::header::HeaderMap;
use reqwest::StatusCode;
use uuid::Uuid;

mod common;

use common::deleted;
use common::sorted_ids;
use common::upserted;
use common::WIDGETS;

const GROUP: &str = "019f6760-0000-7000-8000-0000000000e1";

struct Server {
    addr: String,
    http: reqwest::Client,
    _server: tokio::task::JoinHandle<()>,
}

/// A bootstrapped single-member group serving `app_for(node)`, on a port the OS picks.
async fn serve_with(storage_root: &Path, app_for: impl FnOnce(Groups) -> axum::Router) -> Server {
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
    let app = app_for(Groups::new([node.clone()]));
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
    serve_with(storage_root, |groups| {
        api::routes::router(
            groups,
            api::routes::DEFAULT_RAFT_PREFIX,
            None,
            None,
            api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
            api::routes::DEFAULT_WS_UNTIL_GRACE,
        )
    })
    .await
}

impl Server {
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    /// Publishes one event and returns its log index.
    async fn publish(&self, topic: &str, id: &str, body: &str, extra: &[(&str, &str)]) -> u64 {
        let mut headers = vec![
            (bundle::ES_EVENT_KIND, "test.happened"),
            (bundle::ES_TTL, "null"),
            (bundle::ES_ID, id),
            (bundle::ES_TOPIC, topic),
        ];
        headers.extend_from_slice(extra);
        let published = common::publish(&self.addr, GROUP, &headers, body)
            .await
            .expect("publish");
        assert_eq!(published.outcome(0), "applied", "{published:?}");
        published.index()
    }

    async fn get(&self, path: &str) -> reqwest::Response {
        self.http.get(self.url(path)).send().await.expect("get")
    }

    async fn head(&self, path: &str) -> reqwest::Response {
        self.http.head(self.url(path)).send().await.expect("head")
    }

    /// The `es-id` of each part in the range response at `path`, in order.
    async fn ids_at(&self, path: &str) -> Vec<String> {
        ids_in(self.get(path).await).await
    }
}

/// The `es-*` headers and `content-type` of a response, which is everything the envelope
/// carries in headers. Transport headers such as `date` and `content-length` are left out, and so
/// are the reserved `es-meta-` headers, which are bookkeeping and not envelope.
fn envelope_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    let mut out: Vec<_> = headers
        .iter()
        .filter(|(name, _)| {
            name.as_str().starts_with("es-") && !name.as_str().starts_with("es-meta-")
                || name.as_str() == "content-type"
        })
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                value.to_str().expect("ascii").to_string(),
            )
        })
        .collect();
    out.sort();
    out
}

/// Splits a `multipart/mixed` response into `(headers, body)` per part. `bundle::decode` splits
/// only the envelope media type, so the boundary is carried over to that type first. `decode`
/// refuses a bundle with no parts, which a read can return, so this helper handles that case
/// itself.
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

/// The parts of a successful range response, as `(headers, body)`.
async fn parts_in(response: reqwest::Response) -> Vec<(Headers<'static>, Vec<u8>)> {
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response.headers()["content-type"]
        .to_str()
        .expect("ascii")
        .to_string();
    let body = response.bytes().await.expect("body");
    parts_of(&content_type, &body)
}

/// The `es-id` of each part in a range response, in order.
async fn ids_in(response: reqwest::Response) -> Vec<String> {
    parts_in(response)
        .await
        .into_iter()
        .map(|(headers, _)| headers.get(bundle::ES_ID).expect("es-id").to_string())
        .collect()
}

#[tokio::test]
async fn a_point_lookup_returns_the_event_envelope() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let id = Uuid::now_v7().to_string();
    let links = r#"{"actor":"someone"}"#;
    server
        .publish(
            "orders",
            &id,
            "{\"total\":3}",
            &[
                ("content-type", "application/json"),
                (bundle::ES_LINKS, links),
            ],
        )
        .await;

    let response = server
        .get(&format!("/topics/v1/{GROUP}/orders/entry/{id}"))
        .await;

    assert_eq!(response.status(), StatusCode::OK);
    let headers = response.headers();
    assert_eq!(headers[bundle::ES_ID], id.as_str());
    assert_eq!(headers[bundle::ES_TOPIC], "orders");
    assert_eq!(headers[bundle::ES_EVENT_KIND], "test.happened");
    assert_eq!(headers[bundle::ES_LINKS], links);
    assert_eq!(headers["content-type"], "application/json");
    assert_eq!(&response.bytes().await.expect("body")[..], b"{\"total\":3}");
}

/// A part inside a wrapped bundle can carry any header that Gate 1 accepts. Only the envelope
/// headers come back, on both routes, so a publisher cannot set this server's response headers.
/// An `es-*` name that HTTP rejects is left off the point lookup rather than failing it.
#[tokio::test]
async fn only_envelope_headers_are_returned() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let id = Uuid::now_v7().to_string();
    let mut headers = Headers::new();
    headers.push(bundle::ES_EVENT_KIND, "test.happened");
    headers.push(bundle::ES_TTL, "null");
    headers.push(bundle::ES_ID, id.clone());
    headers.push(bundle::ES_TOPIC, "orders");
    let body = b"a body longer than one byte".to_vec();
    headers.push("content-type", "text/plain");
    // Submit refuses a `content-length` that differs from the body, so this one is right.
    headers.push("content-length", body.len().to_string());
    headers.push("set-cookie", "session=stolen");
    headers.push("x-note", "hello");
    headers.push("x(y)", "z");
    headers.push("es-x(y)", "z");
    let (bundle_type, message) =
        bundle::encode_mixed(&[bundle::Part::new(headers, body.as_slice())]);
    let boundary = bundle_type
        .strip_prefix(bundle::MIXED_MEDIA_TYPE)
        .expect("multipart/mixed");
    let content_type = format!("{}{boundary}", bundle::ENVELOPE_MEDIA_TYPE);
    let published = common::publish(
        &server.addr,
        GROUP,
        &[("content-type", &content_type)],
        message,
    )
    .await
    .expect("publish");
    assert_eq!(published.outcome(0), "applied", "{published:?}");

    let lookup = server
        .get(&format!("/topics/v1/{GROUP}/orders/entry/{id}"))
        .await;
    assert_eq!(lookup.status(), StatusCode::OK);
    for name in ["set-cookie", "x-note"] {
        assert!(lookup.headers().get(name).is_none(), "{name}");
    }
    assert_eq!(lookup.headers()[bundle::ES_ID], id.as_str());
    assert_eq!(lookup.headers()["content-type"], "text/plain");
    assert_eq!(lookup.bytes().await.expect("body").to_vec(), body);

    let parts = parts_in(server.get(&format!("/topics/v1/{GROUP}/orders")).await).await;
    let names: Vec<_> = parts[0]
        .0
        .iter()
        .map(|(name, _)| name.to_string())
        .collect();
    assert_eq!(
        names,
        [
            bundle::ES_EVENT_KIND,
            bundle::ES_TTL,
            bundle::ES_ID,
            bundle::ES_TOPIC,
            "content-type",
            "es-x(y)"
        ]
    );
    assert_eq!(parts[0].1, body);
}

#[tokio::test]
async fn a_point_lookup_misses_with_404() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "x", &[]).await;

    let unknown = format!("/topics/v1/{GROUP}/orders/entry/{}", Uuid::now_v7());

    let never_published = server.get(&unknown).await;
    assert_eq!(never_published.status(), StatusCode::NOT_FOUND);

    // The id exists, but not in the topic the caller addressed.
    let wrong_topic = server
        .get(&format!("/topics/v1/{GROUP}/invoices/entry/{id}"))
        .await;
    assert_eq!(wrong_topic.status(), StatusCode::NOT_FOUND);

    let head = server.head(&unknown).await;
    assert_eq!(head.status(), StatusCode::NOT_FOUND);
}

/// Topic reads are served only under `/topics/v1`; `/events/v1/{group}/{topic}[/{id}]` is a 404.
#[tokio::test]
async fn the_old_events_read_paths_are_gone() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "x", &[]).await;

    for path in [
        format!("/events/v1/{GROUP}/orders"),
        format!("/events/v1/{GROUP}/orders/{id}"),
    ] {
        assert_eq!(
            server.get(&path).await.status(),
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }
}

/// A group this instance does not run is a 404 on both read routes, whether or not the segment is
/// a uuid, and the 404 names the group rather than an event.
#[tokio::test]
async fn a_group_this_instance_does_not_run_is_a_404() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "x", &[]).await;

    for group in [Uuid::now_v7().to_string(), "g".to_string()] {
        for path in [
            format!("/topics/v1/{group}/orders/entry/{id}"),
            format!("/topics/v1/{group}/orders"),
        ] {
            let response = server.get(&path).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
            assert!(
                response
                    .text()
                    .await
                    .unwrap()
                    .contains("does not run group"),
                "{path}"
            );
        }
    }
}

#[tokio::test]
async fn a_point_lookup_head_has_the_get_headers_and_no_body() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let id = Uuid::now_v7().to_string();
    server
        .publish(
            "orders",
            &id,
            "payload",
            &[
                ("content-type", "text/plain"),
                (bundle::ES_LINKS, r#"{"a":"b"}"#),
            ],
        )
        .await;
    let path = format!("/topics/v1/{GROUP}/orders/entry/{id}");

    let get = server.get(&path).await;
    let head = server.head(&path).await;

    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(
        envelope_headers(head.headers()),
        envelope_headers(get.headers())
    );
    assert!(envelope_headers(head.headers()).len() >= 5);
    assert!(head.bytes().await.expect("body").is_empty());
}

#[tokio::test]
async fn a_range_page_honours_since_until_and_length() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;

    // Five events in `orders`, with an event in another topic between each pair, so that the
    // topic's log indexes are not consecutive and the other topic must be filtered out.
    let mut published = Vec::new();
    for n in 0..5 {
        let id = Uuid::now_v7().to_string();
        let index = server
            .publish("orders", &id, &format!("body {n}"), &[])
            .await;
        published.push((index, id));
        server
            .publish("other", &Uuid::now_v7().to_string(), "noise", &[])
            .await;
    }
    let ids = |range: std::ops::Range<usize>| -> Vec<String> {
        published[range].iter().map(|(_, id)| id.clone()).collect()
    };
    let index = |n: usize| published[n].0;
    let page = |query: &str| format!("/topics/v1/{GROUP}/orders{query}");

    // No bounds: the whole topic, in order, with full envelopes.
    let parts = parts_in(server.get(&page("")).await).await;
    assert_eq!(parts.len(), 5);
    assert_eq!(parts[2].0.get(bundle::ES_TOPIC), Some("orders"));
    assert_eq!(parts[2].1, b"body 2");

    // `since` is exclusive: the event at that index is not returned.
    let since = format!("?since={}", index(1));
    assert_eq!(server.ids_at(&page(&since)).await, ids(2..5));
    // An index `until` is inclusive.
    let until = format!("?until={}", index(2));
    assert_eq!(server.ids_at(&page(&until)).await, ids(0..3));
    // `since` and `until` together.
    let both = format!("?since={}&until={}&length=10", index(0), index(3));
    assert_eq!(server.ids_at(&page(&both)).await, ids(1..4));
    // `length` counts delivered events.
    let length = format!("?since={}&length=2", index(0));
    assert_eq!(server.ids_at(&page(&length)).await, ids(1..3));
    // The first bound reached wins, whichever it is.
    let until_first = format!("?until={}&length=4", index(1));
    assert_eq!(server.ids_at(&page(&until_first)).await, ids(0..2));
    let length_first = format!("?until={}&length=1", index(3));
    assert_eq!(server.ids_at(&page(&length_first)).await, ids(0..1));
    // A timestamp `until`, either side of every event.
    let before = page("?until=1970-01-01T00:00:00Z");
    assert_eq!(server.ids_at(&before).await, Vec::<String>::new());
    let after = page("?until=9999-01-01T00:00:00Z");
    assert_eq!(server.ids_at(&after).await, ids(0..5));
}

#[tokio::test]
async fn a_range_head_has_the_get_content_type_and_no_body() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    server
        .publish("orders", &Uuid::now_v7().to_string(), "x", &[])
        .await;

    let head = server.head(&format!("/topics/v1/{GROUP}/orders")).await;

    assert_eq!(head.status(), StatusCode::OK);
    let content_type = head.headers()["content-type"].to_str().unwrap();
    assert!(
        content_type.starts_with("multipart/mixed; boundary="),
        "{content_type}"
    );
    assert!(head.bytes().await.expect("body").is_empty());
}

#[tokio::test]
async fn an_empty_range_is_an_empty_bundle() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let index = server
        .publish("orders", &Uuid::now_v7().to_string(), "x", &[])
        .await;

    // A topic nothing was published to, a range past the end of one that has events, and a
    // zero-length range.
    for path in [
        format!("/topics/v1/{GROUP}/nothing-here"),
        format!("/topics/v1/{GROUP}/orders?since={index}"),
        format!("/topics/v1/{GROUP}/orders?length=0"),
    ] {
        assert_eq!(server.ids_at(&path).await, Vec::<String>::new(), "{path}");
    }
}

#[tokio::test]
async fn a_malformed_bound_is_a_400() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    for query in ["since=-1", "length=many", "until=last-tuesday"] {
        let response = server
            .get(&format!("/topics/v1/{GROUP}/orders?{query}"))
            .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{query}");
    }
}

/// Topics named `entry` and `subscribe` are read like any other topic: a topic's sub-resources
/// have fixed names after the topic segment, so no topic name or event id can take their address.
/// Subscribing is done on the WebSocket at `/ws/v1`, so there is no per-topic subscribe route.
#[tokio::test]
async fn topics_named_like_sub_resources_are_read_like_any_other() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let mut published = Vec::new();
    for (topic, body) in [("subscribe", "x"), ("entry", "y")] {
        let id = Uuid::now_v7().to_string();
        server.publish(topic, &id, body, &[]).await;
        published.push((topic, id, body));
    }

    for topic in ["orders", "subscribe", "entry"] {
        let subscribe = server
            .get(&format!("/topics/v1/{GROUP}/{topic}/subscribe"))
            .await;
        assert_eq!(subscribe.status(), StatusCode::NOT_FOUND, "{topic}");
    }

    for (topic, id, body) in published {
        assert_eq!(
            server.ids_at(&format!("/topics/v1/{GROUP}/{topic}")).await,
            vec![id.clone()],
            "{topic}"
        );
        let lookup = server
            .get(&format!("/topics/v1/{GROUP}/{topic}/entry/{id}"))
            .await;
        assert_eq!(lookup.status(), StatusCode::OK, "{topic}");
        assert_eq!(lookup.text().await.unwrap(), body, "{topic}");
    }
}

/// Publishes an event in `topic` whose `es-links` is `links`, and returns its id.
async fn publish_linking(server: &Server, topic: &str, links: serde_json::Value) -> String {
    let id = Uuid::now_v7().to_string();
    server
        .publish(
            topic,
            &id,
            "linking",
            &[(bundle::ES_LINKS, &links.to_string())],
        )
        .await;
    id
}

/// `(es-id, es-link-key)` for each part of a links response, in order.
async fn links_at(server: &Server, path: &str) -> Vec<(String, String)> {
    parts_in(server.get(path).await)
        .await
        .into_iter()
        .map(|(headers, _)| {
            (
                headers.get(bundle::ES_ID).expect("es-id").to_string(),
                headers
                    .get(bundle::ES_LINK_KEY)
                    .expect("es-link-key")
                    .to_string(),
            )
        })
        .collect()
}

/// Both reverse-link routes return the linking events in position order, each tagged with the
/// key it matched under. A source in another topic still counts, and one source linking under
/// two keys appears once per key.
#[tokio::test]
async fn the_links_routes_return_the_events_that_link_to_an_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let target = Uuid::now_v7().to_string();
    server.publish("orders", &target, "target", &[]).await;
    let other = Uuid::now_v7().to_string();
    server.publish("orders", &other, "other", &[]).await;

    let physical =
        publish_linking(&server, "orders", serde_json::json!({"physical": target})).await;
    publish_linking(&server, "orders", serde_json::json!({"physical": other})).await;
    let both = publish_linking(
        &server,
        "invoices",
        serde_json::json!({"actor": target, "on behalf": target}),
    )
    .await;

    let all = format!("/topics/v1/{GROUP}/orders/entry/{target}/links");
    assert_eq!(
        links_at(&server, &all).await,
        [
            (physical.clone(), "physical".to_string()),
            (both.clone(), "actor".to_string()),
            (both.clone(), "on%20behalf".to_string()),
        ]
    );

    let parts = parts_in(server.get(&all).await).await;
    assert_eq!(parts[0].0.get(bundle::ES_TOPIC), Some("orders"));
    assert_eq!(parts[1].0.get(bundle::ES_TOPIC), Some("invoices"));
    assert_eq!(parts[0].1, b"linking");

    assert_eq!(
        links_at(&server, &format!("{all}/physical")).await,
        [(physical, "physical".to_string())]
    );
    // The key is a path segment, so a key with a space is percent-encoded there too.
    assert_eq!(
        links_at(&server, &format!("{all}/on%20behalf")).await,
        [(both, "on%20behalf".to_string())]
    );
    assert_eq!(
        links_at(&server, &format!("{all}/nobody-uses-this")).await,
        Vec::<(String, String)>::new()
    );
}

/// An entry that nothing links to is an empty bundle. An entry the topic does not hold is a 404
/// on both routes, as it is for the point lookup.
#[tokio::test]
async fn the_links_routes_are_empty_for_an_unlinked_entry_and_404_for_a_missing_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let id = Uuid::now_v7().to_string();
    server.publish("orders", &id, "x", &[]).await;

    for path in [
        format!("/topics/v1/{GROUP}/orders/entry/{id}/links"),
        format!("/topics/v1/{GROUP}/orders/entry/{id}/links/physical"),
    ] {
        assert_eq!(server.ids_at(&path).await, Vec::<String>::new(), "{path}");
    }

    let unknown = Uuid::now_v7();
    for path in [
        format!("/topics/v1/{GROUP}/orders/entry/{unknown}/links"),
        format!("/topics/v1/{GROUP}/orders/entry/{unknown}/links/physical"),
        format!("/topics/v1/{GROUP}/invoices/entry/{id}/links"),
        format!("/topics/v1/{GROUP}/invoices/entry/{id}/links/physical"),
    ] {
        assert_eq!(
            server.get(&path).await.status(),
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }
}

// --- projection types ---

/// A projection type lists its rows in `es-id` order, each shaped like the upsert that wrote
/// it, and pages them with `after` and `length`. A stale write and a delete are reflected, and
/// no projection write appears among the group's events.
#[tokio::test]
async fn a_projection_type_lists_its_rows_in_id_order_and_pages_with_after_and_length() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(4);
    common::post_applied(
        &server.addr,
        GROUP,
        &[
            upserted(&ids[2], 1, "c"),
            upserted(&ids[0], 1, "a"),
            upserted(&ids[1], 1, "b"),
            upserted(&ids[3], 1, "d"),
        ],
    )
    .await;
    common::post_applied(
        &server.addr,
        GROUP,
        &[
            upserted(&ids[0], 2, "a2"),
            upserted(&ids[1], 1, "stale"),
            deleted(&ids[3], 2),
        ],
    )
    .await;

    let parts = parts_in(server.get(&format!("/topics/v1/{GROUP}/{WIDGETS}")).await).await;
    let listed: Vec<_> = parts
        .iter()
        .map(|(headers, body)| {
            (
                headers.get(bundle::ES_ID).expect("es-id").to_string(),
                headers
                    .get(bundle::ES_SOURCE_INDEX)
                    .expect("es-source-index")
                    .to_string(),
                String::from_utf8(body.clone()).expect("utf8"),
            )
        })
        .collect();
    let expected =
        |id: &str, index: &str, body: &str| (id.to_string(), index.to_string(), body.to_string());
    assert_eq!(
        listed,
        vec![
            expected(&ids[0], "2", "a2"),
            expected(&ids[1], "1", "b"),
            expected(&ids[2], "1", "c"),
        ]
    );
    let (headers, _) = &parts[0];
    assert_eq!(headers.get(bundle::ES_TOPIC), Some(WIDGETS));
    assert_eq!(
        headers.get(bundle::ES_EVENT_KIND),
        Some(PROJECTION_ENTRY_UPSERTED)
    );
    assert_eq!(headers.get(bundle::CONTENT_TYPE), Some("text/plain"));

    assert_eq!(
        server
            .ids_at(&format!("/topics/v1/{GROUP}/{WIDGETS}?length=2"))
            .await,
        ids[..2]
    );
    assert_eq!(
        server
            .ids_at(&format!(
                "/topics/v1/{GROUP}/{WIDGETS}?after={}&length=5",
                ids[0]
            ))
            .await,
        ids[1..3]
    );
    assert_eq!(
        server
            .ids_at(&format!("/topics/v1/{GROUP}/{WIDGETS}?after={}", ids[2]))
            .await,
        Vec::<String>::new()
    );

    let events = common::read_group(&server.addr, GROUP)
        .await
        .expect("read the group");
    assert!(
        events.iter().all(|event| event.topic != WIDGETS),
        "a projection write reached the event store"
    );
}

/// The tombstones that deletes leave are not rows to a reader: a collection read leaves them out
/// and pages past them, a point lookup of one is a 404, and a stale upsert after a delete does not
/// bring the row back.
#[tokio::test]
async fn reads_of_a_projection_type_leave_tombstones_out() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(6);
    let parts: Vec<_> = ids[..5].iter().map(|id| upserted(id, 1, "x")).collect();
    common::post_applied(&server.addr, GROUP, &parts).await;
    common::post_applied(
        &server.addr,
        GROUP,
        &[
            deleted(&ids[1], 3),
            deleted(&ids[2], 3),
            deleted(&ids[5], 3),
        ],
    )
    .await;
    common::post_applied(&server.addr, GROUP, &[upserted(&ids[1], 2, "stale")]).await;

    let live = vec![ids[0].clone(), ids[3].clone(), ids[4].clone()];
    assert_eq!(
        server
            .ids_at(&format!("/topics/v1/{GROUP}/{WIDGETS}"))
            .await,
        live
    );
    assert_eq!(
        server
            .ids_at(&format!("/topics/v1/{GROUP}/{WIDGETS}?length=2"))
            .await,
        live[..2]
    );
    assert_eq!(
        server
            .ids_at(&format!(
                "/topics/v1/{GROUP}/{WIDGETS}?after={}&length=1",
                ids[1]
            ))
            .await,
        live[1..2]
    );
    for id in [&ids[1], &ids[2], &ids[5]] {
        let path = format!("/topics/v1/{GROUP}/{WIDGETS}/entry/{id}");
        assert_eq!(
            server.get(&path).await.status(),
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }
}

/// A point lookup of a projection type returns the row as its envelope, or 404 when it is absent
/// or deleted. The id need not be a UUID: the registry's rows use topic names.
#[tokio::test]
async fn a_projection_point_lookup_returns_the_row_or_404() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    let ids = sorted_ids(2);
    common::post_applied(
        &server.addr,
        GROUP,
        &[upserted(&ids[0], 7, "kept"), upserted(&ids[1], 1, "gone")],
    )
    .await;
    common::post_applied(&server.addr, GROUP, &[deleted(&ids[1], 2)]).await;

    let response = server
        .get(&format!("/topics/v1/{GROUP}/{WIDGETS}/entry/{}", ids[0]))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let pair = |name: &str, value: &str| (name.to_string(), value.to_string());
    assert_eq!(
        envelope_headers(response.headers()),
        vec![
            pair("content-type", "text/plain"),
            pair(bundle::ES_EVENT_KIND, PROJECTION_ENTRY_UPSERTED),
            pair(bundle::ES_ID, &ids[0]),
            pair(bundle::ES_SOURCE_INDEX, "7"),
            pair(bundle::ES_TOPIC, WIDGETS),
        ]
    );
    assert_eq!(response.text().await.expect("body"), "kept");

    for missing in [ids[1].clone(), Uuid::now_v7().to_string()] {
        let path = format!("/topics/v1/{GROUP}/{WIDGETS}/entry/{missing}");
        assert_eq!(
            server.get(&path).await.status(),
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }

    let response = server
        .get(&format!(
            "/topics/v1/{GROUP}/{REGISTRY_TYPE}/entry/{WIDGETS}"
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[bundle::ES_ID].to_str().expect("ascii"),
        WIDGETS
    );
    let body: serde_json::Value = response.json().await.expect("json");
    assert_eq!(body["asProjection"], true);
}

/// A projection type's rows have no log position, so `since` and `until` are a 400.
/// `after` is a 400 on an ordinary topic. Unknown parameters are left to the query language.
#[tokio::test]
async fn the_bounds_of_the_other_kind_of_topic_are_a_400() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;
    server
        .publish("orders", &Uuid::now_v7().to_string(), "x", &[])
        .await;

    for path in [
        format!("/topics/v1/{GROUP}/{WIDGETS}?since=1"),
        format!("/topics/v1/{GROUP}/{WIDGETS}?until=1"),
        format!("/topics/v1/{GROUP}/{WIDGETS}?length=many"),
        format!("/topics/v1/{GROUP}/orders?after=x"),
    ] {
        assert_eq!(
            server.get(&path).await.status(),
            StatusCode::BAD_REQUEST,
            "{path}"
        );
    }
}

/// A projection type takes only projection writes, and a projection write needs a projection
/// type.
#[tokio::test]
async fn writes_of_the_wrong_kind_for_their_topic_are_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    common::declare_projection_type(&server.addr, GROUP, WIDGETS).await;

    let mut ordinary = Headers::new();
    ordinary.push(bundle::ES_EVENT_KIND, "test.happened");
    ordinary.push(bundle::ES_TTL, "null");
    ordinary.push(bundle::ES_ID, Uuid::now_v7().to_string());
    ordinary.push(bundle::ES_TOPIC, WIDGETS);
    let id = Uuid::now_v7().to_string();
    for part in [
        Part::new(ordinary, b"x".to_vec()),
        common::projection_entry(PROJECTION_ENTRY_UPSERTED, "orders", &id, 1, "x"),
    ] {
        let published = common::post_bundle(&server.addr, GROUP, &[part]).await;
        assert_eq!(published.outcome(0), "rejected", "{published:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_single_member_answers_every_read_mode() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let id = Uuid::now_v7().to_string();
    server.publish("modes", &id, "a", &[]).await;
    let range = format!("/topics/v1/{GROUP}/modes");
    let entry = format!("{range}/entry/{id}");
    let links = format!("{entry}/links");

    for mode in [
        "local",
        "near-linear-redirect",
        "linear-redirect",
        "linear-catchup",
    ] {
        for path in [&range, &entry, &links] {
            let response = server
                .http
                .get(server.url(path))
                .header(bundle::ES_READ_MODE, mode)
                .send()
                .await
                .expect("get");
            assert_eq!(response.status(), StatusCode::OK, "{mode} {path}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_read_header_is_a_400() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    for (name, value) in [
        (bundle::ES_READ_MODE, "linear"),
        (bundle::ES_READ_IDLE_CHECK, "PT121S"),
        (bundle::ES_READ_CATCHUP_TIMEOUT, "PT0S"),
    ] {
        let response = server
            .http
            .get(server.url(&format!("/topics/v1/{GROUP}/modes")))
            .header(name, value)
            .send()
            .await
            .expect("get");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{name}");
        assert!(response.text().await.expect("body").starts_with(name));
    }
}
