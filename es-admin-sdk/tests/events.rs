//! The Events tab against a stand-in for an instance's plain-HTTP read routes. Linear mode reads
//! over the WebSocket, which this stand-in does not speak; its paging is covered by the unit
//! tests in `src/events/tests.rs`.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::Path;
use axum::http::header;
use axum::http::Request;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use es_admin_sdk::events;
use es_admin_sdk::AdminUi;
use es_admin_sdk::ResolveError;
use es_admin_sdk::SecurityContext;
use es_admin_sdk::Upstream;
use event_sorcerer_wire as wire;
use http_body_util::BodyExt;
use tower::ServiceExt;

const GROUP: &str = "00000000-0000-7000-8000-000000000001";

fn envelope(id: &str, topic: &str, links: Option<&str>) -> wire::Headers<'static> {
    let mut headers = wire::Headers::new();
    headers.push("es-id", id.to_owned());
    headers.push("es-topic", topic.to_owned());
    headers.push("es-event-kind", "order.placed");
    headers.push("content-type", "application/json");
    if let Some(links) = links {
        headers.push("es-links", links.to_owned());
    }
    headers
}

/// What `GET /topics/v1/{group}/orders/entry/{id}` answers: `root` and `child` exist.
async fn entry(Path((_group, topic, id)): Path<(String, String, String)>) -> Response {
    let (links, body) = match (topic.as_str(), id.as_str()) {
        ("orders", "root") => (None, r#"{"n":1}"#),
        ("orders", "child") => (Some(r#"{"physical":"root"}"#), r#"{"n":2}"#),
        _ => return (StatusCode::NOT_FOUND, "no such entry").into_response(),
    };
    let mut response = Response::new(Body::from(body));
    for (name, value) in envelope(&id, &topic, links).iter() {
        response.headers_mut().append(
            header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.parse().unwrap(),
        );
    }
    response
}

/// What `GET /topics/v1/{group}/orders/entry/root/links[/{key}]` answers: `child` links to
/// `root` under `physical`.
async fn links(Path(path): Path<Vec<String>>) -> Response {
    let (topic, id) = (&path[1], &path[2]);
    if (topic.as_str(), id.as_str()) != ("orders", "root") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut headers = envelope("child", "shipments", Some(r#"{"physical":"root"}"#));
    headers.push(wire::ES_LINK_KEY, wire::percent_encode("physical"));
    let part = wire::Part::new(headers, br#"{"n":2}"#.to_vec());
    let (content_type, body) = wire::encode_mixed(&[part]);
    let mut response = Response::new(Body::from(body));
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, content_type.parse().unwrap());
    response
}

/// The admin UI with the Events tab, reading from a stand-in instance on a free local port.
async fn app() -> Router {
    let stand_in = Router::new()
        .route("/topics/v1/:group/:topic/entry/:id", get(entry))
        .route(
            "/topics/v1/:group/:topic/entry/:id/links/*key",
            get(
                |Path(p): Path<(String, String, String, String)>| async move {
                    links(Path(vec![p.0, p.1, p.2])).await
                },
            ),
        )
        .route(
            "/topics/v1/:group/:topic/entry/:id/links",
            get(|Path(p): Path<(String, String, String)>| async move {
                links(Path(vec![p.0, p.1, p.2])).await
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, stand_in).await.unwrap() });

    let upstream = Upstream::connect(format!("http://{addr}"));
    let resolver =
        Arc::new(|_: &str| Ok::<_, ResolveError>(SecurityContext::from_roles(["admin"])));
    let admin = AdminUi::new(upstream.clone(), resolver)
        .mount(events::view(&upstream))
        .into_router();
    Router::new().nest_service("/admin", admin)
}

async fn get_html(app: Router, uri: &str) -> (StatusCode, String) {
    let request = Request::get(uri)
        .header(header::AUTHORIZATION, "Bearer any")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn the_events_tab_is_in_the_navigation_and_behind_the_check() {
    let app = app().await;
    let (status, html) = get_html(app.clone(), "/admin/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains(r#"hx-get="/admin/events""#), "{html}");

    let response = app
        .oneshot(Request::get("/admin/events").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_point_lookup_renders_the_card_with_its_links() {
    let (status, html) = get_html(
        app().await,
        &format!("/admin/events/card?group={GROUP}&topic=orders&id=child&mode=links&key=audit"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains(r#"data-es-id="child""#), "{html}");
    assert!(html.contains("order.placed"), "{html}");
    assert!(html.contains("&quot;n&quot;: 2"), "{html}");
    assert!(
        html.contains("id=root&amp;mode=links&amp;key=physical"),
        "{html}"
    );
    // An HTTP read carries no log position or provenance.
    assert!(!html.contains("es-provenance"), "{html}");
}

#[tokio::test]
async fn a_missing_entry_offers_another_topic() {
    let (_, html) = get_html(
        app().await,
        &format!("/admin/events/card?group={GROUP}&topic=shipments&id=root"),
    )
    .await;
    assert!(html.contains("No event root in topic"), "{html}");
    assert!(html.contains(r#"name="topic""#), "{html}");
}

#[tokio::test]
async fn reverse_links_come_back_with_the_key_they_matched_under() {
    for key in ["", "&key=physical"] {
        let (_, html) = get_html(
            app().await,
            &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=links&of=root{key}"),
        )
        .await;
        assert!(html.contains(r#"data-es-id="child""#), "{key}: {html}");
        assert!(html.contains("linked under physical"), "{key}: {html}");
        // The linking event is in another topic, and its own children are read from there.
        assert!(html.contains("topic=shipments"), "{key}: {html}");
    }
}

#[tokio::test]
async fn reverse_links_of_an_unknown_event_say_so() {
    let (_, html) = get_html(
        app().await,
        &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=links&of=nope"),
    )
    .await;
    assert!(html.contains("No event nope in topic orders"), "{html}");
}

#[tokio::test]
async fn linear_mode_before_the_socket_is_open_says_so() {
    let (status, html) = get_html(
        app().await,
        &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=linear"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("Cannot read events"), "{html}");
}
