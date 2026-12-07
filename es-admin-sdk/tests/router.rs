use std::sync::Arc;

use axum::body::Body;
use axum::http::header;
use axum::http::Request;
use axum::http::StatusCode;
use axum::response::Response;
use axum::Router;
use std::time::Duration;

use es_admin_sdk::AdminUi;
use es_admin_sdk::Fragments;
use es_admin_sdk::ResolveError;
use es_admin_sdk::SecurityContext;
use es_admin_sdk::TokenResolver;
use es_admin_sdk::Upstream;
use es_admin_sdk::View;
use es_admin_sdk::STATUS_TARGET_ID;
use es_admin_sdk::VIEW_TARGET_ID;
use futures::StreamExt;
use http_body_util::BodyExt;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tower::ServiceExt;

/// `admin-token` is an admin, `viewer-token` is not, and every other token is unknown.
fn resolve(token: &str) -> Result<SecurityContext, ResolveError> {
    match token {
        "admin-token" => Ok(SecurityContext::from_roles(["admin", "viewer"])),
        "viewer-token" => Ok(SecurityContext::from_roles(["viewer"])),
        _ => Err(ResolveError::UnknownToken),
    }
}

/// The admin UI mounted at `/admin`, with one view at `/admin/events`, and its [`Fragments`]
/// handle. Nothing listens on the upstream port, so the upstream stays unconnected.
fn app_with(resolver: Arc<dyn TokenResolver>) -> (Router, Fragments) {
    let admin = AdminUi::new(Upstream::connect("http://127.0.0.1:1"), resolver);
    let fragments = admin.fragments().clone();
    let events = Router::new().route(
        "/",
        axum::routing::get(
            |axum::Extension(context): axum::Extension<SecurityContext>| async move {
                context.roles().collect::<Vec<_>>().join(",")
            },
        ),
    );
    let router = admin
        .mount(View::new("Events", "events", events))
        .into_router();
    (Router::new().nest_service("/admin", router), fragments)
}

fn app() -> Router {
    app_with(Arc::new(resolve)).0
}

async fn get(uri: &str, headers: &[(header::HeaderName, &str)]) -> Response {
    get_from(app(), uri, headers).await
}

async fn get_from(app: Router, uri: &str, headers: &[(header::HeaderName, &str)]) -> Response {
    let mut request = Request::get(uri);
    for (name, value) in headers {
        request = request.header(name, *value);
    }
    app.oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn body(response: Response) -> String {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn no_token_is_unauthorized() {
    let response = get("/admin/", &[]).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
}

#[tokio::test]
async fn an_unknown_token_is_unauthorized() {
    let response = get("/admin/", &[(header::AUTHORIZATION, "Bearer nobody")]).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_token_that_is_not_bearer_is_unauthorized() {
    let response = get("/admin/", &[(header::AUTHORIZATION, "Basic YWRtaW4=")]).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_token_without_the_admin_role_is_forbidden() {
    let response = get("/admin/", &[(header::AUTHORIZATION, "Bearer viewer-token")]).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn the_live_socket_is_behind_the_same_check() {
    let response = get("/admin/ws/v1", &[]).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = get(
        "/admin/ws/v1",
        &[(header::COOKIE, "es_admin_token=viewer-token")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn an_admin_gets_the_shell() {
    let response = get("/admin/", &[(header::AUTHORIZATION, "Bearer admin-token")]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get(header::SET_COOKIE).is_none());
    let html = body(response).await;
    assert!(html.contains(r#"hx-ext="ws""#), "{html}");
    assert!(html.contains(r#"ws-connect="/admin/ws/v1""#), "{html}");
    assert!(
        html.contains(&format!(r#"<main id="{VIEW_TARGET_ID}">"#)),
        "{html}"
    );
    assert!(
        html.contains(&format!(r#"id="{STATUS_TARGET_ID}""#)),
        "{html}"
    );
    assert!(html.contains("htmx.org@"), "{html}");
    assert!(html.contains("htmx-ext-ws@"), "{html}");
    assert!(
        html.contains(
            r##"<a href="/admin/events" hx-get="/admin/events" hx-target="#es-view">Events</a>"##
        ),
        "{html}"
    );
}

#[tokio::test]
async fn the_shell_without_a_trailing_slash_uses_the_same_prefix() {
    let response = get("/admin", &[(header::AUTHORIZATION, "Bearer admin-token")]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(body(response)
        .await
        .contains(r#"ws-connect="/admin/ws/v1""#));
}

#[tokio::test]
async fn a_query_token_sets_the_cookie() {
    let response = get("/admin/?access_token=admin-token", &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    let cookie = response.headers()[header::SET_COOKIE].to_str().unwrap();
    assert_eq!(
        cookie,
        "es_admin_token=admin-token; HttpOnly; SameSite=Strict"
    );
}

#[tokio::test]
async fn a_cookie_token_is_accepted() {
    let response = get(
        "/admin/",
        &[(header::COOKIE, "other=1; es_admin_token=admin-token")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_view_is_behind_the_check_and_sees_the_security_context() {
    let response = get(
        "/admin/events",
        &[(header::AUTHORIZATION, "Bearer viewer-token")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = get(
        "/admin/events",
        &[(header::AUTHORIZATION, "Bearer admin-token")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body(response).await, "admin,viewer");
}

#[tokio::test]
async fn a_lowercase_bearer_scheme_is_accepted() {
    let response = get("/admin/", &[(header::AUTHORIZATION, "bearer admin-token")]).await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_header_that_is_not_bearer_is_not_rescued_by_the_cookie() {
    let response = get(
        "/admin/",
        &[
            (header::AUTHORIZATION, "Basic YWRtaW4="),
            (header::COOKIE, "es_admin_token=admin-token"),
        ],
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn the_header_wins_over_the_query() {
    let response = get(
        "/admin/?access_token=admin-token",
        &[(header::AUTHORIZATION, "Bearer viewer-token")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(response.headers().get(header::SET_COOKIE).is_none());
}

#[tokio::test]
async fn the_query_wins_over_the_cookie() {
    let response = get(
        "/admin/?access_token=viewer-token",
        &[(header::COOKIE, "es_admin_token=admin-token")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_query_token_on_the_shell_without_a_trailing_slash_is_accepted() {
    let response = get("/admin?access_token=admin-token", &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get(header::SET_COOKIE).is_some());
}

#[tokio::test]
async fn a_query_token_is_ignored_outside_the_shell() {
    let response = get("/admin/events?access_token=admin-token", &[]).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = get("/admin/ws/v1?access_token=admin-token", &[]).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_query_token_that_a_cookie_cannot_hold_is_a_bad_request() {
    let anyone = |_: &str| -> Result<SecurityContext, ResolveError> {
        Ok(SecurityContext::from_roles(["admin"]))
    };
    let (app, _) = app_with(Arc::new(anyone));
    let response = get_from(app, "/admin/?access_token=a%3B%20Domain%3Devil", &[]).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(response.headers().get(header::SET_COOKIE).is_none());

    let (app, _) = app_with(Arc::new(anyone));
    let response = get_from(app, "/admin/?access_token=plain-token", &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::SET_COOKIE],
        "es_admin_token=plain-token; HttpOnly; SameSite=Strict"
    );
}

#[tokio::test]
async fn a_failing_resolver_is_a_server_error_that_does_not_leak_the_reason() {
    let failing = |_: &str| -> Result<SecurityContext, ResolveError> {
        Err(ResolveError::Failed("secret path /etc/x".into()))
    };
    let (app, _) = app_with(Arc::new(failing));
    let response = get_from(
        app,
        "/admin/",
        &[(header::AUTHORIZATION, "Bearer admin-token")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let text = body(response).await;
    assert!(!text.contains("secret path"), "{text}");
}

/// The next text message on `socket`, failing the test if none arrives in time.
async fn next_text<S>(socket: &mut S) -> String
where
    S: futures::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let message = tokio::time::timeout(Duration::from_secs(10), socket.next())
        .await
        .expect("a message arrives in time")
        .expect("the socket is open")
        .expect("the message is readable");
    match message {
        Message::Text(text) => text,
        other => panic!("expected text, got {other:?}"),
    }
}

/// Serves the admin UI on a free local port, and returns its address and [`Fragments`] handle.
async fn serve() -> (std::net::SocketAddr, Fragments) {
    let (app, fragments) = app_with(Arc::new(resolve));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (addr, fragments)
}

/// An upgrade request for the live socket at `addr` with the admin cookie and `origin`.
fn socket_request(
    addr: std::net::SocketAddr,
    origin: &str,
) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    let mut request = format!("ws://{addr}/admin/ws/v1")
        .into_client_request()
        .unwrap();
    request.headers_mut().insert(
        header::COOKIE,
        "es_admin_token=admin-token".parse().unwrap(),
    );
    request
        .headers_mut()
        .insert(header::ORIGIN, origin.parse().unwrap());
    request
}

#[tokio::test]
async fn a_socket_from_another_origin_is_forbidden() {
    let (addr, _) = serve().await;
    let error = tokio_tungstenite::connect_async(socket_request(addr, "http://evil.example"))
        .await
        .expect_err("the upgrade was accepted");
    match error {
        tokio_tungstenite::tungstenite::Error::Http(response) => {
            assert_eq!(response.status(), StatusCode::FORBIDDEN)
        }
        other => panic!("expected an HTTP error, got {other:?}"),
    }
}

#[tokio::test]
async fn an_admin_socket_gets_the_status_then_view_fragments() {
    let (addr, fragments) = serve().await;
    let request = socket_request(addr, &format!("http://{addr}"));
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();

    let status = next_text(&mut socket).await;
    assert!(
        status.contains(&format!(r#"id="{STATUS_TARGET_ID}""#)),
        "{status}"
    );
    assert!(status.contains(r#"hx-swap-oob="true""#), "{status}");

    let fragment = r#"<ul id="events-list" hx-swap-oob="beforeend"><li>hello</li></ul>"#;
    fragments.send(fragment);
    // The upstream status can change (from connecting to retrying) in between; skip those.
    loop {
        let text = next_text(&mut socket).await;
        if text.contains(STATUS_TARGET_ID) {
            continue;
        }
        assert_eq!(text, fragment);
        break;
    }
}

#[tokio::test]
async fn an_open_socket_gets_the_status_again_when_it_changes() {
    // Nothing listens on the upstream port, so each failed attempt sends a new `Retrying` status,
    // even when the one before it was `Retrying` too.
    let (addr, _) = serve().await;
    let request = socket_request(addr, &format!("http://{addr}"));
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();

    let first = next_text(&mut socket).await;
    assert!(
        first.contains(&format!(r#"id="{STATUS_TARGET_ID}""#)),
        "{first}"
    );

    let next = next_text(&mut socket).await;
    assert!(
        next.contains(&format!(r#"id="{STATUS_TARGET_ID}""#)),
        "{next}"
    );
    assert!(next.contains(r#"hx-swap-oob="true""#), "{next}");
    assert!(next.contains(r#"data-state="retrying""#), "{next}");
}
