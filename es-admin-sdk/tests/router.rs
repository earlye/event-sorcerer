use std::sync::Arc;

use axum::body::Body;
use axum::http::header;
use axum::http::Request;
use axum::http::StatusCode;
use axum::response::Response;
use axum::Router;
use es_admin_sdk::AdminUi;
use es_admin_sdk::ResolveError;
use es_admin_sdk::SecurityContext;
use es_admin_sdk::Upstream;
use es_admin_sdk::View;
use http_body_util::BodyExt;
use tower::ServiceExt;

/// `admin-token` is an admin, `viewer-token` is not, and every other token is unknown.
fn resolve(token: &str) -> Result<SecurityContext, ResolveError> {
    match token {
        "admin-token" => Ok(SecurityContext::from_roles(["admin", "viewer"])),
        "viewer-token" => Ok(SecurityContext::from_roles(["viewer"])),
        _ => Err(ResolveError::UnknownToken),
    }
}

/// The admin UI mounted at `/admin`, with one view at `/admin/events`. Nothing listens on the
/// upstream port, so the upstream stays unconnected.
fn app() -> Router {
    let admin = AdminUi::new(Upstream::connect("http://127.0.0.1:1"), Arc::new(resolve));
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
    Router::new().nest("/admin", router)
}

async fn get(uri: &str, headers: &[(header::HeaderName, &str)]) -> Response {
    let mut request = Request::get(uri);
    for (name, value) in headers {
        request = request.header(name, *value);
    }
    app()
        .oneshot(request.body(Body::empty()).unwrap())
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
    assert!(html.contains(r#"<main id="es-view">"#), "{html}");
    assert!(html.contains(r#"id="es-upstream-status""#), "{html}");
    assert!(html.contains("htmx.org@2.0.11"), "{html}");
    assert!(html.contains("htmx-ext-ws@2.0.4"), "{html}");
    assert!(
        html.contains(r#"<a href="/admin/events">Events</a>"#),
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
