//! Authentication and authorization at the admin UI's own HTTP boundary.
//!
//! This follows `vision.md#authn-authz-design`: authenticate outside, authorize inside. The
//! embedder supplies a [`TokenResolver`] that turns a bearer token into a [`SecurityContext`].
//! [`authenticate`] calls it once per request, with no caching across requests, and every route
//! of the admin UI requires the [`ADMIN_ROLE`]. A handler that needs the caller's roles reads the
//! resolved [`SecurityContext`] from the request extensions rather than resolving the token again.
//!
//! # Where the token comes from
//!
//! The token is read from the first of these that the request carries:
//!
//! 1. an `Authorization: Bearer <token>` header (the scheme name is not case-sensitive);
//! 2. a [`TOKEN_QUERY`] query parameter (`?access_token=<token>`, as RFC 6750 section 2.3 names
//!    it), on `GET /` (the page shell) only;
//! 3. a [`TOKEN_COOKIE`] cookie.
//!
//! A request that carries any `Authorization` header is checked against that header only. If the
//! header is not a non-empty `Bearer` token, the request is answered with 401, and the query
//! parameter and the cookie are not consulted. On any route other than `GET /`, the query
//! parameter is ignored. This limits where the token appears in a URL, not what it grants:
//! opening the shell with it sets a cookie that authenticates every route.
//!
//! A browser cannot set an `Authorization` header on a page navigation or on a WebSocket upgrade,
//! so the header alone would leave the page shell and the live-update socket unusable from a
//! browser. Opening the shell once with `?access_token=` makes the response set the token as an
//! `HttpOnly`, `SameSite=Strict` cookie. The browser then sends that cookie on later navigations
//! and on the `htmx-ext-ws` upgrade. The cookie has no `Path` attribute, so it defaults to the
//! directory of the URL that set it (the mount prefix when the shell is opened as `{prefix}/`).
//!
//! `SameSite` does not separate ports on one host, and cookies are not scoped by port, so the
//! browser also sends the cookie for a page served from another port of the same host. WebSocket
//! upgrades are not covered by CORS, so the live-update socket refuses an upgrade whose `Origin`
//! does not match the request's `Host` ([`crate::live`] says more).
//!
//! A token that a cookie cannot hold (one with a space, `"`, `,`, `;`, `\` or a byte that is not
//! printable ASCII) is refused with 400 when it arrives in the query, because the browser could
//! not use the socket or the navigation links afterwards.
//!
//! The cookie has no `Secure` attribute, so that it also works over plain HTTP in development.
//! Without `Secure`, a browser also sends the cookie over plain HTTP to the same host. A
//! deployment should terminate TLS in front of this router and either refuse plain HTTP or add
//! `Secure` to the cookie in the proxy.
//!
//! A token in a query string can end up in proxy and server logs, which is why the query
//! parameter is accepted only on the page shell, as the way to set the cookie. The shell does not
//! redirect, so the URL that carries the token also stays in the address bar and in the browser
//! history; treat that URL as the token itself.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use axum::extract::Request;
use axum::extract::State;
use axum::http::header;
use axum::http::HeaderValue;
use axum::http::Method;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::response::Response;

/// The role that every admin UI route requires.
pub const ADMIN_ROLE: &str = "admin";

/// The cookie that carries the bearer token for a browser.
pub const TOKEN_COOKIE: &str = "es_admin_token";

/// The query parameter that carries the bearer token on `GET /`, and sets [`TOKEN_COOKIE`].
pub const TOKEN_QUERY: &str = "access_token";

/// What a caller is allowed to do: for now, an opaque set of role strings.
///
/// It wraps the set, rather than being one, so that it can carry something richer later without
/// changing every signature that takes it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SecurityContext {
    roles: BTreeSet<String>,
}

impl SecurityContext {
    /// A context that holds exactly `roles`.
    pub fn from_roles<I, S>(roles: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        SecurityContext {
            roles: roles.into_iter().map(Into::into).collect(),
        }
    }

    /// Whether the context holds `role`.
    pub fn has_role(&self, role: &str) -> bool {
        self.roles.contains(role)
    }

    /// The roles, in sorted order.
    pub fn roles(&self) -> impl Iterator<Item = &str> {
        self.roles.iter().map(String::as_str)
    }
}

/// Turns a bearer token into the [`SecurityContext`] of whoever holds it.
///
/// The embedder supplies the implementation. [`authenticate`] calls it once for each request, so
/// an implementation that reads its mapping afresh each time sees changes without a restart.
/// Any `Fn(&str) -> Result<SecurityContext, ResolveError>` is a resolver.
pub trait TokenResolver: Send + Sync + 'static {
    fn resolve(&self, token: &str) -> Result<SecurityContext, ResolveError>;
}

impl<F> TokenResolver for F
where
    F: Fn(&str) -> Result<SecurityContext, ResolveError> + Send + Sync + 'static,
{
    fn resolve(&self, token: &str) -> Result<SecurityContext, ResolveError> {
        self(token)
    }
}

/// Why a [`TokenResolver`] did not resolve a token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolveError {
    /// The token is not one that the resolver knows. The request is answered with 401.
    UnknownToken,
    /// The resolver could not decide, for example because its mapping could not be read. The
    /// request is answered with 500, and the reason is logged rather than sent.
    Failed(String),
}

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ResolveError::UnknownToken => f.write_str("the bearer token is not recognised"),
            ResolveError::Failed(why) => write!(f, "could not resolve the bearer token: {why}"),
        }
    }
}

impl std::error::Error for ResolveError {}

/// Middleware that requires a bearer token whose [`SecurityContext`] holds [`ADMIN_ROLE`].
///
/// It answers 401 when the request carries no token or the resolver does not know it, 403 when
/// the context lacks [`ADMIN_ROLE`], 400 when a query token cannot be stored in a cookie, and 500
/// when the resolver fails. Otherwise it inserts the
/// [`SecurityContext`] into the request extensions and runs the handler. The module
/// documentation says where the token is read from.
pub async fn authenticate(
    State(resolver): State<Arc<dyn TokenResolver>>,
    mut request: Request,
    next: Next,
) -> Response {
    let Some((token, source)) = bearer_token(&request) else {
        return unauthorized("this route needs a bearer token");
    };
    let context = match resolver.resolve(&token) {
        Ok(context) => context,
        Err(ResolveError::UnknownToken) => {
            return unauthorized("the bearer token is not recognised")
        }
        Err(e @ ResolveError::Failed(_)) => {
            tracing::error!(error = %e, "token resolution failed");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not check the bearer token",
            )
                .into_response();
        }
    };
    if !context.has_role(ADMIN_ROLE) {
        return (
            StatusCode::FORBIDDEN,
            format!("this route needs the {ADMIN_ROLE:?} role"),
        )
            .into_response();
    }
    let cookie = match source {
        Source::Query => match token_cookie(&token) {
            Some(cookie) => Some(cookie),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    format!(
                        "the {TOKEN_QUERY} token cannot be stored in a cookie; send it in an \
                         Authorization header instead"
                    ),
                )
                    .into_response()
            }
        },
        Source::Header | Source::Cookie => None,
    };
    request.extensions_mut().insert(context);
    let mut response = next.run(request).await;
    if let Some(cookie) = cookie {
        response.headers_mut().append(header::SET_COOKIE, cookie);
    }
    response
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    Header,
    Query,
    Cookie,
}

/// The request's bearer token and where it was found. A request with an `Authorization` header
/// uses that header, even when it is not a bearer token. The query parameter counts only on
/// `GET /`, the page shell.
fn bearer_token(request: &Request) -> Option<(String, Source)> {
    let headers = request.headers();
    if let Some(value) = headers.get(header::AUTHORIZATION) {
        let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
        let token = token.trim();
        return (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty())
            .then(|| (token.to_owned(), Source::Header));
    }
    let is_shell = request.method() == Method::GET && matches!(request.uri().path(), "/" | "");
    let from_query = request
        .uri()
        .query()
        .filter(|_| is_shell)
        .and_then(|query| {
            form_urlencoded::parse(query.as_bytes())
                .find(|(name, _)| name == TOKEN_QUERY)
                .map(|(_, value)| value.into_owned())
        });
    if let Some(token) = from_query.filter(|token| !token.is_empty()) {
        return Some((token, Source::Query));
    }
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(name, _)| *name == TOKEN_COOKIE)
        .map(|(_, value)| value.to_owned())
        .filter(|token| !token.is_empty())
        .map(|token| (token, Source::Cookie))
}

/// The `Set-Cookie` value that stores `token`, or `None` when `token` has a character that a
/// cookie value cannot hold (RFC 6265 section 4.1.1).
fn token_cookie(token: &str) -> Option<HeaderValue> {
    let storable = token
        .bytes()
        .all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b',' | b';' | b'\\'));
    if !storable {
        return None;
    }
    HeaderValue::from_str(&format!(
        "{TOKEN_COOKIE}={token}; HttpOnly; SameSite=Strict"
    ))
    .ok()
}

fn unauthorized(why: &'static str) -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer")],
        why,
    )
        .into_response()
}
