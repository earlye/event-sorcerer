//! The event-sorcerer admin UI, as a router that an embedder mounts wherever it likes.
//!
//! The admin UI is an ordinary client of an event-sorcerer instance: it reaches the instance
//! through `event-sorcerer-client-sdk` over HTTP and WebSocket, never through the engine. Like
//! `event-sorcerer-sdk`'s `raft_router`, [`AdminUi::into_router`] returns a standalone `Router`
//! whose routes are relative to wherever the caller mounts it, and has no opinion on the port,
//! the prefix or the hosting. `es-admin-service` is the binary that hosts it.
//!
//! Mount it with `Router::nest_service`, not `Router::nest`. In axum 0.7, `nest` routes only
//! `{prefix}` to the shell, so `{prefix}/` would be a 404 that never reaches the token check.
//!
//! # Routes
//!
//! - `GET /` renders the page shell: the base layout, with navigation to each mounted [`View`],
//!   the upstream status, and a `<main id="es-view">` region ([`VIEW_TARGET_ID`]) that holds a
//!   placeholder until a view swaps its content in.
//! - `GET /ws/v1` is the browser's live-update socket. The [`live`] module says what it relays.
//! - `/{path}/...` for each [`View`] mounted with [`AdminUi::mount`].
//!   [`events::view`] is the Events tab.
//!
//! Every route, including each view's, requires a bearer token whose [`SecurityContext`] holds
//! [`ADMIN_ROLE`]; the [`auth`] module describes how the token is found and checked.
//!
//! # Adding a view
//!
//! A view is a `Router` of its own plus a navigation label. Build it with the [`Upstream`] handle,
//! to read from the instance, and the [`Fragments`] handle, to push live HTML to the browser, both
//! taken from the [`AdminUi`] before mounting.
//!
//! A view's routes answer their own requests with their own HTML. Each navigation link carries
//! `hx-get` and an `hx-target` that selects the `<main id="es-view">` region ([`VIEW_TARGET_ID`]),
//! so a click fetches the view's route with HTMX and swaps the response into that region. The
//! route should therefore return a fragment for that region, not a whole page. The link's `href` also points
//! at the route, so a browser without JavaScript, or a link opened in a new tab, loads the same
//! HTML as a page of its own, without the shell around it. The address bar stays on the shell.
//!
//! [`Fragments::send`] reaches every open browser. Use it for changes that every viewer should
//! see, such as an upstream event, not to answer one request:
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use es_admin_sdk::{AdminUi, ResolveError, SecurityContext, Upstream, View};
//! # async fn example() {
//! let resolver = Arc::new(|_: &str| Ok::<_, ResolveError>(SecurityContext::from_roles(["admin"])));
//! let admin = AdminUi::new(Upstream::connect("http://localhost:9001"), resolver);
//! // A task that watches the instance would use this to append to every open list, with
//! // `fragments.send(r#"<ul id="events-list" hx-swap-oob="beforeend"><li>...</li></ul>"#)`.
//! let _fragments = admin.fragments().clone();
//! let events = axum::Router::new().route(
//!     "/",
//!     axum::routing::get(|| async { axum::response::Html(r#"<ul id="events-list"></ul>"#) }),
//! );
//! let router = admin.mount(View::new("Events", "events", events)).into_router();
//! # }
//! ```

pub mod auth;
pub mod events;
pub mod live;
mod templates;
mod upstream;

use std::sync::Arc;

use axum::extract::OriginalUri;
use axum::extract::State;
use axum::http::StatusCode;
use axum::http::Uri;
use axum::response::Html;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::get;
use axum::Router;

pub use auth::ResolveError;
pub use auth::SecurityContext;
pub use auth::TokenResolver;
pub use auth::ADMIN_ROLE;
pub use live::Fragments;
pub use live::STATUS_TARGET_ID;
pub use live::VIEW_TARGET_ID;
pub use upstream::Upstream;
pub use upstream::UpstreamStatus;

use templates::NavEntry;
use templates::ShellPage;
use templates::StatusView;
use templates::Templates;

/// The path of the browser's live-update socket, relative to the mount point.
pub const LIVE_PATH: &str = "/ws/v1";

/// The first segment of [`LIVE_PATH`], which no view may use as its path.
fn live_segment() -> &'static str {
    LIVE_PATH
        .trim_start_matches('/')
        .split('/')
        .next()
        .unwrap_or_default()
}

/// A view that the admin UI links to from its navigation, with the routes that serve it.
pub struct View {
    label: String,
    path: String,
    router: Router,
}

impl View {
    /// A view labelled `label` in the navigation, whose `router` is nested at `/{path}`.
    ///
    /// # Panics
    ///
    /// Unless `path` is one non-empty segment made only of ASCII letters, digits, `-`, `_` and
    /// `.`, other than `.`, `..`, and the first segment of [`LIVE_PATH`] (`ws`), which the
    /// live-update socket uses. Anything else could be read by the router as a capture or a
    /// wildcard, or would break the navigation link.
    pub fn new(label: impl Into<String>, path: impl Into<String>, router: Router) -> Self {
        let path = path.into();
        let live_segment = live_segment();
        let usable = !path.is_empty()
            && path
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            && !matches!(path.as_str(), "." | "..")
            && path != live_segment;
        assert!(
            usable,
            "a view's path must be one segment of ASCII letters, digits, '-', '_' and '.', other \
             than \".\", \"..\" and {live_segment:?}, not {path:?}"
        );
        View {
            label: label.into(),
            path,
            router,
        }
    }
}

/// Builds the admin UI's router. See the crate documentation.
pub struct AdminUi {
    resolver: Arc<dyn TokenResolver>,
    upstream: Upstream,
    fragments: Fragments,
    views: Vec<View>,
}

impl AdminUi {
    /// An admin UI that reads from `upstream` and admits the callers that `resolver` gives
    /// [`ADMIN_ROLE`].
    pub fn new(upstream: Upstream, resolver: Arc<dyn TokenResolver>) -> Self {
        AdminUi {
            resolver,
            upstream,
            fragments: Fragments::new(),
            views: Vec::new(),
        }
    }

    /// The connection to the instance, for a view to read from.
    pub fn upstream(&self) -> &Upstream {
        &self.upstream
    }

    /// The handle that sends HTML fragments to every open browser socket.
    pub fn fragments(&self) -> &Fragments {
        &self.fragments
    }

    /// Adds `view` to the navigation and nests its router at `/{path}`, in the order mounted.
    ///
    /// # Panics
    ///
    /// If a view is already mounted at the same path.
    pub fn mount(mut self, view: View) -> Self {
        assert!(
            !self.views.iter().any(|v| v.path == view.path),
            "a view is already mounted at {:?}",
            view.path
        );
        self.views.push(view);
        self
    }

    /// The router, with every route behind [`auth::authenticate`].
    pub fn into_router(self) -> Router {
        let nav = self
            .views
            .iter()
            .map(|view| NavEntry {
                label: view.label.clone(),
                path: view.path.clone(),
            })
            .collect();
        let shared = Shared {
            templates: Templates::new(),
            upstream: self.upstream,
            fragments: self.fragments,
            nav: Arc::new(nav),
        };
        let mut router = Router::new()
            .route("/", get(shell))
            .route(LIVE_PATH, get(live::upgrade))
            .with_state(shared);
        for view in self.views {
            router = router.nest(&format!("/{}", view.path), view.router);
        }
        router.layer(axum::middleware::from_fn_with_state(
            self.resolver,
            auth::authenticate,
        ))
    }
}

/// What the admin UI's own handlers share.
#[derive(Clone)]
pub(crate) struct Shared {
    templates: Templates,
    upstream: Upstream,
    fragments: Fragments,
    nav: Arc<Vec<NavEntry>>,
}

async fn shell(
    State(shared): State<Shared>,
    OriginalUri(original): OriginalUri,
    uri: Uri,
) -> Response {
    let page = ShellPage {
        title: "Home",
        prefix: mount_prefix(original.path(), uri.path()),
        nav: &shared.nav,
        upstream: StatusView::new(&shared.upstream.status(), false),
    };
    match shared.templates.shell(&page) {
        Ok(html) => Html(html).into_response(),
        Err(e) => {
            tracing::error!(error = %e, "cannot render the page shell");
            (StatusCode::INTERNAL_SERVER_ERROR, "cannot render the page").into_response()
        }
    }
}

/// The path that the router is mounted at, with no trailing slash, from the request's path as the
/// client sent it (`original`) and as the router saw it (`inner`). `Router::nest_service` routes
/// both `{prefix}` and `{prefix}/` to an inner `/`.
fn mount_prefix<'a>(original: &'a str, inner: &str) -> &'a str {
    let prefix = match original.strip_suffix(inner) {
        Some(prefix) => prefix,
        None if inner == "/" => original,
        None => "",
    };
    prefix.trim_end_matches('/')
}

#[cfg(test)]
mod tests {
    use super::mount_prefix;
    use super::AdminUi;
    use super::View;

    #[test]
    fn a_view_path_must_be_a_plain_segment() {
        for good in ["events", "projection-view", "v1.2", "a_b"] {
            View::new("x", good, axum::Router::new());
        }
        for bad in ["", "ws", ".", "..", "a/b", ":id", "*rest", "a b", "?x", "é"] {
            let result = std::panic::catch_unwind(|| View::new("x", bad, axum::Router::new()));
            assert!(result.is_err(), "{bad:?} was accepted");
        }
    }

    #[tokio::test]
    async fn mounting_two_views_at_one_path_panics() {
        let resolver = std::sync::Arc::new(|_: &str| {
            Ok::<_, crate::ResolveError>(crate::SecurityContext::default())
        });
        let admin = AdminUi::new(crate::Upstream::connect("http://127.0.0.1:1"), resolver)
            .mount(View::new("A", "events", axum::Router::new()));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            admin.mount(View::new("B", "events", axum::Router::new()))
        }));
        assert!(result.is_err(), "the second view was mounted");
    }

    #[test]
    fn mount_prefix_strips_the_inner_path() {
        assert_eq!(mount_prefix("/", "/"), "");
        assert_eq!(mount_prefix("/admin/", "/"), "/admin");
        assert_eq!(mount_prefix("/admin", "/"), "/admin");
        assert_eq!(mount_prefix("/a/b/", "/"), "/a/b");
    }
}
