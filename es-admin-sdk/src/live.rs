//! Live updates for the browser, over the admin UI's own WebSocket, `GET {prefix}/ws/v1`.
//!
//! The instance's own socket speaks MIME documents
//! (`docs/adr/0012-one-multiplexed-websocket-per-client.md`), which `htmx-ext-ws` cannot swap into
//! a page. So the browser never talks to the instance: the admin UI holds the one upstream
//! connection ([`Upstream`](crate::Upstream)), turns what it learns into HTML fragments, and
//! relays them over this socket. Each fragment carries `hx-swap-oob` and the `id` of the element
//! that it replaces, and `htmx-ext-ws` swaps it in.
//!
//! [`Fragments`] is how a view sends a fragment. Every fragment goes to every open socket, so
//! nothing here is per-browser yet. The socket ignores what the browser sends on it.
//!
//! On connect, and on every change, the socket also sends the upstream status element
//! ([`STATUS_TARGET_ID`]).
//!
//! The upgrade is refused with 403 when the request carries an `Origin` header whose host and port
//! differ from its `Host` header. The cookie that authenticates the socket is not scoped by port,
//! and WebSocket upgrades are not covered by CORS, so without this check a page on another port of
//! the same host could open the socket with the admin's cookie. A request with no `Origin` does
//! not come from a browser page, and is allowed. Behind a reverse proxy, the proxy must pass the
//! browser's `Host` through unchanged, or every upgrade from a browser is refused.

use axum::extract::ws::Message;
use axum::extract::ws::WebSocket;
use axum::extract::State;
use axum::extract::WebSocketUpgrade;
use axum::http::header;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::Response;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;

use crate::templates::StatusView;
use crate::Shared;

/// The `id` of the `<main>` element that holds the current view. A navigation link swaps the
/// HTML that the view's route returns into it, with `hx-get` and `hx-target`. A fragment sent
/// with [`Fragments::send`] reaches every open browser, so an out-of-band swap that targets this
/// `id` replaces the region in every browser at once. A live update should instead target an
/// element that the view rendered inside it.
pub const VIEW_TARGET_ID: &str = "es-view";

/// The `id` of the element that shows the upstream status.
pub const STATUS_TARGET_ID: &str = "es-upstream-status";

/// How many fragments a socket can fall behind before it is closed.
const FRAGMENT_BACKLOG: usize = 256;

/// Sends HTML fragments to every browser that has the admin UI open. Cheap to clone.
#[derive(Clone)]
pub struct Fragments {
    sender: broadcast::Sender<String>,
}

impl Fragments {
    pub(crate) fn new() -> Self {
        Fragments {
            sender: broadcast::channel(FRAGMENT_BACKLOG).0,
        }
    }

    /// Sends `html` to every open socket. It should be one or more elements that each carry
    /// `hx-swap-oob` and the `id` of an element that a view rendered, such as a list that it
    /// appends to. Not [`VIEW_TARGET_ID`], which would replace the view in every open browser. A
    /// socket that falls too far behind is closed, and `htmx-ext-ws` opens a new one; the
    /// fragments that it missed are not sent again. With no socket open, the fragment is dropped.
    pub fn send(&self, html: impl Into<String>) {
        let _ = self.sender.send(html.into());
    }

    fn subscribe(&self) -> broadcast::Receiver<String> {
        self.sender.subscribe()
    }
}

pub(crate) async fn upgrade(
    State(shared): State<Shared>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if !same_origin(&headers) {
        tracing::warn!(
            origin = ?headers.get(header::ORIGIN),
            host = ?headers.get(header::HOST),
            "refused a live-update socket whose Origin does not match its Host; a reverse proxy \
             must pass the browser's Host through unchanged"
        );
        return (
            StatusCode::FORBIDDEN,
            "the Origin of this upgrade does not match its Host",
        )
            .into_response();
    }
    upgrade.on_upgrade(move |socket| relay(socket, shared))
}

/// Whether the request has no `Origin`, or one whose host and port equal its `Host`, ignoring
/// ASCII case. The scheme is not compared, so that a proxy that terminates TLS need not rewrite
/// either header.
fn same_origin(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let origin = origin
        .to_str()
        .ok()
        .and_then(|origin| origin.split_once("://"))
        .map(|(_, authority)| authority);
    let host = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok());
    match (origin, host) {
        (Some(origin), Some(host)) => origin.eq_ignore_ascii_case(host),
        _ => false,
    }
}

async fn relay(mut socket: WebSocket, shared: Shared) {
    let mut fragments = shared.fragments.subscribe();
    let mut status = shared.upstream.watch();
    let current = status.borrow_and_update().clone();
    if send_status(&mut socket, &shared, &current).await.is_err() {
        return;
    }
    loop {
        tokio::select! {
            fragment = fragments.recv() => match fragment {
                Ok(html) => {
                    if socket.send(Message::Text(html)).await.is_err() {
                        return;
                    }
                }
                Err(RecvError::Lagged(missed)) => {
                    // Close, so that `htmx-ext-ws` reconnects and the status element is sent
                    // again. The fragments that this socket missed are not sent again, so a view
                    // that cannot tolerate gaps must re-render itself on reconnect.
                    tracing::warn!(missed, "a browser socket fell behind; closing it");
                    return;
                }
                Err(RecvError::Closed) => return,
            },
            changed = status.changed() => {
                if changed.is_err() {
                    return;
                }
                let current = status.borrow_and_update().clone();
                if send_status(&mut socket, &shared, &current).await.is_err() {
                    return;
                }
            }
            incoming = socket.recv() => match incoming {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
                Some(Ok(_)) => {}
            },
        }
    }
}

/// Sends the status element. Fails when the socket is gone or the template does not render.
async fn send_status(
    socket: &mut WebSocket,
    shared: &Shared,
    status: &crate::UpstreamStatus,
) -> Result<(), ()> {
    let html = shared
        .templates
        .status(&StatusView::new(status, true))
        .map_err(|e| tracing::error!(error = %e, "cannot render the upstream status"))?;
    socket.send(Message::Text(html)).await.map_err(|_| ())
}

#[cfg(test)]
mod tests {
    use axum::http::header;
    use axum::http::HeaderMap;

    use super::same_origin;

    fn headers(origin: Option<&str>, host: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(origin) = origin {
            headers.insert(header::ORIGIN, origin.parse().unwrap());
        }
        if let Some(host) = host {
            headers.insert(header::HOST, host.parse().unwrap());
        }
        headers
    }

    #[test]
    fn the_origin_must_match_the_host() {
        let host = Some("127.0.0.1:9100");
        assert!(same_origin(&headers(None, host)));
        assert!(same_origin(&headers(Some("http://127.0.0.1:9100"), host)));
        assert!(same_origin(&headers(Some("https://127.0.0.1:9100"), host)));
        assert!(same_origin(&headers(
            Some("https://Admin.Example"),
            Some("admin.example")
        )));
        assert!(!same_origin(&headers(Some("http://127.0.0.1:8080"), host)));
        assert!(!same_origin(&headers(Some("http://127.0.0.1"), host)));
        assert!(!same_origin(&headers(Some("http://evil.example"), host)));
        assert!(!same_origin(&headers(Some("null"), host)));
        assert!(!same_origin(&headers(Some("http://127.0.0.1:9100"), None)));
    }
}
