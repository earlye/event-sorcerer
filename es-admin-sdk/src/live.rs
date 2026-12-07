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

use axum::extract::ws::Message;
use axum::extract::ws::WebSocket;
use axum::extract::State;
use axum::extract::WebSocketUpgrade;
use axum::response::Response;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;

use crate::templates::StatusView;
use crate::Shared;

/// The `id` of the `<main>` element that holds the current view. A view swaps its content in with
/// `<div id="es-view" hx-swap-oob="innerHTML">...</div>`, or targets an element inside it.
pub const VIEW_TARGET_ID: &str = "es-view";

/// The `id` of the element that shows the upstream status.
pub const STATUS_TARGET_ID: &str = "es-upstream-status";

/// How many fragments a socket can fall behind before it starts to miss them.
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
    /// `hx-swap-oob` and the `id` of the element they replace, such as [`VIEW_TARGET_ID`]. A
    /// socket that falls too far behind is closed, and `htmx-ext-ws` opens a new one; the
    /// fragments that it missed are not sent again. With no socket open, the fragment is dropped.
    pub fn send(&self, html: impl Into<String>) {
        let _ = self.sender.send(html.into());
    }

    fn subscribe(&self) -> broadcast::Receiver<String> {
        self.sender.subscribe()
    }
}

pub(crate) async fn upgrade(State(shared): State<Shared>, upgrade: WebSocketUpgrade) -> Response {
    upgrade.on_upgrade(move |socket| relay(socket, shared))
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
                    // Close, so that `htmx-ext-ws` reconnects and the browser is sent the status
                    // again, rather than showing a view that silently missed swaps.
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
