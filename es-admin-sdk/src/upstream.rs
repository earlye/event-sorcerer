//! The admin UI's one connection to the event-sorcerer instance it administers.
//!
//! [`Upstream::connect`] opens an `event-sorcerer-client-sdk` [`Connection`] in the background and
//! retries until it succeeds, or until the instance URL turns out to be unusable
//! ([`UpstreamStatus::Failed`]). Views share that one connection; it covers every group on the
//! instance (`docs/adr/0012-one-multiplexed-websocket-per-client.md`).
//!
//! The connection is unauthenticated: `event-sorcerer-client-sdk` has no way to present
//! credentials yet, so the instance sees the admin UI as an anonymous client, whatever the browser
//! user's [`SecurityContext`](crate::SecurityContext) holds.
//!
//! [`UpstreamStatus`] reports only whether [`connect`] has succeeded. `event-sorcerer-client-sdk`
//! does not expose the state of an open connection, so a connection that is later lost still
//! reads as [`UpstreamStatus::Connected`]; the loss shows up only as a
//! [`ConnectionError`](event_sorcerer_client_sdk::ConnectionError) from the calls made on it.
//!
//! Nothing reconnects after such a loss: [`Upstream`] keeps the lost connection, and the admin UI
//! has to be restarted (for `es-admin-service`, the process) to reach the instance again, for
//! example after the instance restarts.

use std::sync::Arc;
use std::time::Duration;

use event_sorcerer_client_sdk::check_instance_url;
use event_sorcerer_client_sdk::connect;
use event_sorcerer_client_sdk::ConnectError;
use event_sorcerer_client_sdk::Connection;
use tokio::sync::watch;
use tokio::task::AbortHandle;

const FIRST_RETRY_DELAY: Duration = Duration::from_millis(500);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
/// How long one attempt may take. Without it, an instance that accepts the TCP connection but
/// never finishes the WebSocket handshake would hold the status at "connecting" forever.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Where the connection to the instance stands.
#[derive(Clone)]
pub enum UpstreamStatus {
    /// The first attempt has not finished.
    Connecting,
    /// The last attempt failed with this error; another follows.
    Retrying(ConnectError),
    /// The instance URL is not usable, so no further attempt is made.
    Failed(ConnectError),
    /// [`connect`] succeeded with this connection.
    Connected(Connection),
}

/// A handle on the connection to the instance. Cheap to clone; every clone shares the connection.
/// The background attempts stop when the last clone is dropped.
#[derive(Clone)]
pub struct Upstream {
    inner: Arc<Inner>,
}

struct Inner {
    instance_url: String,
    status: watch::Sender<UpstreamStatus>,
    task: AbortHandle,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Upstream {
    /// Starts connecting to the instance at `instance_url`, in the background. `instance_url` is
    /// what [`connect`] takes, such as `http://localhost:9001`. Must be called inside a tokio
    /// runtime.
    pub fn connect(instance_url: impl Into<String>) -> Self {
        let status = watch::Sender::new(UpstreamStatus::Connecting);
        let instance_url = instance_url.into();
        let task = tokio::spawn(keep_connecting(instance_url.clone(), status.clone()));
        Upstream {
            inner: Arc::new(Inner {
                instance_url,
                status,
                task: task.abort_handle(),
            }),
        }
    }

    /// Checks that `instance_url` is one that [`Upstream::connect`] can use, without connecting:
    /// that it parses and has an `http`, `https`, `ws` or `wss` scheme. An embedder can call this
    /// at startup, so that a URL that would only ever reach [`UpstreamStatus::Failed`] stops it
    /// instead. It does not check that the instance is reachable.
    pub fn check_url(instance_url: &str) -> Result<(), ConnectError> {
        check_instance_url(instance_url)
    }

    /// The instance's base address for plain-HTTP reads, from the URL given to
    /// [`Upstream::connect`]: the same URL with a `ws` or `wss` scheme read as `http` or `https`,
    /// and no trailing slash. Like the socket, these reads carry no credentials.
    pub fn http_base(&self) -> String {
        let url = self.inner.instance_url.trim_end_matches('/');
        if let Some(rest) = url.strip_prefix("wss://") {
            format!("https://{rest}")
        } else if let Some(rest) = url.strip_prefix("ws://") {
            format!("http://{rest}")
        } else {
            url.to_owned()
        }
    }

    /// The current status.
    pub fn status(&self) -> UpstreamStatus {
        self.inner.status.borrow().clone()
    }

    /// The connection, once [`connect`] has succeeded.
    pub fn connection(&self) -> Option<Connection> {
        match &*self.inner.status.borrow() {
            UpstreamStatus::Connected(connection) => Some(connection.clone()),
            _ => None,
        }
    }

    /// A receiver that sees each change of status.
    pub fn watch(&self) -> watch::Receiver<UpstreamStatus> {
        self.inner.status.subscribe()
    }
}

async fn keep_connecting(instance_url: String, status: watch::Sender<UpstreamStatus>) {
    let mut delay = FIRST_RETRY_DELAY;
    loop {
        let attempt = tokio::time::timeout(CONNECT_TIMEOUT, connect(&instance_url))
            .await
            .unwrap_or_else(|_| {
                Err(ConnectError::Failed(format!(
                    "no answer within {CONNECT_TIMEOUT:?}"
                )))
            });
        match attempt {
            Ok(connection) => {
                tracing::info!(%instance_url, "connected to the instance");
                status.send_replace(UpstreamStatus::Connected(connection));
                return;
            }
            Err(e @ ConnectError::InvalidUrl(_)) => {
                tracing::error!(error = %e, "cannot connect to the instance");
                status.send_replace(UpstreamStatus::Failed(e));
                return;
            }
            Err(e) => {
                tracing::warn!(%instance_url, error = %e, retry_in = ?delay, "cannot connect to the instance");
                status.send_replace(UpstreamStatus::Retrying(e));
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(MAX_RETRY_DELAY);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_http_base_is_the_instance_url_read_as_http() {
        for (given, expected) in [
            ("ws://localhost:1", "http://localhost:1"),
            ("wss://example.invalid", "https://example.invalid"),
            ("http://localhost:1", "http://localhost:1"),
            ("https://example.invalid", "https://example.invalid"),
            ("http://localhost:1/", "http://localhost:1"),
            ("ws://localhost:1/", "http://localhost:1"),
        ] {
            assert_eq!(Upstream::connect(given).http_base(), expected, "{given}");
        }
    }

    #[tokio::test]
    async fn an_unusable_url_fails_without_retrying() {
        let upstream = Upstream::connect("not a url");
        let mut status = upstream.watch();
        let failed = tokio::time::timeout(
            Duration::from_secs(5),
            status.wait_for(|s| matches!(s, UpstreamStatus::Failed(ConnectError::InvalidUrl(_)))),
        )
        .await;
        assert!(
            matches!(failed, Ok(Ok(_))),
            "the status never became Failed"
        );
        assert!(upstream.connection().is_none());
    }
}
