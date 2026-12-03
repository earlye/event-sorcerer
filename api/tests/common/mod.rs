//! Publishing and reading through `GET /ws/v1`, for tests that need events in a group but are not
//! about the WebSocket itself. Each call opens its own connection. See
//! `docs/adr/0012-one-multiplexed-websocket-per-client.md`.

// Each test crate compiles this module on its own and uses only some of it.
#![allow(dead_code)]

use std::fmt::Display;
use std::time::Duration;

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::document::write_document;
use event_sorcerer_sdk::bundle::document::Document;
use event_sorcerer_sdk::bundle::Headers;
use event_sorcerer_sdk::bundle::PositionEntry;
use event_sorcerer_sdk::storage::checkpoint;
use futures::SinkExt;
use futures::StreamExt;
use tokio_tungstenite::tungstenite::Message;

/// How long to wait for the connection and for each document from the server. Generous, because
/// a large publish to a three-member group has to replicate before it is answered.
const SOCKET_TIMEOUT: Duration = Duration::from_secs(30);

pub type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// An `error` document from the server: its `es-meta-code`, and its body.
#[derive(Debug)]
pub struct WsError {
    pub code: String,
    pub message: String,
}

/// The parts of a `published` document, one per submitted part, in order.
#[derive(Debug)]
pub struct Published {
    pub parts: Vec<Headers<'static>>,
}

impl Published {
    /// Part `i`'s `es-outcome`.
    pub fn outcome(&self, i: usize) -> &str {
        self.parts[i]
            .get(bundle::ES_OUTCOME)
            .unwrap_or_else(|| panic!("no es-outcome on part {i}: {self:?}"))
    }

    /// Part `i`'s `es-reason`, percent-decoded.
    pub fn reason(&self, i: usize) -> Option<String> {
        self.parts[i]
            .get(bundle::ES_REASON)
            .map(|r| bundle::percent_decode(r).expect("percent-encoded reason"))
    }

    /// Every part's `es-outcome`, in order.
    pub fn outcomes(&self) -> impl Iterator<Item = &str> + '_ {
        (0..self.parts.len()).map(|i| self.outcome(i))
    }

    /// The log index of this publish's entry, from the first `applied` part that reports a
    /// position. A `duplicate` part's position is skipped, because it names the stored copy,
    /// which can sit in an earlier entry.
    pub fn index(&self) -> u64 {
        self.parts
            .iter()
            .filter(|part| part.get(bundle::ES_OUTCOME) == Some("applied"))
            .find_map(|part| part.get(bundle::ES_POSITIONS))
            .map(|raw| {
                let positions: Vec<PositionEntry> =
                    serde_json::from_str(raw).expect("es-positions");
                positions[0].index
            })
            .unwrap_or_else(|| panic!("no applied part reports a position: {self:?}"))
    }
}

/// One event delivered by a whole-group subscription.
#[derive(Debug)]
pub struct Delivered {
    pub topic: String,
    pub log_index: u64,
    pub part: u32,
    pub ingested_at: i64,
    pub body: Vec<u8>,
}

pub async fn connect(addr: &str) -> Socket {
    let (socket, _) = tokio::time::timeout(
        SOCKET_TIMEOUT,
        tokio_tungstenite::connect_async(format!("ws://{addr}/ws/v1")),
    )
    .await
    .expect("connect to /ws/v1 in time")
    .expect("connect to /ws/v1");
    socket
}

/// The next document the server sends, which must be a binary message.
pub async fn receive(socket: &mut Socket) -> Document {
    loop {
        let message = tokio::time::timeout(SOCKET_TIMEOUT, socket.next())
            .await
            .expect("a document from /ws/v1 in time")
            .expect("the connection stays open")
            .expect("a message");
        match message {
            Message::Binary(bytes) => return Document::parse(&bytes).expect("one document"),
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("expected a binary message, got {other:?}"),
        }
    }
}

/// `es-meta-op`, or `event` for an event document, which has none.
pub fn op(document: &Document) -> &str {
    document.headers.get("es-meta-op").unwrap_or("event")
}

fn ws_error(document: &Document) -> WsError {
    WsError {
        code: document
            .headers
            .get("es-meta-code")
            .unwrap_or_else(|| panic!("no es-meta-code on error: {:?}", document.headers))
            .to_string(),
        message: String::from_utf8_lossy(&document.body).into_owned(),
    }
}

/// Publishes to `group` what a `POST /events/v1/{group}` request would carry: `headers` (one
/// event's `es-*` headers, or a `content-type` naming the bundle envelope) and `body`.
pub async fn publish(
    addr: &str,
    group: impl Display,
    headers: &[(&str, &str)],
    body: impl Into<Vec<u8>>,
) -> Result<Published, WsError> {
    let group = group.to_string();
    let mut content = Headers::new();
    for (name, value) in headers {
        content.push(name.to_string(), value.to_string());
    }
    let mut meta = Headers::new();
    meta.push("es-meta-op", "publish");
    meta.push("es-meta-req", "publish");
    meta.push("es-meta-group", group);
    let mut document = Vec::new();
    write_document(&mut document, &content, &meta, &body.into());

    let mut socket = connect(addr).await;
    socket
        .send(Message::Binary(document))
        .await
        .expect("send publish");
    let reply = receive(&mut socket).await;
    let _ = socket.close(None).await;
    match op(&reply) {
        "published" => {
            let content_type = reply
                .headers
                .get(bundle::CONTENT_TYPE)
                .expect("content-type on published");
            Ok(Published {
                parts: parts_of(content_type, &reply.body),
            })
        }
        "error" => Err(ws_error(&reply)),
        other => panic!(
            "expected published or error, got {other}: {:?}",
            reply.headers
        ),
    }
}

/// Every event stored in `group`, in log order: a subscription with no topic, read until
/// `caught-up`.
pub async fn read_group(addr: &str, group: impl Display) -> Result<Vec<Delivered>, WsError> {
    let mut meta = Headers::new();
    meta.push("es-meta-op", "subscribe");
    meta.push("es-meta-sub", "read");
    meta.push("es-meta-group", group.to_string());
    let mut document = Vec::new();
    write_document(&mut document, &Headers::new(), &meta, &[]);

    let mut socket = connect(addr).await;
    socket
        .send(Message::Binary(document))
        .await
        .expect("send subscribe");
    let mut events = Vec::new();
    let result = loop {
        let document = receive(&mut socket).await;
        match op(&document) {
            "event" => events.push(delivered(document)),
            "caught-up" => break Ok(events),
            "error" => break Err(ws_error(&document)),
            other => panic!("unexpected {other} on a read: {:?}", document.headers),
        }
    };
    let _ = socket.close(None).await;
    result
}

fn delivered(document: Document) -> Delivered {
    let get = |name: &str| {
        document
            .headers
            .get(name)
            .unwrap_or_else(|| panic!("no {name} in {:?}", document.headers))
            .to_string()
    };
    Delivered {
        topic: get(bundle::ES_TOPIC),
        log_index: get(checkpoint::LOG_INDEX).parse().expect("log index"),
        part: get(checkpoint::PART).parse().expect("part"),
        ingested_at: get(checkpoint::INGESTED_AT).parse().expect("ingested-at"),
        body: document.body.to_vec(),
    }
}

/// The parts of a `multipart/mixed` body. `bundle::decode` splits only the envelope media type,
/// so the boundary is carried over to that type first.
pub fn parts_of(content_type: &str, body: &[u8]) -> Vec<Headers<'static>> {
    let boundary = content_type
        .strip_prefix(bundle::MIXED_MEDIA_TYPE)
        .and_then(|rest| rest.strip_prefix("; boundary="))
        .unwrap_or_else(|| panic!("not multipart/mixed: {content_type}"));
    let mut outer = Headers::new();
    outer.push(
        bundle::CONTENT_TYPE,
        format!("{}; boundary={boundary}", bundle::ENVELOPE_MEDIA_TYPE),
    );
    let message = bundle::compose_message(&outer, body);
    bundle::decode(&message)
        .expect("decode the published body")
        .parts
        .into_iter()
        .map(|part| {
            let mut headers = Headers::new();
            for (name, value) in part.headers.iter() {
                headers.push(name.to_string(), value.to_string());
            }
            headers
        })
        .collect()
}
