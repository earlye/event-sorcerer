//! Where the Events tab gets its events from.
//!
//! The instance offers two ways to read, and neither covers the tab alone:
//!
//! - The WebSocket delivers each event with its log position (`log_index` and part), its
//!   `es-positions` and its `es-hop-count`. It reads a topic's history in log order and can start
//!   after a position, which is what linear mode and its pagination need.
//! - The plain-HTTP routes under `/topics/v1` look up one event by id and list the events that
//!   link to it, which the WebSocket cannot do. Their responses carry only the stored `es-*`
//!   headers: no log position and no `es-positions`.
//!
//! So a [`Card`] has a [`LogPosition`] and provenance only when it came over the WebSocket.
//! [`EventReader`] is the seam that lets the handlers be tested without an instance.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::time::Duration;

use event_sorcerer_client_sdk::Event;
use event_sorcerer_client_sdk::GroupId;
use event_sorcerer_client_sdk::Headers;
use event_sorcerer_client_sdk::LogEvent;
use event_sorcerer_client_sdk::LogKind;
use event_sorcerer_client_sdk::MetaEvent;
use event_sorcerer_client_sdk::PositionEntry;
use event_sorcerer_client_sdk::Scope;
use event_sorcerer_client_sdk::Since;
use event_sorcerer_client_sdk::SubscribeOptions;
use event_sorcerer_wire as wire;
use futures::StreamExt;
use uuid::Uuid;

use crate::Upstream;

/// How long one read may take, so that a stalled instance cannot hold a request open forever.
const READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Where an event sits in its group's log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LogPosition {
    pub index: u64,
    pub part: u32,
}

impl fmt::Display for LogPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.index, self.part)
    }
}

impl FromStr for LogPosition {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let bad = || format!("{s:?} is not a position written as index.part");
        let (index, part) = s.split_once('.').ok_or_else(bad)?;
        Ok(LogPosition {
            index: index.parse().map_err(|_| bad())?,
            part: part.parse().map_err(|_| bad())?,
        })
    }
}

/// One event, as the Events tab shows it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Card {
    pub id: String,
    pub topic: String,
    pub kind: String,
    /// `es-links`: link key to the linked event's id.
    pub links: BTreeMap<String, String>,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
    /// Known only for an event that came over the WebSocket.
    pub log: Option<LogPosition>,
    /// `es-positions`, in the order that the event carries them. Known only for an event that
    /// came over the WebSocket.
    pub positions: Option<Vec<PositionEntry>>,
    /// `es-hop-count`, as sent. Known only for an event that came over the WebSocket.
    pub hop_count: Option<String>,
    /// For an event found through a reverse-link read, the key it links under.
    pub link_key: Option<String>,
}

impl Card {
    /// The card of an event read over HTTP, from its envelope headers and payload.
    ///
    /// Fails, naming the header, when the instance left out `es-id`, `es-topic` or
    /// `es-event-kind`. A malformed `es-links` is logged and the card has no links.
    pub(crate) fn from_envelope(headers: &Headers<'_>, body: Vec<u8>) -> Result<Card, ReadError> {
        let required = |name: &str| {
            headers.get(name).map(str::to_owned).ok_or_else(|| {
                ReadError::Failed(format!(
                    "the instance's response has no {name} header, so it is not a readable event"
                ))
            })
        };
        let id = required(wire::ES_ID)?;
        let topic = required(wire::ES_TOPIC)?;
        let kind = required(wire::ES_EVENT_KIND)?;
        let links = match headers.get(wire::ES_LINKS) {
            None => BTreeMap::new(),
            Some(links) => serde_json::from_str(links).unwrap_or_else(|e| {
                tracing::warn!(event_id = %id, error = %e, "ignoring a malformed es-links header");
                BTreeMap::new()
            }),
        };
        Ok(Card {
            id,
            topic,
            kind,
            links,
            content_type: headers.get(wire::CONTENT_TYPE).map(str::to_owned),
            body,
            ..Card::default()
        })
    }

    fn from_log_event<K: LogKind>(event: &LogEvent<K>) -> Card {
        Card {
            id: event.id().to_string(),
            topic: event.topic().to_owned(),
            kind: event.kind().name().to_owned(),
            links: event.links(),
            content_type: event.headers().get(wire::CONTENT_TYPE).map(str::to_owned),
            body: event.body().to_vec(),
            log: event
                .log_index()
                .zip(event.part())
                .map(|(index, part)| LogPosition { index, part }),
            positions: event.positions(),
            hop_count: event.headers().get(wire::ES_HOP_COUNT).map(str::to_owned),
            link_key: None,
        }
    }
}

/// Why a read failed.
#[derive(Debug)]
pub(crate) enum ReadError {
    /// The WebSocket to the instance is not open yet.
    NotConnected,
    /// The instance, or the connection to it, failed or answered unreadably.
    Failed(String),
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReadError::NotConnected => f.write_str("not connected to the instance yet"),
            ReadError::Failed(reason) => f.write_str(reason),
        }
    }
}

/// A source of events for the Events tab.
pub(crate) trait EventReader: Clone + Send + Sync + 'static {
    /// At most `limit` events of `topic`, in log order, starting after `after` or at the start
    /// of the log.
    fn page(
        &self,
        group: GroupId,
        topic: &str,
        after: Option<LogPosition>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Card>, ReadError>> + Send;

    /// The event `id` in `topic`, or `None` when the topic holds no such event.
    fn entry(
        &self,
        group: GroupId,
        topic: &str,
        id: &str,
    ) -> impl Future<Output = Result<Option<Card>, ReadError>> + Send;

    /// Every event that links to `id` in `topic`, under `key` or under any key, in the
    /// instance's position order, or `None` when the topic holds no such event. Each card's
    /// `link_key` is the key it matched under.
    fn links(
        &self,
        group: GroupId,
        topic: &str,
        id: &str,
        key: Option<&str>,
    ) -> impl Future<Output = Result<Option<Vec<Card>>, ReadError>> + Send;
}

/// Reads from the instance that an [`Upstream`] connects to.
#[derive(Clone)]
pub(crate) struct UpstreamReader {
    upstream: Upstream,
    http: reqwest::Client,
}

impl UpstreamReader {
    pub fn new(upstream: Upstream) -> Self {
        UpstreamReader {
            upstream,
            http: reqwest::Client::builder()
                .timeout(READ_TIMEOUT)
                .build()
                .expect("an HTTP client with default settings builds"),
        }
    }

    async fn get(&self, path: &str) -> Result<reqwest::Response, ReadError> {
        let url = format!("{}{path}", self.upstream.http_base());
        self.http
            .get(&url)
            .send()
            .await
            .map_err(|e| ReadError::Failed(format!("cannot reach the instance: {e}")))
    }
}

/// `value` as one URL path segment: everything outside the unreserved characters is escaped.
pub(crate) fn path_segment(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Where a subscription starts to read the events after `after`, or the whole log with `None`.
fn since_after(after: Option<LogPosition>) -> Since {
    match after {
        Some(after) => Since {
            index: after.index,
            part: Some(after.part),
        },
        None => Since {
            index: 0,
            part: None,
        },
    }
}

fn headers_of(response: &reqwest::Response) -> Headers<'static> {
    let mut headers = Headers::new();
    for (name, value) in response.headers() {
        if let Ok(value) = value.to_str() {
            headers.push(name.as_str().to_owned(), value.to_owned());
        }
    }
    headers
}

async fn failure(response: reqwest::Response) -> ReadError {
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    ReadError::Failed(format!("the instance answered {status}: {text}"))
}

impl EventReader for UpstreamReader {
    async fn page(
        &self,
        group: GroupId,
        topic: &str,
        after: Option<LogPosition>,
        limit: usize,
    ) -> Result<Vec<Card>, ReadError> {
        let connection = self.upstream.connection().ok_or(ReadError::NotConnected)?;
        // A new consumer id each time, and no acks, so a page read leaves no saved position
        // behind.
        let options = SubscribeOptions {
            since: Some(since_after(after)),
            until: None,
            length: Some(limit as u64),
            expiries: false,
            read: Default::default(),
        };
        let mut subscription = connection
            .subscribe(
                group,
                Uuid::now_v7(),
                Scope::Topic(topic.to_owned()),
                options,
            )
            .map_err(|e| ReadError::Failed(e.to_string()))?;
        let mut cards = Vec::new();
        let mut finished = false;
        let read = async {
            while let Some(delivery) = subscription.next().await {
                match delivery.map_err(|e| ReadError::Failed(e.to_string()))? {
                    Event::User(event) => cards.push(Card::from_log_event(&event)),
                    Event::System(event) => cards.push(Card::from_log_event(&event)),
                    // The history is read; what follows is live and not part of a page.
                    Event::Meta(MetaEvent::CaughtUp | MetaEvent::End) => {
                        finished = true;
                        break;
                    }
                    Event::Meta(MetaEvent::Error(e)) => {
                        return Err(ReadError::Failed(e.to_string()))
                    }
                    Event::Meta(_) => {}
                }
            }
            Ok(())
        };
        tokio::time::timeout(READ_TIMEOUT, read)
            .await
            .map_err(|_| ReadError::Failed("the instance did not answer in time".to_owned()))??;
        if !finished {
            return Err(ReadError::Failed(
                "the instance closed the subscription before the page was complete".to_owned(),
            ));
        }
        Ok(cards)
    }

    async fn entry(
        &self,
        group: GroupId,
        topic: &str,
        id: &str,
    ) -> Result<Option<Card>, ReadError> {
        let response = self
            .get(&format!(
                "/topics/v1/{group}/{}/entry/{}",
                path_segment(topic),
                path_segment(id)
            ))
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(failure(response).await);
        }
        let headers = headers_of(&response);
        let body = response
            .bytes()
            .await
            .map_err(|e| ReadError::Failed(e.to_string()))?;
        Ok(Some(Card::from_envelope(&headers, body.to_vec())?))
    }

    async fn links(
        &self,
        group: GroupId,
        topic: &str,
        id: &str,
        key: Option<&str>,
    ) -> Result<Option<Vec<Card>>, ReadError> {
        let mut path = format!(
            "/topics/v1/{group}/{}/entry/{}/links",
            path_segment(topic),
            path_segment(id)
        );
        if let Some(key) = key {
            path.push('/');
            path.push_str(&path_segment(key));
        }
        let response = self.get(&path).await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(failure(response).await);
        }
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let body = response
            .bytes()
            .await
            .map_err(|e| ReadError::Failed(e.to_string()))?;
        let parts = wire::decode_mixed(&content_type, &body)
            .map_err(|e| ReadError::Failed(format!("the links answer is unreadable: {e:?}")))?;
        let cards = parts
            .iter()
            .map(|part| {
                let mut card = Card::from_envelope(&part.headers, part.body.to_vec())?;
                card.link_key = part
                    .headers
                    .get(wire::ES_LINK_KEY)
                    .map(|key| wire::percent_decode(key).unwrap_or_else(|_| key.to_owned()));
                Ok(card)
            })
            .collect::<Result<Vec<_>, ReadError>>()?;
        Ok(Some(cards))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_position_round_trips() {
        let position = LogPosition { index: 12, part: 3 };
        assert_eq!(position.to_string().parse(), Ok(position));
        assert!("12".parse::<LogPosition>().is_err());
        assert!("a.1".parse::<LogPosition>().is_err());
    }

    #[test]
    fn a_page_reads_after_its_cursor_or_from_the_start() {
        assert_eq!(
            since_after(Some(LogPosition { index: 7, part: 2 })),
            Since {
                index: 7,
                part: Some(2)
            }
        );
        assert_eq!(
            since_after(None),
            Since {
                index: 0,
                part: None
            }
        );
    }

    #[test]
    fn an_envelope_without_its_identifying_headers_is_an_error_naming_the_header() {
        let mut headers = Headers::new();
        headers.push(wire::ES_ID.to_owned(), "e1".to_owned());
        headers.push(wire::ES_TOPIC.to_owned(), "orders".to_owned());
        let e = Card::from_envelope(&headers, Vec::new()).unwrap_err();
        assert!(e.to_string().contains(wire::ES_EVENT_KIND), "{e}");
        headers.push(wire::ES_EVENT_KIND.to_owned(), "order.placed".to_owned());
        headers.push(wire::ES_LINKS.to_owned(), "not json".to_owned());
        let card = Card::from_envelope(&headers, Vec::new()).unwrap();
        assert!(card.links.is_empty());
    }

    #[test]
    fn a_path_segment_escapes_what_could_end_it() {
        assert_eq!(path_segment("a b/c?d#e%"), "a%20b%2Fc%3Fd%23e%25");
        assert_eq!(path_segment("es.topics-1_x~"), "es.topics-1_x~");
        assert_eq!(path_segment("é"), "%C3%A9");
    }
}
