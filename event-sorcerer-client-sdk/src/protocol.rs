//! The documents that this crate writes to `GET /ws/v1`, and how it reads the ones that the server
//! sends. `api`'s `routes::ws` module documents the protocol.

use event_sorcerer_wire as wire;
use event_sorcerer_wire::document::write_document;
use event_sorcerer_wire::document::Document;
use event_sorcerer_wire::duration;
use event_sorcerer_wire::read::ReadMode;
use event_sorcerer_wire::read::ReadOptions;
use event_sorcerer_wire::socket;
use event_sorcerer_wire::GroupId;
use event_sorcerer_wire::Headers;
use event_sorcerer_wire::PositionEntry;
use uuid::Uuid;

use crate::connection::Scope;
use crate::connection::SubscribeOptions;
use crate::connection::Until;
use crate::event::ErrorCode;
use crate::event::Event;
use crate::event::LogEvent;
use crate::event::LogFields;
use crate::event::MetaEvent;
use crate::event::Publishable;
use crate::event::ServerError;
use crate::kind::SystemKind;
use crate::kind::UserKind;

/// The server's answer to one publish: one outcome per published event, in the order they were
/// sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Published {
    /// The group that the events were published to.
    pub group: GroupId,
    /// One entry per published event, in order.
    pub parts: Vec<PartOutcome>,
}

impl Published {
    /// The first part that the group rejected, if any.
    pub fn rejected(&self) -> Option<&PartOutcome> {
        self.parts
            .iter()
            .find(|part| matches!(part.outcome, Outcome::Rejected { .. }))
    }

    /// `Ok(self)` if no part was rejected, and
    /// [`PublishError::Rejected`](crate::PublishError::Rejected) otherwise.
    pub fn into_result(self) -> Result<Published, crate::PublishError> {
        match self.rejected() {
            Some(_) => Err(crate::PublishError::Rejected(self)),
            None => Ok(self),
        }
    }
}

/// What became of one published event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartOutcome {
    /// The event's `es-id`.
    pub id: Uuid,
    /// What became of it.
    pub outcome: Outcome,
}

/// What became of one published event. A rejection here comes from the checks that run as the
/// entry is applied; a bundle that the server refuses before that fails the whole publish
/// instead, with [`PublishError::Refused`](crate::PublishError::Refused).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The event was applied. `position` is where it landed, and is `None` only for a kind that
    /// is applied without being stored.
    Applied { position: Option<PositionEntry> },
    /// An event with the same `es-id` was already stored. `position` is where that copy sits,
    /// which may be in another topic, and is `None` if it had gone by the time the server looked.
    Duplicate { position: Option<PositionEntry> },
    /// The event was rejected, for `reason`. This crate's bundles are atomic, so every event is
    /// rejected if any one is.
    Rejected { reason: String },
}

/// The `publish` document for `events`, which must not be empty: the event's own headers and
/// body for one event, and a bundle envelope for more.
pub(crate) fn publish_document(req: &str, group: GroupId, events: &[Publishable]) -> Vec<u8> {
    let mut meta = Headers::new();
    meta.push(socket::OP, socket::OP_PUBLISH);
    meta.push(socket::REQ, req.to_string());
    meta.push(socket::GROUP, group.to_string());
    let mut out = Vec::new();
    if let [event] = events {
        let part = event.part();
        write_document(&mut out, &part.headers, &meta, &part.body);
    } else {
        let parts: Vec<_> = events.iter().map(Publishable::part).collect();
        let (content_type, body) = wire::encode_envelope_body(&parts);
        let mut headers = Headers::new();
        headers.push(wire::CONTENT_TYPE, content_type);
        write_document(&mut out, &headers, &meta, &body);
    }
    out
}

/// The `subscribe` document for the events in `scope`, read as `consumer`.
pub(crate) fn subscribe_document(
    sub: &str,
    group: GroupId,
    consumer: Uuid,
    scope: &Scope,
    options: &SubscribeOptions,
) -> Vec<u8> {
    let mut meta = subscribe_meta(sub, group, socket::KIND_EVENTS);
    meta.push(socket::CONSUMER, consumer.to_string());
    if let Scope::Topic(topic) = scope {
        meta.push(socket::TOPIC, topic.clone());
    }
    if let Some(since) = &options.since {
        meta.push(socket::SINCE, since.index.to_string());
        if let Some(part) = since.part {
            meta.push(socket::SINCE_PART, part.to_string());
        }
    }
    match &options.until {
        Some(Until::Index(index)) => meta.push(socket::UNTIL, index.to_string()),
        Some(Until::Time(at)) => meta.push(
            socket::UNTIL,
            at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ),
        None => {}
    }
    if let Some(length) = options.length {
        meta.push(socket::LENGTH, length.to_string());
    }
    if options.expiries {
        meta.push(socket::EXPIRIES, "true");
    }
    push_read(&mut meta, &options.read);
    control_document(meta)
}

/// The `subscribe` document for the rows of `projection_type`.
pub(crate) fn subscribe_rows_document(
    sub: &str,
    group: GroupId,
    projection_type: &str,
    read: &ReadOptions,
) -> Vec<u8> {
    let mut meta = subscribe_meta(sub, group, socket::KIND_PROJECTIONS);
    meta.push(socket::TOPIC, projection_type.to_string());
    push_read(&mut meta, read);
    control_document(meta)
}

/// The `es-read-` headers for what `read` changes from the defaults.
fn push_read(meta: &mut Headers<'static>, read: &ReadOptions) {
    let default = ReadOptions::default();
    if read.mode != ReadMode::Local {
        meta.push(wire::ES_READ_MODE, read.mode.as_str());
    }
    if read.idle_check != default.idle_check {
        meta.push(wire::ES_READ_IDLE_CHECK, duration::format(read.idle_check));
    }
    if read.catchup_timeout != default.catchup_timeout {
        meta.push(
            wire::ES_READ_CATCHUP_TIMEOUT,
            duration::format(read.catchup_timeout),
        );
    }
}

fn subscribe_meta(sub: &str, group: GroupId, kind: &'static str) -> Headers<'static> {
    let mut meta = Headers::new();
    meta.push(socket::OP, socket::OP_SUBSCRIBE);
    meta.push(socket::SUB, sub.to_string());
    meta.push(socket::GROUP, group.to_string());
    meta.push(socket::KIND, kind);
    meta
}

pub(crate) fn unsubscribe_document(sub: &str) -> Vec<u8> {
    let mut meta = Headers::new();
    meta.push(socket::OP, socket::OP_UNSUBSCRIBE);
    meta.push(socket::SUB, sub.to_string());
    control_document(meta)
}

fn control_document(meta: Headers) -> Vec<u8> {
    let mut out = Vec::new();
    write_document(&mut out, &Headers::new(), &meta, &[]);
    out
}

/// One document from the server, sorted by whom it is for.
#[derive(Debug)]
pub(crate) enum Incoming {
    /// The answer to publish `req`. `Err` when this crate cannot read the answer.
    Published {
        req: String,
        published: Result<Published, String>,
    },
    /// Publish `req` failed.
    Refused { req: String, error: ServerError },
    /// An event, or a meta event, for subscription `sub`.
    Delivery { sub: String, event: Event },
    /// Subscription `sub` has ended here, and is to be opened again at `location`.
    Redirect { sub: String, location: String },
    /// The member has opened subscription `sub`. Only a read mode other than `local` gets this.
    Subscribed { sub: String },
    /// A document of an operation that this crate does not know. It concerns nothing this crate
    /// is waiting for.
    Ignored(String),
}

/// Sorts `doc`. An `Err` is a document that breaks the protocol.
pub(crate) fn read(doc: &Document) -> Result<Incoming, String> {
    let headers = &doc.headers;
    let sub = headers.get(socket::SUB).map(str::to_string);
    let req = headers.get(socket::REQ).map(str::to_string);
    let Some(op) = headers.get(socket::OP) else {
        let sub = sub.ok_or("an event document has no es-meta-sub")?;
        return Ok(Incoming::Delivery {
            sub,
            event: delivered_event(doc)?,
        });
    };
    let meta = match op {
        socket::OP_PUBLISHED => {
            let req = req.ok_or("a published document has no es-meta-req")?;
            return Ok(Incoming::Published {
                req,
                published: published(doc),
            });
        }
        socket::OP_ERROR => {
            let error = server_error(doc)?;
            return Ok(match (sub, req) {
                (Some(sub), _) => Incoming::Delivery {
                    sub,
                    event: Event::Meta(MetaEvent::Error(error)),
                },
                (None, Some(req)) => Incoming::Refused { req, error },
                // Everything this crate sends names a request or subscription. An error that
                // names neither means that the server could not read one of our documents, and
                // its sender would wait forever, so treat it as a protocol error.
                (None, None) => {
                    return Err(format!("the server could not read a document: {error}"))
                }
            });
        }
        socket::OP_REDIRECT => {
            let sub = sub.ok_or("a redirect document has no es-meta-sub")?;
            let location = headers
                .get(socket::LOCATION)
                .ok_or("a redirect document has no location")?
                .to_string();
            return Ok(Incoming::Redirect { sub, location });
        }
        socket::OP_SUBSCRIBED => {
            let sub = sub.ok_or("a subscribed document has no es-meta-sub")?;
            return Ok(Incoming::Subscribed { sub });
        }
        socket::OP_CAUGHT_UP => MetaEvent::CaughtUp,
        socket::OP_CURRENT_ROWS => MetaEvent::CurrentRows,
        socket::OP_END => MetaEvent::End,
        socket::OP_EVENT_EXPIRED => event_expired(doc)?,
        other => return Ok(Incoming::Ignored(format!("unknown es-meta-op {other:?}"))),
    };
    let sub = sub.ok_or_else(|| format!("a {op} document has no es-meta-sub"))?;
    Ok(Incoming::Delivery {
        sub,
        event: Event::Meta(meta),
    })
}

/// An `event-expired` document's [`MetaEvent::EventExpired`].
fn event_expired(doc: &Document) -> Result<MetaEvent, String> {
    let headers = &doc.headers;
    Ok(MetaEvent::EventExpired {
        id: event_id(headers)?,
        topic: required(headers, wire::ES_TOPIC)?.to_string(),
        index: number(socket::LOG_INDEX, required(headers, socket::LOG_INDEX)?)?,
        part: number(socket::PART, required(headers, socket::PART)?)?,
    })
}

/// The `es-id` of a document about one event.
fn event_id(headers: &Headers) -> Result<Uuid, String> {
    let id = required(headers, wire::ES_ID)?;
    Uuid::parse_str(id).map_err(|_| format!("an event's es-id {id:?} is not a UUID"))
}

/// An event document, as a [`Event::System`] or [`Event::User`].
fn delivered_event(doc: &Document) -> Result<Event, String> {
    let mut headers = Headers::new();
    let mut log = LogFields::default();
    for (name, value) in doc.content() {
        match name {
            socket::LOG_INDEX => log.log_index = Some(number(name, value)?),
            socket::PART => log.part = Some(number(name, value)?),
            socket::INGESTED_AT => log.ingested_at = Some(number(name, value)?),
            socket::DELETE_AFTER => log.delete_after = Some(number(name, value)?),
            name if name.starts_with(wire::ES_META_PREFIX) => {}
            name => headers.push(name.to_string(), value.to_string()),
        }
    }
    let kind = required(&headers, wire::ES_EVENT_KIND)?.to_string();
    let id = event_id(&headers)?;
    required(&headers, wire::ES_TOPIC)?;
    let body = doc.body.to_vec();
    Ok(match SystemKind::parse(&kind) {
        Some(system) => Event::System(LogEvent::delivered(system, id, headers, body, log)),
        None => {
            let user = UserKind::new(kind.as_str()).unwrap_or_else(|_| UserKind::logged(kind));
            Event::User(LogEvent::delivered(user, id, headers, body, log))
        }
    })
}

fn required<'h>(headers: &'h Headers, name: &str) -> Result<&'h str, String> {
    headers
        .get(name)
        .ok_or_else(|| format!("an event document has no {name}"))
}

fn number<T: std::str::FromStr>(name: &str, value: &str) -> Result<T, String> {
    value
        .parse()
        .map_err(|_| format!("{name} {value:?} is not a number"))
}

fn server_error(doc: &Document) -> Result<ServerError, String> {
    let headers = &doc.headers;
    Ok(ServerError {
        code: ErrorCode::parse(headers.get(socket::CODE).unwrap_or_default()),
        message: String::from_utf8_lossy(&doc.body).into_owned(),
        log_index: optional_number(headers, socket::LOG_INDEX)?,
        part: optional_number(headers, socket::PART)?,
    })
}

fn optional_number<T: std::str::FromStr>(
    headers: &Headers,
    name: &str,
) -> Result<Option<T>, String> {
    headers.get(name).map(|v| number(name, v)).transpose()
}

/// A `published` document's outcomes.
fn published(doc: &Document) -> Result<Published, String> {
    let group = doc
        .headers
        .get(socket::GROUP)
        .ok_or("a published document has no es-meta-group")?;
    let group = group
        .parse()
        .map_err(|_| format!("es-meta-group {group:?} is not a UUID"))?;
    let content_type = doc
        .headers
        .get(wire::CONTENT_TYPE)
        .ok_or("a published document has no content-type")?;
    let parts = wire::decode_mixed(content_type, &doc.body).map_err(|e| e.to_string())?;
    let parts = parts
        .iter()
        .map(|part| part_outcome(&part.headers))
        .collect::<Result<_, _>>()?;
    Ok(Published { group, parts })
}

fn part_outcome(headers: &Headers) -> Result<PartOutcome, String> {
    let id = headers.get(wire::ES_ID).ok_or("an outcome has no es-id")?;
    let id = Uuid::parse_str(id).map_err(|_| format!("an outcome's es-id {id:?} is not a UUID"))?;
    let position = match headers.get(wire::ES_POSITIONS) {
        Some(raw) => serde_json::from_str::<Vec<PositionEntry>>(raw)
            .map_err(|e| format!("an outcome's es-positions does not parse: {e}"))?
            .into_iter()
            .next(),
        None => None,
    };
    let outcome = match headers.get(wire::ES_OUTCOME) {
        Some("applied") => Outcome::Applied { position },
        Some("duplicate") => Outcome::Duplicate { position },
        Some("rejected") => {
            let reason = headers.get(wire::ES_REASON).unwrap_or_default();
            Outcome::Rejected {
                reason: wire::percent_decode(reason)?,
            }
        }
        other => return Err(format!("an outcome has es-outcome {other:?}")),
    };
    Ok(PartOutcome { id, outcome })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::Since;
    use crate::event::event;
    use crate::event::project_event;
    use wire::Part;

    const GROUP: &str = "019f6923-0000-7000-8000-0000000000e1";

    fn group() -> GroupId {
        GROUP.parse().expect("a UUID")
    }

    fn document(headers: &[(&str, &str)], meta: &[(&str, &str)], body: &[u8]) -> Document {
        let mut h = Headers::new();
        for (name, value) in headers {
            h.push(name.to_string(), value.to_string());
        }
        let mut m = Headers::new();
        for (name, value) in meta {
            m.push(name.to_string(), value.to_string());
        }
        let mut out = Vec::new();
        write_document(&mut out, &h, &m, body);
        Document::parse(&out).expect("a document")
    }

    fn user(kind: &str) -> Publishable {
        event(UserKind::new(kind).expect("a user kind"), "t")
            .body("x")
            .ttl(None)
            .build()
            .expect("a built event")
            .into()
    }

    #[test]
    fn one_event_is_published_unwrapped() {
        let event = user("k");
        let doc = Document::parse(&publish_document(
            "r1",
            group(),
            std::slice::from_ref(&event),
        ))
        .expect("a document");
        assert_eq!(doc.headers.get(socket::OP), Some("publish"));
        assert_eq!(doc.headers.get(socket::REQ), Some("r1"));
        assert_eq!(doc.headers.get(socket::GROUP), Some(GROUP));
        let id = event.id().to_string();
        assert_eq!(doc.headers.get(wire::ES_ID), Some(id.as_str()));
        assert_eq!(&doc.body[..], b"x");
    }

    /// The server rebuilds the message from the document's non-meta headers and body, as
    /// `api`'s `ws::publish` does, and decodes it as a bundle.
    #[test]
    fn several_events_are_published_as_one_envelope() {
        let events = vec![
            user("a"),
            project_event("widgets", Uuid::now_v7(), 3)
                .build()
                .expect("a projection write")
                .into(),
        ];
        let doc = Document::parse(&publish_document("r2", group(), &events)).expect("a document");
        let mut headers = Headers::new();
        for (name, value) in doc.content() {
            if !name.starts_with(wire::ES_META_PREFIX) {
                headers.push(name.to_string(), value.to_string());
            }
        }
        let message = wire::compose_message(&headers, &doc.body);
        let bundle = wire::decode(&message).expect("a bundle");
        let expected: Vec<Part> = events.iter().map(Publishable::part).collect();
        assert_eq!(bundle.parts, expected);
    }

    #[test]
    fn a_subscribe_names_its_scope_consumer_and_bounds() {
        let options = SubscribeOptions {
            since: Some(Since {
                index: 4,
                part: Some(1),
            }),
            until: Some(Until::Index(9)),
            length: Some(2),
            expiries: true,
            ..Default::default()
        };
        let consumer = Uuid::now_v7();
        let doc = Document::parse(&subscribe_document(
            "s1",
            group(),
            consumer,
            &Scope::Topic("orders".to_string()),
            &options,
        ))
        .expect("a document");
        let content: Vec<_> = doc.content().collect();
        let consumer = consumer.to_string();
        assert_eq!(
            content,
            [
                ("es-meta-op", "subscribe"),
                ("es-meta-sub", "s1"),
                ("es-meta-group", GROUP),
                ("es-meta-kind", "events"),
                ("es-meta-consumer", consumer.as_str()),
                ("es-meta-topic", "orders"),
                ("es-meta-since", "4"),
                ("es-meta-since-part", "1"),
                ("es-meta-until", "9"),
                ("es-meta-length", "2"),
                ("es-meta-expiries", "true"),
            ]
        );

        let doc = Document::parse(&subscribe_document(
            "s2",
            group(),
            Uuid::nil(),
            &Scope::WholeGroup,
            &SubscribeOptions::default(),
        ))
        .expect("a document");
        assert_eq!(doc.headers.get(socket::KIND), Some("events"));
        let nil = Uuid::nil().to_string();
        assert_eq!(doc.headers.get(socket::CONSUMER), Some(nil.as_str()));
        assert!(!doc.headers.contains(socket::TOPIC));
        assert!(!doc.headers.contains(socket::SINCE));
    }

    #[test]
    fn a_subscribe_to_rows_names_its_projection_type_and_no_consumer() {
        let doc = Document::parse(&subscribe_rows_document(
            "s3",
            group(),
            "widgets",
            &ReadOptions::default(),
        ))
        .expect("a document");
        let content: Vec<_> = doc.content().collect();
        assert_eq!(
            content,
            [
                ("es-meta-op", "subscribe"),
                ("es-meta-sub", "s3"),
                ("es-meta-group", GROUP),
                ("es-meta-kind", "projections"),
                ("es-meta-topic", "widgets"),
            ]
        );
    }

    #[test]
    fn a_subscribe_names_a_read_mode_and_its_durations() {
        let read = ReadOptions {
            mode: ReadMode::LinearCatchup,
            idle_check: std::time::Duration::from_secs(10),
            catchup_timeout: std::time::Duration::from_secs(20),
        };
        let doc = Document::parse(&subscribe_rows_document("s", group(), "widgets", &read))
            .expect("a document");
        assert_eq!(doc.headers.get(wire::ES_READ_MODE), Some("linear-catchup"));
        assert_eq!(doc.headers.get(wire::ES_READ_IDLE_CHECK), Some("PT10S"));
        assert_eq!(
            doc.headers.get(wire::ES_READ_CATCHUP_TIMEOUT),
            Some("PT20S")
        );
    }

    #[test]
    fn an_until_time_is_sent_as_rfc_3339() {
        let at = chrono::DateTime::from_timestamp_millis(1_757_548_800_123).expect("a time");
        let options = SubscribeOptions {
            until: Some(Until::Time(at)),
            ..Default::default()
        };
        let doc = Document::parse(&subscribe_document(
            "s",
            group(),
            Uuid::nil(),
            &Scope::WholeGroup,
            &options,
        ))
        .expect("a document");
        assert_eq!(
            doc.headers.get(socket::UNTIL),
            Some("2025-09-11T00:00:00.123Z")
        );
    }

    #[test]
    fn an_event_document_becomes_an_event_with_its_log_position() {
        let id = Uuid::now_v7().to_string();
        let doc = document(
            &[
                ("es-event-kind", "order.placed"),
                ("es-id", &id),
                ("es-topic", "orders"),
                ("es-hop-count", "0"),
            ],
            &[
                ("es-meta-log-index", "12"),
                ("es-meta-part", "3"),
                ("es-meta-ingested-at", "1757548800000"),
                ("es-meta-sub", "s1"),
            ],
            b"payload",
        );
        let Ok(Incoming::Delivery {
            sub,
            event: Event::User(event),
        }) = read(&doc)
        else {
            panic!("a user event");
        };
        assert_eq!(sub, "s1");
        assert_eq!(event.kind().as_str(), "order.placed");
        assert_eq!(event.id().to_string(), id);
        assert_eq!(event.topic(), "orders");
        assert_eq!(event.body(), b"payload");
        assert_eq!(event.log_index(), Some(12));
        assert_eq!(event.part(), Some(3));
        assert_eq!(event.ingested_at(), Some(1_757_548_800_000));
        assert_eq!(event.delete_after(), None);
        assert!(event
            .headers()
            .iter()
            .all(|(name, _)| !name.starts_with("es-meta-")));
        assert_eq!(event.headers().get("es-hop-count"), Some("0"));
    }

    #[test]
    fn kinds_sort_events_into_system_and_user() {
        let id = Uuid::now_v7().to_string();
        for (kind, system) in [
            ("projection-entry.upserted", true),
            ("topic.created", true),
            ("some.kind", false),
            // Logged before the prefix was reserved.
            ("es.subscription.end", false),
        ] {
            let doc = document(
                &[("es-event-kind", kind), ("es-id", &id), ("es-topic", "t")],
                &[("es-meta-sub", "s")],
                b"",
            );
            let Ok(Incoming::Delivery { event, .. }) = read(&doc) else {
                panic!("a delivery");
            };
            assert_eq!(event.kind(), kind);
            assert_eq!(matches!(event, Event::System(_)), system, "{kind}");
            assert_eq!(matches!(event, Event::User(_)), !system, "{kind}");
        }
    }

    #[test]
    fn an_event_expired_document_becomes_a_meta_event() {
        let id = Uuid::now_v7();
        let id_text = id.to_string();
        let doc = document(
            &[("es-id", &id_text), ("es-topic", "orders")],
            &[
                ("es-meta-op", "event-expired"),
                ("es-meta-sub", "s"),
                ("es-meta-log-index", "7"),
                ("es-meta-part", "2"),
            ],
            b"",
        );
        let Ok(Incoming::Delivery { sub, event }) = read(&doc) else {
            panic!("a delivery");
        };
        assert_eq!(sub, "s");
        assert_eq!(event.kind(), "es.subscription.event-expired");
        assert_eq!(
            event,
            Event::Meta(MetaEvent::EventExpired {
                id,
                topic: "orders".to_string(),
                index: 7,
                part: 2,
            })
        );
    }

    #[test]
    fn control_documents_become_meta_events() {
        for (op, meta) in [
            ("caught-up", MetaEvent::CaughtUp),
            ("current-rows", MetaEvent::CurrentRows),
            ("end", MetaEvent::End),
        ] {
            let doc = document(&[], &[("es-meta-op", op), ("es-meta-sub", "s")], b"");
            let Ok(Incoming::Delivery { sub, event }) = read(&doc) else {
                panic!("a delivery for {op}");
            };
            assert_eq!(sub, "s");
            assert_eq!(event, Event::Meta(meta));
        }

        let doc = document(
            &[],
            &[
                ("es-meta-op", "error"),
                ("es-meta-code", "lagged"),
                ("es-meta-sub", "s"),
                ("es-meta-log-index", "7"),
                ("es-meta-part", "0"),
            ],
            b"fell behind",
        );
        let Ok(Incoming::Delivery { event, .. }) = read(&doc) else {
            panic!("a delivery");
        };
        assert_eq!(
            event,
            Event::Meta(MetaEvent::Error(ServerError {
                code: ErrorCode::Lagged,
                message: "fell behind".to_string(),
                log_index: Some(7),
                part: Some(0),
            }))
        );
        assert_eq!(event.kind(), "es.subscription.error");
    }

    #[test]
    fn an_error_about_a_publish_refuses_it() {
        let doc = document(
            &[],
            &[
                ("es-meta-op", "error"),
                ("es-meta-code", "unknown-group"),
                ("es-meta-req", "r1"),
            ],
            b"no such group",
        );
        let Ok(Incoming::Refused { req, error }) = read(&doc) else {
            panic!("a refusal");
        };
        assert_eq!(req, "r1");
        assert_eq!(error.code, ErrorCode::UnknownGroup);
        assert_eq!(error.message, "no such group");
    }

    #[test]
    fn a_published_document_lists_each_outcome() {
        let applied = Uuid::now_v7();
        let rejected = Uuid::now_v7();
        let position = PositionEntry {
            group: group(),
            index: 5,
            part: 0,
            topic: "t".to_string(),
            observed_at: 1,
            group_observed_at: 1,
        };
        let mut first = Headers::new();
        first.push(wire::ES_ID, applied.to_string());
        first.push(wire::ES_OUTCOME, "applied");
        first.push(
            wire::ES_POSITIONS,
            serde_json::to_string(&[&position]).expect("json"),
        );
        let mut second = Headers::new();
        second.push(wire::ES_ID, rejected.to_string());
        second.push(wire::ES_OUTCOME, "rejected");
        second.push(wire::ES_REASON, wire::percent_encode("no: reason"));
        let mut third = Headers::new();
        third.push(wire::ES_ID, applied.to_string());
        third.push(wire::ES_OUTCOME, "duplicate");
        third.push(
            wire::ES_POSITIONS,
            serde_json::to_string(&[&position]).expect("json"),
        );
        let (content_type, body) = wire::encode_mixed(&[
            Part::new(first, &b""[..]),
            Part::new(second, &b""[..]),
            Part::new(third, &b""[..]),
        ]);
        let doc = document(
            &[("content-type", &content_type)],
            &[
                ("es-meta-op", "published"),
                ("es-meta-req", "r1"),
                ("es-meta-group", GROUP),
            ],
            &body,
        );
        let Ok(Incoming::Published { req, published }) = read(&doc) else {
            panic!("a published");
        };
        assert_eq!(req, "r1");
        assert_eq!(
            published,
            Ok(Published {
                group: group(),
                parts: vec![
                    PartOutcome {
                        id: applied,
                        outcome: Outcome::Applied {
                            position: Some(position.clone())
                        },
                    },
                    PartOutcome {
                        id: rejected,
                        outcome: Outcome::Rejected {
                            reason: "no: reason".to_string()
                        },
                    },
                    PartOutcome {
                        id: applied,
                        outcome: Outcome::Duplicate {
                            position: Some(position)
                        },
                    },
                ],
            })
        );
        let published = published.expect("readable");
        assert_eq!(published.rejected().map(|part| part.id), Some(rejected));
        assert!(matches!(
            published.into_result(),
            Err(crate::PublishError::Rejected(_))
        ));
    }

    #[test]
    fn a_lagged_error_with_a_bad_position_breaks_the_protocol() {
        let doc = document(
            &[],
            &[
                ("es-meta-op", "error"),
                ("es-meta-code", "lagged"),
                ("es-meta-sub", "s"),
                ("es-meta-log-index", "seven"),
            ],
            b"",
        );
        assert!(read(&doc).is_err());
    }

    /// The server sends this when it cannot read a document, so the request in it is lost.
    #[test]
    fn an_error_about_nothing_breaks_the_protocol() {
        let doc = document(
            &[],
            &[("es-meta-op", "error"), ("es-meta-code", "malformed")],
            b"bytes follow the Content-Length",
        );
        let read = read(&doc);
        assert!(
            matches!(&read, Err(why) if why.contains("Content-Length")),
            "{read:?}"
        );
    }

    #[test]
    fn an_event_document_without_a_subscription_breaks_the_protocol() {
        let doc = document(
            &[
                ("es-event-kind", "k"),
                ("es-id", &Uuid::now_v7().to_string()),
                ("es-topic", "t"),
            ],
            &[],
            b"",
        );
        assert!(read(&doc).is_err());
    }
}
