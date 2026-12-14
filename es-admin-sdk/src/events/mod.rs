//! The Events tab: one view with a mode selector, built from a reusable event card.
//!
//! [`view`] is the [`View`](crate::View) to mount. Its routes return HTML fragments:
//!
//! - `GET /` is the tab itself: a form that chooses the group, topic and mode, an empty result
//!   list, a shared `<dialog>`, and a small script for keyboard navigation.
//! - `GET /cards` lists cards. `mode=linear` lists the topic's events in log order. `mode=links`
//!   with `of={event id}` lists the events that link to that event, under `key` or any key;
//!   with `root=1` as well, it shows that event itself as one card instead.
//! - `GET /card` shows one event, looked up by id. A header link on a card opens the linked
//!   event here, into the dialog.
//!
//! The group, topic and mode travel in the query string, so every fragment can be fetched
//! alone. A fragment that cannot be produced, such as a lookup that finds nothing or an
//! instance that cannot be reached, is a small error item with status 200, because HTMX does not
//! swap the body of an error status into the page.
//!
//! # The card
//!
//! The `es-event-card` partial (`templates/event_card.hbs`) shows a header (kind, id, topic, log
//! position when known, and each `es-links` entry as a link), a body, and a collapsed children
//! panel. The body is rendered by content type: JSON is pretty-printed, text is shown as is, and
//! anything else is summarized by size. The children panel is a `<details>` whose summary fetches
//! the children the first time it is opened, so a deep chain is never fetched whole.
//!
//! What the children are depends on the mode:
//!
//! - In `linear` mode they are the events that follow this one in the topic's log. A card
//!   with no log position has no children panel.
//! - In `links` mode they are the events that link to this one, under the chosen key or any key.
//!   A link in a card's header opens its target in the dialog with that link key chosen.
//!
//! Neither mode shows a count of children, and a card does not say whether it has any: finding
//! out would take one extra read per card on the page.
//!
//! A header link names only an event id, and a link does not say which topic holds it
//! (`CONTEXT.md`, Link). The dialog first looks in the topic of the card that the link is on,
//! and when it finds nothing there, offers a field to try another topic.
//!
//! # Pagination
//!
//! A list asks for one more event than it shows. When the extra one is there, the list shows
//! only [`PAGE_SIZE`] and ends with a "load more" control. In linear mode its cursor is the last
//! shown event's log position, and the instance reads from there, in log order. In `links` mode
//! the instance's reverse-link read has no page bounds and does not report log positions, so the
//! admin UI reads the whole list in the instance's position order and its cursor is the last
//! shown event's id (and link key).
//!
//! # Provenance
//!
//! An event read over the WebSocket carries its `es-positions` and `es-hop-count`, and its card
//! lists them, with the lag at each hop. The plain-HTTP reads do not return those headers
//! ([`reader`] explains), so a card in `links` mode or in the dialog has no provenance. The list
//! stays in the order the event carries it, and a negative lag is shown as clock skew.

mod reader;

use std::collections::BTreeMap;

use axum::extract::OriginalUri;
use axum::extract::Query;
use axum::extract::State;
use axum::http::Uri;
use axum::response::Html;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use event_sorcerer_client_sdk::GroupId;
use event_sorcerer_client_sdk::PositionEntry;
use serde::Deserialize;
use serde::Serialize;

use self::reader::Card;
use self::reader::EventReader;
use self::reader::LogPosition;
use self::reader::ReadError;
use self::reader::UpstreamReader;
use crate::templates::Templates;
use crate::Upstream;
use crate::View;

/// How many cards a list shows before "load more".
pub const PAGE_SIZE: usize = 20;

/// The longest body that a card shows in full, in bytes.
const MAX_BODY_SHOWN: usize = 64 * 1024;

/// The Events tab, reading from `upstream`. Mount it with [`AdminUi::mount`](crate::AdminUi::mount).
pub fn view(upstream: &Upstream) -> View {
    View::new(
        "Events",
        "events",
        router(UpstreamReader::new(upstream.clone())),
    )
}

#[derive(Clone)]
struct Shared<R> {
    reader: R,
    templates: Templates,
}

fn router<R: EventReader>(reader: R) -> Router {
    Router::new()
        .route("/", get(index::<R>))
        .route("/cards", get(cards::<R>))
        .route("/card", get(card::<R>))
        .with_state(Shared {
            reader,
            templates: Templates::new(),
        })
}

/// Which events a card's children are.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Mode {
    Linear,
    /// Events that link to the card's event, under this key or, with `None`, under any key.
    Links(Option<String>),
}

impl Mode {
    fn parse(mode: &str, key: Option<&str>) -> Result<Mode, String> {
        match mode {
            "" | "linear" => Ok(Mode::Linear),
            "links" => Ok(Mode::Links(key.map(str::to_owned))),
            other => Err(format!("unknown mode {other:?}; use linear or links")),
        }
    }
}

/// A query parameter that a form leaves blank is no parameter.
fn nonempty(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|value| !value.is_empty())
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct CardsQuery {
    group: String,
    topic: String,
    mode: Option<String>,
    key: Option<String>,
    /// In `links` mode, the event whose linkers to list.
    of: Option<String>,
    /// In `links` mode, show `of` itself instead of its linkers.
    root: Option<String>,
    /// The last event of the previous page: a log position (`index.part`) in `linear` mode, an
    /// event id in `links` mode.
    after: Option<String>,
    /// In `links` mode, the link key that `after` matched under.
    after_key: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct CardQuery {
    group: String,
    topic: String,
    id: String,
    mode: Option<String>,
    key: Option<String>,
}

/// What a handler needs to build the URLs inside a fragment.
struct Context<'a> {
    /// The path that this view is mounted at, with no trailing slash.
    base: &'a str,
    group: &'a str,
    mode: &'a Mode,
}

/// The URL of the page of `topic`'s events that follow `position` in log order.
fn linear_after_url(base: &str, group: &str, topic: &str, position: LogPosition) -> String {
    url(
        base,
        "cards",
        &[
            ("group", group),
            ("topic", topic),
            ("mode", "linear"),
            ("after", &position.to_string()),
        ],
    )
}

fn url(base: &str, route: &str, pairs: &[(&str, &str)]) -> String {
    let query = form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    format!("{base}/{route}?{query}")
}

#[derive(Serialize)]
struct LinkView {
    key: String,
    href: String,
}

#[derive(Serialize)]
struct BodyView {
    /// The body as text, or empty when it is shown as a summary.
    text: String,
    summary: String,
}

#[derive(Serialize)]
struct PositionView {
    group: String,
    topic: String,
    index: u64,
    part: u32,
    observed_at: i64,
    group_observed_at: i64,
    /// `observed_at` less `group_observed_at`.
    lag_ms: i64,
    /// The lag is negative, which two clocks that disagree can cause.
    skew: bool,
}

#[derive(Serialize)]
struct ProvenanceView {
    count: usize,
    hop_count: Option<String>,
    hop_note: Option<String>,
    positions: Vec<PositionView>,
}

#[derive(Serialize)]
struct CardView {
    id: String,
    topic: String,
    kind: String,
    log_position: Option<String>,
    link_key: Option<String>,
    links: Vec<LinkView>,
    provenance: Option<ProvenanceView>,
    body: BodyView,
    children_url: Option<String>,
    children_label: String,
}

#[derive(Serialize)]
struct CardsPage {
    cards: Vec<CardView>,
    more_url: Option<String>,
    empty: bool,
}

fn body_view(card: &Card) -> BodyView {
    let summary = |text: String| BodyView {
        text: String::new(),
        summary: text,
    };
    if card.body.is_empty() {
        return summary("(no body)".to_owned());
    }
    let content_type = card.content_type.as_deref().unwrap_or_default();
    let lower = content_type.to_ascii_lowercase();
    let is_json = lower.contains("json");
    let is_text = content_type.is_empty() || lower.starts_with("text/") || is_json;
    let text = if is_text {
        std::str::from_utf8(&card.body).ok()
    } else {
        None
    };
    let Some(text) = text else {
        let what = if content_type.is_empty() {
            "binary data"
        } else {
            content_type
        };
        return summary(format!("{} bytes of {what}", card.body.len()));
    };
    let mut shown = if is_json {
        serde_json::from_str::<serde_json::Value>(text)
            .ok()
            .and_then(|value| serde_json::to_string_pretty(&value).ok())
            .unwrap_or_else(|| text.to_owned())
    } else {
        text.to_owned()
    };
    let total = shown.len();
    if total > MAX_BODY_SHOWN {
        let mut end = MAX_BODY_SHOWN;
        while !shown.is_char_boundary(end) {
            end -= 1;
        }
        shown.truncate(end);
        shown.push_str(&format!("\n... shown {end} of {total} bytes"));
    }
    BodyView {
        text: shown,
        summary: String::new(),
    }
}

fn position_view(entry: &PositionEntry) -> PositionView {
    let lag_ms = entry.observed_at.saturating_sub(entry.group_observed_at);
    PositionView {
        group: entry.group.to_string(),
        topic: entry.topic.clone(),
        index: entry.index,
        part: entry.part,
        observed_at: entry.observed_at,
        group_observed_at: entry.group_observed_at,
        lag_ms,
        skew: lag_ms < 0,
    }
}

fn provenance_view(card: &Card) -> Option<ProvenanceView> {
    if card.positions.is_none() && card.hop_count.is_none() {
        return None;
    }
    let positions: Vec<PositionView> = card.positions.iter().flatten().map(position_view).collect();
    let hop_note = card
        .hop_count
        .as_deref()
        .and_then(|hops| match hops.parse::<u64>() {
            Ok(hops) if hops.saturating_add(1) == positions.len() as u64 => None,
            Ok(hops) => Some(format!(
                "es-hop-count is {hops}, so {} positions would be expected, but {} are listed. A \
             hop may have dropped some, or merged alternate paths may have added some.",
                hops.saturating_add(1),
                positions.len()
            )),
            Err(_) => Some(format!("es-hop-count {hops:?} is not a number.")),
        });
    Some(ProvenanceView {
        count: positions.len(),
        hop_count: card.hop_count.clone(),
        hop_note,
        positions,
    })
}

fn card_view(ctx: &Context<'_>, card: &Card) -> CardView {
    let links = card
        .links
        .iter()
        .map(|(key, target)| LinkView {
            key: key.clone(),
            href: url(
                ctx.base,
                "card",
                &[
                    ("group", ctx.group),
                    ("topic", &card.topic),
                    ("id", target),
                    ("mode", "links"),
                    ("key", key),
                ],
            ),
        })
        .collect();
    let (children_url, children_label) = match ctx.mode {
        Mode::Linear => (
            card.log
                .map(|position| linear_after_url(ctx.base, ctx.group, &card.topic, position)),
            "next events".to_owned(),
        ),
        Mode::Links(key) => {
            let mut pairs = vec![
                ("group", ctx.group),
                ("topic", card.topic.as_str()),
                ("mode", "links"),
                ("of", card.id.as_str()),
            ];
            if let Some(key) = key {
                pairs.push(("key", key));
            }
            let label = match key {
                Some(key) => format!("events that link here under {key}"),
                None => "events that link here".to_owned(),
            };
            (Some(url(ctx.base, "cards", &pairs)), label)
        }
    };
    CardView {
        id: card.id.clone(),
        topic: card.topic.clone(),
        kind: card.kind.clone(),
        log_position: card.log.map(|position| position.to_string()),
        link_key: card.link_key.clone(),
        links,
        provenance: provenance_view(card),
        body: body_view(card),
        children_url,
        children_label,
    }
}

fn render<T: Serialize>(templates: &Templates, name: &str, data: &T) -> Response {
    match templates.render(name, data) {
        Ok(html) => Html(html).into_response(),
        Err(e) => {
            tracing::error!(error = %e, template = name, "cannot render the events fragment");
            // Status 200 and a fixed fragment, because HTMX does not swap an error status.
            Html(r#"<li class="es-error">Cannot render this page.</li>"#).into_response()
        }
    }
}

fn message(templates: &Templates, text: impl Into<String>) -> Response {
    #[derive(Serialize)]
    struct Message {
        text: String,
    }
    render(templates, "event_message", &Message { text: text.into() })
}

fn read_failed(templates: &Templates, e: &ReadError) -> Response {
    tracing::warn!(error = %e, "cannot read events from the instance");
    message(templates, format!("Cannot read events: {e}"))
}

fn parse_group(group: &str) -> Result<GroupId, String> {
    GroupId::parse_str(group).map_err(|_| format!("{group:?} is not a group id (a UUID)"))
}

/// The path that this view is mounted at, with no trailing slash.
fn mount_base(original: &OriginalUri, uri: &Uri) -> String {
    crate::mount_prefix(original.0.path(), uri.path()).to_owned()
}

async fn index<R: EventReader>(
    State(shared): State<Shared<R>>,
    original: OriginalUri,
    uri: Uri,
) -> Response {
    let data = BTreeMap::from([("base", mount_base(&original, &uri))]);
    render(&shared.templates, "events", &data)
}

async fn cards<R: EventReader>(
    State(shared): State<Shared<R>>,
    original: OriginalUri,
    uri: Uri,
    Query(query): Query<CardsQuery>,
) -> Response {
    let templates = &shared.templates;
    let group = match parse_group(&query.group) {
        Ok(group) => group,
        Err(e) => return message(templates, e),
    };
    if query.topic.is_empty() {
        return message(templates, "Choose a topic.");
    }
    let mode = match Mode::parse(
        query.mode.as_deref().unwrap_or("linear"),
        nonempty(&query.key),
    ) {
        Ok(mode) => mode,
        Err(e) => return message(templates, e),
    };
    let base = mount_base(&original, &uri);
    let group_text = group.to_string();
    let ctx = Context {
        base: &base,
        group: &group_text,
        mode: &mode,
    };
    let topic = query.topic.as_str();

    let (shown, more_url) = match &mode {
        Mode::Linear => {
            let after = match nonempty(&query.after).map(str::parse::<LogPosition>) {
                Some(Ok(after)) => Some(after),
                Some(Err(e)) => return message(templates, e),
                None => None,
            };
            let mut found = match shared.reader.page(group, topic, after, PAGE_SIZE + 1).await {
                Ok(found) => found,
                Err(e) => return read_failed(templates, &e),
            };
            let has_more = found.len() > PAGE_SIZE;
            found.truncate(PAGE_SIZE);
            let last_position = found.last().and_then(|card| card.log);
            if has_more && last_position.is_none() {
                tracing::warn!(
                    topic,
                    "the last card of a page has no log position, so \"load more\" is left out"
                );
            }
            let more_url = last_position
                .filter(|_| has_more)
                .map(|position| linear_after_url(&base, &group_text, topic, position));
            (found, more_url)
        }
        Mode::Links(key) => {
            let Some(of) = nonempty(&query.of) else {
                return message(
                    templates,
                    "Links mode needs the id of an event to start from.",
                );
            };
            if nonempty(&query.root).is_some() {
                return match shared.reader.entry(group, topic, of).await {
                    Ok(Some(card)) => page(templates, &ctx, vec![card], None),
                    Ok(None) => message(templates, format!("No event {of} in topic {topic}.")),
                    Err(e) => read_failed(templates, &e),
                };
            }
            let all = match shared.reader.links(group, topic, of, key.as_deref()).await {
                Ok(Some(all)) => all,
                Ok(None) => {
                    return message(templates, format!("No event {of} in topic {topic}."));
                }
                Err(e) => return read_failed(templates, &e),
            };
            let start = match nonempty(&query.after) {
                None => 0,
                Some(after) => {
                    let after_key = nonempty(&query.after_key);
                    match all
                        .iter()
                        .position(|card| card.id == after && card.link_key.as_deref() == after_key)
                    {
                        Some(at) => at + 1,
                        None => {
                            return message(
                                templates,
                                "The list changed since this page was loaded; reload it.",
                            );
                        }
                    }
                }
            };
            let remaining = &all[start..];
            let shown = remaining[..remaining.len().min(PAGE_SIZE)].to_vec();
            let more_url = (remaining.len() > PAGE_SIZE)
                .then(|| shown.last())
                .flatten()
                .map(|last| {
                    let mut pairs = vec![
                        ("group", group_text.as_str()),
                        ("topic", topic),
                        ("mode", "links"),
                        ("of", of),
                        ("after", last.id.as_str()),
                    ];
                    if let Some(key) = key {
                        pairs.push(("key", key));
                    }
                    if let Some(after_key) = &last.link_key {
                        pairs.push(("after_key", after_key));
                    }
                    url(&base, "cards", &pairs)
                });
            (shown, more_url)
        }
    };
    page(templates, &ctx, shown, more_url)
}

fn page(
    templates: &Templates,
    ctx: &Context<'_>,
    cards: Vec<Card>,
    more_url: Option<String>,
) -> Response {
    let data = CardsPage {
        empty: cards.is_empty(),
        cards: cards.iter().map(|card| card_view(ctx, card)).collect(),
        more_url,
    };
    render(templates, "event_cards", &data)
}

async fn card<R: EventReader>(
    State(shared): State<Shared<R>>,
    original: OriginalUri,
    uri: Uri,
    Query(query): Query<CardQuery>,
) -> Response {
    let templates = &shared.templates;
    let group = match parse_group(&query.group) {
        Ok(group) => group,
        Err(e) => return message(templates, e),
    };
    if query.id.is_empty() {
        return message(templates, "No event id was given.");
    }
    let mode_name = query.mode.as_deref().unwrap_or("links");
    let mode = match Mode::parse(mode_name, nonempty(&query.key)) {
        Ok(mode) => mode,
        Err(e) => return message(templates, e),
    };
    let base = mount_base(&original, &uri);
    let group_text = group.to_string();
    match shared.reader.entry(group, &query.topic, &query.id).await {
        Ok(Some(found)) => {
            let ctx = Context {
                base: &base,
                group: &group_text,
                mode: &mode,
            };
            page(templates, &ctx, vec![found], None)
        }
        Ok(None) => {
            #[derive(Serialize)]
            struct Miss<'a> {
                text: String,
                action: String,
                group: &'a str,
                id: &'a str,
                mode: &'a str,
                key: &'a str,
            }
            let miss = Miss {
                text: format!(
                    "No event {} in topic {:?}. A link names only an event id, so the topic it \
                     is in may be another one.",
                    query.id, query.topic
                ),
                action: format!("{base}/card"),
                group: &group_text,
                id: &query.id,
                mode: mode_name,
                key: nonempty(&query.key).unwrap_or_default(),
            };
            render(templates, "event_miss", &miss)
        }
        Err(e) => read_failed(templates, &e),
    }
}

#[cfg(test)]
mod tests;
