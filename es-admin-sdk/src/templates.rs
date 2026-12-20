//! The `handlebars` templates, embedded in the binary so that the crate reads no files at run
//! time.
//!
//! - `layout` is the base layout partial: the page shell that loads HTMX and `htmx-ext-ws`,
//!   connects to the live-update socket, and holds the navigation, the upstream status and the
//!   `<main id="es-view">` region. A page fills it with `{{#> layout}}...{{/layout}}`.
//! - `status` is the upstream status element, rendered into the layout and, with
//!   `hx-swap-oob`, sent over the socket when a socket opens and whenever the status changes.
//! - `shell` is the page at `/`.
//! - `es-event-card` is the partial that renders one event as a card: a header, a body and a
//!   lazy children panel. `event_cards` renders a list of them with a "load more" control, and
//!   `events` is the Events tab's own page. See [`crate::events`].

use std::sync::Arc;

use handlebars::Handlebars;
use handlebars::RenderError;
use serde::Serialize;

use crate::UpstreamStatus;

#[derive(Clone)]
pub(crate) struct Templates(Arc<Handlebars<'static>>);

#[derive(Serialize)]
pub(crate) struct ShellPage<'a> {
    pub title: &'a str,
    /// The path that the router is mounted at, with no trailing slash; empty at the root.
    pub prefix: &'a str,
    pub nav: &'a [NavEntry],
    pub upstream: StatusView,
}

#[derive(Clone, Serialize)]
pub(crate) struct NavEntry {
    pub label: String,
    pub path: String,
}

#[derive(Serialize)]
pub(crate) struct StatusView {
    state: &'static str,
    text: String,
    oob: bool,
}

impl StatusView {
    /// The view of `status`. `oob` marks it for an out-of-band swap, for sending over the socket.
    pub fn new(status: &UpstreamStatus, oob: bool) -> Self {
        let (state, text) = match status {
            UpstreamStatus::Connecting => ("connecting", "connecting to the instance".to_owned()),
            UpstreamStatus::Retrying(e) => ("retrying", format!("{e}; retrying")),
            UpstreamStatus::Failed(e) => ("failed", e.to_string()),
            UpstreamStatus::Connected(_) => ("connected", "connected to the instance".to_owned()),
        };
        StatusView { state, text, oob }
    }
}

/// Escapes the five characters that can end or open markup. `handlebars`' own escaping also turns
/// `=` into `&#x3D;`, which a browser reads back correctly but which makes URLs in the output
/// hard to read and to test.
fn escape_html(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

impl Templates {
    pub fn new() -> Self {
        let mut handlebars = Handlebars::new();
        handlebars.set_strict_mode(true);
        handlebars.register_escape_fn(escape_html);
        handlebars
            .register_partial("layout", include_str!("../templates/layout.hbs"))
            .expect("the layout template parses");
        handlebars
            .register_partial("status", include_str!("../templates/status.hbs"))
            .expect("the status template parses");
        handlebars
            .register_template_string("shell", include_str!("../templates/shell.hbs"))
            .expect("the shell template parses");
        handlebars
            .register_partial("es-event-card", include_str!("../templates/event_card.hbs"))
            .expect("the event card template parses");
        for (name, source) in [
            ("events", include_str!("../templates/events.hbs")),
            ("event_cards", include_str!("../templates/event_cards.hbs")),
            (
                "event_message",
                include_str!("../templates/event_message.hbs"),
            ),
            ("event_miss", include_str!("../templates/event_miss.hbs")),
        ] {
            handlebars
                .register_template_string(name, source)
                .unwrap_or_else(|e| panic!("the {name} template parses: {e}"));
        }
        Templates(Arc::new(handlebars))
    }

    /// Renders the template registered as `name`.
    pub fn render(&self, name: &str, data: &impl Serialize) -> Result<String, RenderError> {
        self.0.render(name, data)
    }

    pub fn shell(&self, page: &ShellPage<'_>) -> Result<String, RenderError> {
        self.0.render("shell", page)
    }

    pub fn status(&self, status: &StatusView) -> Result<String, RenderError> {
        self.0.render("status", status)
    }
}
