use std::sync::Arc;
use std::sync::Mutex;

use axum::body::Body;
use axum::http::Request;
use axum::http::StatusCode;
use axum::Router;
use event_sorcerer_client_sdk::PositionEntry;
use http_body_util::BodyExt;
use tower::ServiceExt;

use super::reader::Card;
use super::reader::EventReader;
use super::reader::LogPosition;
use super::reader::ReadError;
use super::router;
use super::PAGE_SIZE;

const GROUP: &str = "00000000-0000-7000-8000-000000000001";

/// One `page` call's `after` and `limit`.
type PageCall = (Option<LogPosition>, usize);

/// An in-memory instance. `log` is the one topic's events in log order, `entries` is what a
/// point lookup finds, and `linkers` is `(target id, event that links to it)`.
#[derive(Clone, Default)]
struct Fake {
    log: Vec<Card>,
    entries: Vec<Card>,
    linkers: Vec<(String, Card)>,
    /// Each `page` call's `after` and `limit`.
    pages: Arc<Mutex<Vec<PageCall>>>,
}

impl EventReader for Fake {
    async fn page(
        &self,
        _group: super::GroupId,
        topic: &str,
        after: Option<LogPosition>,
        limit: usize,
    ) -> Result<Vec<Card>, ReadError> {
        self.pages.lock().unwrap().push((after, limit));
        Ok(self
            .log
            .iter()
            .filter(|card| card.topic == topic)
            .filter(|card| {
                let at = card.log.unwrap();
                after.is_none_or(|after| (at.index, at.part) > (after.index, after.part))
            })
            .take(limit)
            .cloned()
            .collect())
    }

    async fn entry(
        &self,
        _group: super::GroupId,
        topic: &str,
        id: &str,
    ) -> Result<Option<Card>, ReadError> {
        Ok(self
            .entries
            .iter()
            .find(|card| card.topic == topic && card.id == id)
            .cloned())
    }

    async fn links(
        &self,
        group: super::GroupId,
        topic: &str,
        id: &str,
        key: Option<&str>,
    ) -> Result<Option<Vec<Card>>, ReadError> {
        if self.entry(group, topic, id).await?.is_none() {
            return Ok(None);
        }
        Ok(Some(
            self.linkers
                .iter()
                .filter(|(target, card)| {
                    target == id && key.is_none_or(|key| card.link_key.as_deref() == Some(key))
                })
                .map(|(_, card)| card.clone())
                .collect(),
        ))
    }
}

fn card(id: &str, topic: &str, index: u64) -> Card {
    Card {
        id: id.to_owned(),
        topic: topic.to_owned(),
        kind: "order.placed".to_owned(),
        content_type: Some("application/json".to_owned()),
        body: br#"{"order":42}"#.to_vec(),
        log: Some(LogPosition { index, part: 0 }),
        ..Card::default()
    }
}

async fn get(fake: Fake, uri: &str) -> (StatusCode, String) {
    get_with(fake, uri).await
}

async fn get_with<R: EventReader>(reader: R, uri: &str) -> (StatusCode, String) {
    // Mounted under a prefix, the way `AdminUi` nests a view.
    let app = Router::new().nest("/admin/events", router(reader));
    let response = app
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

fn count(haystack: &str, needle: &str) -> usize {
    haystack.matches(needle).count()
}

#[tokio::test]
async fn the_tab_has_a_form_a_dialog_and_keyboard_navigation() {
    let (status, html) = get(Fake::default(), "/admin/events").await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains(r##"hx-get="/admin/events/cards""##), "{html}");
    assert!(html.contains(r#"<option value="links">"#), "{html}");
    assert!(html.contains(r#"<dialog id="es-dialog">"#), "{html}");
    assert!(html.contains("ArrowDown"), "{html}");
}

#[tokio::test]
async fn linear_mode_shows_one_page_and_a_cursor_for_the_rest() {
    let fake = Fake {
        log: (1..=(PAGE_SIZE as u64 + 5))
            .map(|i| card(&format!("e{i}"), "orders", i))
            .collect(),
        ..Fake::default()
    };
    let (_, html) = get(
        fake.clone(),
        &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=linear"),
    )
    .await;
    // The page asked for one more than it shows, and showed only a page.
    assert_eq!(fake.pages.lock().unwrap()[0], (None, PAGE_SIZE + 1));
    assert_eq!(count(&html, r#"<li class="es-card""#), PAGE_SIZE, "{html}");
    assert!(
        html.contains(&format!(r#"data-es-id="e{PAGE_SIZE}""#)),
        "{html}"
    );
    assert!(!html.contains(r#"data-es-id="e21""#), "{html}");
    let cursor = format!("after={}.0", PAGE_SIZE);
    assert!(html.contains(&cursor), "{html}");
    assert!(html.contains("load more"), "{html}");

    // Following the cursor gives the rest, and no further cursor.
    let (_, html) = get(
        fake,
        &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=linear&{cursor}"),
    )
    .await;
    assert_eq!(count(&html, r#"<li class="es-card""#), 5, "{html}");
    assert!(html.contains(r#"data-es-id="e21""#), "{html}");
    assert!(!html.contains("load more"), "{html}");
}

#[tokio::test]
async fn a_page_that_just_fits_has_no_cursor() {
    let fake = Fake {
        log: (1..=PAGE_SIZE as u64)
            .map(|i| card(&format!("e{i}"), "orders", i))
            .collect(),
        ..Fake::default()
    };
    let (_, html) = get(
        fake,
        &format!("/admin/events/cards?group={GROUP}&topic=orders"),
    )
    .await;
    assert_eq!(count(&html, r#"<li class="es-card""#), PAGE_SIZE, "{html}");
    assert!(!html.contains("load more"), "{html}");
}

#[tokio::test]
async fn a_linear_card_fetches_its_following_events_only_when_opened() {
    let fake = Fake {
        log: vec![card("e1", "orders", 7)],
        ..Fake::default()
    };
    let (_, html) = get(
        fake,
        &format!("/admin/events/cards?group={GROUP}&topic=orders"),
    )
    .await;
    assert!(html.contains(r#"<details class="es-children">"#), "{html}");
    assert!(
        !html.contains("<details class=\"es-children\" open"),
        "{html}"
    );
    assert!(html.contains(r#"hx-trigger="click once""#), "{html}");
    assert!(
        html.contains("/admin/events/cards?group=00000000-0000-7000-8000-000000000001&amp;topic=orders&amp;mode=linear&amp;after=7.0"),
        "{html}"
    );
    assert!(html.contains("log 7.0"), "{html}");
}

#[tokio::test]
async fn links_mode_shows_the_root_and_then_the_events_that_link_to_it() {
    let linker = |id: &str, key: &str| Card {
        link_key: Some(key.to_owned()),
        ..card(id, "shipments", 0)
    };
    let fake = Fake {
        entries: vec![card("root", "orders", 1)],
        linkers: vec![
            ("root".into(), linker("a", "physical")),
            ("root".into(), linker("b", "audit")),
        ],
        ..Fake::default()
    };
    let (_, html) = get(
        fake.clone(),
        &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=links&of=root&root=1"),
    )
    .await;
    assert_eq!(count(&html, r#"<li class="es-card""#), 1, "{html}");
    assert!(html.contains(r#"data-es-id="root""#), "{html}");
    assert!(html.contains("mode=links&amp;of=root"), "{html}");

    let (_, html) = get(
        fake.clone(),
        &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=links&of=root"),
    )
    .await;
    assert!(html.contains(r#"data-es-id="a""#), "{html}");
    assert!(html.contains(r#"data-es-id="b""#), "{html}");
    assert!(html.contains("linked under physical"), "{html}");
    // A child asks for its own children in its own topic.
    assert!(
        html.contains("topic=shipments&amp;mode=links&amp;of=a"),
        "{html}"
    );

    let (_, html) = get(
        fake,
        &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=links&of=root&key=audit"),
    )
    .await;
    assert!(!html.contains(r#"data-es-id="a""#), "{html}");
    assert!(html.contains(r#"data-es-id="b""#), "{html}");
    assert!(html.contains("key=audit"), "{html}");
    assert!(html.contains("events that link here under audit"), "{html}");
}

#[tokio::test]
async fn links_mode_pages_by_the_last_seen_event_and_key() {
    let linkers = (0..PAGE_SIZE + 3)
        .map(|i| {
            (
                "root".to_owned(),
                Card {
                    link_key: Some("physical".to_owned()),
                    ..card(&format!("c{i:02}"), "orders", 0)
                },
            )
        })
        .collect();
    let fake = Fake {
        entries: vec![card("root", "orders", 1)],
        linkers,
        ..Fake::default()
    };
    let (_, html) = get(
        fake.clone(),
        &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=links&of=root"),
    )
    .await;
    assert_eq!(count(&html, r#"<li class="es-card""#), PAGE_SIZE, "{html}");
    assert!(html.contains("after=c19&amp;after_key=physical"), "{html}");

    let (_, html) = get(
        fake,
        &format!(
            "/admin/events/cards?group={GROUP}&topic=orders&mode=links&of=root&after=c19&after_key=physical"
        ),
    )
    .await;
    assert_eq!(count(&html, r#"<li class="es-card""#), 3, "{html}");
    assert!(html.contains(r#"data-es-id="c20""#), "{html}");
    assert!(!html.contains("load more"), "{html}");
}

#[tokio::test]
async fn a_header_link_opens_the_target_in_the_dialog_with_its_key() {
    let mut linked = card("child", "orders", 2);
    linked.links.insert("physical".into(), "parent".into());
    let fake = Fake {
        entries: vec![linked, card("parent", "orders", 1)],
        ..Fake::default()
    };
    let (_, html) = get(
        fake.clone(),
        &format!("/admin/events/card?group={GROUP}&topic=orders&id=child&mode=links&key=audit"),
    )
    .await;
    let href = "/admin/events/card?group=00000000-0000-7000-8000-000000000001&amp;topic=orders&amp;id=parent&amp;mode=links&amp;key=physical";
    assert!(
        html.contains(&format!(
            r##"<a href="{href}" hx-get="{href}" hx-target="#es-dialog-content""##
        )),
        "{html}"
    );
    assert!(html.contains("showModal()"), "{html}");
    // The card the dialog shows takes the key that it was opened with for its own children.
    assert!(html.contains("events that link here under audit"), "{html}");

    // The link's target renders through the same card.
    let (_, html) = get(
        fake,
        &format!("/admin/events/card?group={GROUP}&topic=orders&id=parent&mode=links&key=physical"),
    )
    .await;
    assert!(html.contains(r#"data-es-id="parent""#), "{html}");
    assert!(
        html.contains("events that link here under physical"),
        "{html}"
    );
}

#[tokio::test]
async fn a_link_target_in_another_topic_offers_a_topic_field() {
    let (status, html) = get(
        Fake::default(),
        &format!("/admin/events/card?group={GROUP}&topic=orders&id=elsewhere"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("No event elsewhere in topic"), "{html}");
    assert!(html.contains(r#"name="topic""#), "{html}");
    assert!(html.contains(r#"value="elsewhere""#), "{html}");
    assert!(html.contains(r#"hx-get="/admin/events/card""#), "{html}");
}

#[tokio::test]
async fn bad_input_is_an_error_item_not_a_failure() {
    for uri in [
        "/admin/events/cards?group=nope&topic=orders".to_owned(),
        format!("/admin/events/cards?group={GROUP}"),
        format!("/admin/events/cards?group={GROUP}&topic=orders&mode=sideways"),
        format!("/admin/events/cards?group={GROUP}&topic=orders&mode=links"),
        format!("/admin/events/cards?group={GROUP}&topic=orders&after=garbage"),
    ] {
        let (status, html) = get(Fake::default(), &uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
        assert!(html.contains(r#"<li class="es-error">"#), "{uri}: {html}");
    }
}

#[tokio::test]
async fn a_body_is_rendered_by_its_content_type() {
    let mut json = card("j", "orders", 1);
    json.body = br#"{"a":1}"#.to_vec();
    let mut text = card("t", "orders", 2);
    text.content_type = Some("text/plain".into());
    text.body = b"<b>hello</b>".to_vec();
    let mut binary = card("b", "orders", 3);
    binary.content_type = Some("image/png".into());
    binary.body = vec![0, 159, 146, 150];
    let mut empty = card("m", "orders", 4);
    empty.body = Vec::new();
    let fake = Fake {
        log: vec![json, text, binary, empty],
        ..Fake::default()
    };
    let (_, html) = get(
        fake,
        &format!("/admin/events/cards?group={GROUP}&topic=orders"),
    )
    .await;
    // JSON is pretty-printed, and text is escaped rather than interpreted.
    assert!(html.contains("{\n  &quot;a&quot;: 1\n}"), "{html}");
    assert!(html.contains("&lt;b&gt;hello&lt;/b&gt;"), "{html}");
    assert!(html.contains("4 bytes of image/png"), "{html}");
    assert!(html.contains("(no body)"), "{html}");
}

#[tokio::test]
async fn provenance_keeps_the_carried_order_and_shows_negative_lag_as_skew() {
    let entry = |index, observed_at, group_observed_at| PositionEntry {
        group: GROUP.parse().unwrap(),
        index,
        part: 0,
        topic: "orders".to_owned(),
        observed_at,
        group_observed_at,
    };
    let mut with = card("p", "orders", 1);
    // The second position has the earlier timestamp, and the third a negative lag.
    with.positions = Some(vec![
        entry(1, 5_000, 4_000),
        entry(2, 1_000, 900),
        entry(3, 100, 400),
    ]);
    with.hop_count = Some("5".into());
    let fake = Fake {
        log: vec![with, card("q", "orders", 2)],
        ..Fake::default()
    };
    let (_, html) = get(
        fake,
        &format!("/admin/events/cards?group={GROUP}&topic=orders"),
    )
    .await;
    let first = html.find("index 1.0").expect("first position");
    let second = html.find("index 2.0").expect("second position");
    let third = html.find("index 3.0").expect("third position");
    assert!(first < second && second < third, "{html}");
    assert!(html.contains("lag 1000 ms"), "{html}");
    assert!(html.contains("lag -300 ms (negative: clock skew"), "{html}");
    assert!(html.contains("es-hop-count 5"), "{html}");
    assert!(
        html.contains("6 positions would be expected, but 3 are listed"),
        "{html}"
    );
    // The event without provenance shows none.
    assert_eq!(
        count(&html, r#"<details class="es-provenance">"#),
        1,
        "{html}"
    );
}

#[tokio::test]
async fn a_links_cursor_that_matches_no_card_says_the_list_changed() {
    let fake = Fake {
        entries: vec![card("root", "orders", 1)],
        linkers: vec![("root".to_owned(), card("c1", "orders", 2))],
        ..Fake::default()
    };
    let (status, html) = get(
        fake,
        &format!("/admin/events/cards?group={GROUP}&topic=orders&mode=links&of=root&after=gone"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("The list changed since"), "{html}");
    assert!(!html.contains(r#"data-es-id="c1""#), "{html}");
}

#[test]
fn a_truncated_body_reports_its_shown_and_total_sizes_and_cuts_on_a_character() {
    // One ASCII byte first, so that the limit falls inside a two-byte character.
    let text = format!("a{}", "é".repeat(super::MAX_BODY_SHOWN / 2 + 10));
    let total = text.len();
    let shown = super::body_view(&Card {
        content_type: Some("text/plain".to_owned()),
        body: text.into_bytes(),
        ..Card::default()
    })
    .text;
    let end = super::MAX_BODY_SHOWN - 1;
    assert!(
        shown.ends_with(&format!("\n... shown {end} of {total} bytes")),
        "{}",
        &shown[shown.len() - 60..]
    );
}

/// An instance that answers every request with status 500.
async fn failing_instance() -> String {
    let app = Router::new().fallback(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

#[tokio::test]
async fn an_instance_failure_other_than_not_found_is_an_error_item_with_status_200() {
    let upstream = crate::Upstream::connect(failing_instance().await);
    let reader = super::reader::UpstreamReader::new(upstream);
    let (status, html) = get_with(
        reader,
        &format!("/admin/events/card?group={GROUP}&topic=orders&id=e1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains(r#"<li class="es-error">"#), "{html}");
    assert!(html.contains("500"), "{html}");
}
