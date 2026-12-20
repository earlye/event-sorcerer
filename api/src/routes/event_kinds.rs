//! The optional event-kind allow-list for publishing, through `POST /events/v1/{group}` and the
//! WebSocket's `publish` documents.
//!
//! The SDK publishes whatever kind it is given, including the kinds that only the cluster itself
//! should produce. Refusing those is a policy choice for the layer that faces clients, so it
//! lives here and can be left out entirely; see
//! `docs/adr/0009-publish-checks-are-optional-middleware.md`.

use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::validate::Rejection;
use event_sorcerer_sdk::bundle::validate::RejectionReport;
use event_sorcerer_sdk::bundle::Bundle;
use wildmatch::WildMatch;

/// The pattern that allows every kind. The reference `api`'s default list is this one pattern.
pub const ALLOW_ALL: &str = "*";

/// The reason given for a part refused because of its `kind`. `crate::metrics::HttpForwarder`
/// looks for it in a 400 to tell which of its kinds the leader's allow-list refused.
pub(crate) fn kind_not_allowed(kind: &str) -> String {
    format!("event kind {kind:?} is not allowed")
}

/// Glob patterns (`*` and `?`, as [`WildMatch`] reads them) for the event kinds that a client may
/// publish. A bundle is refused whole if any of its parts carries a kind that no pattern matches.
#[derive(Clone, Debug)]
pub struct EventKindAllowList {
    patterns: Vec<WildMatch>,
}

impl EventKindAllowList {
    pub fn new<S: AsRef<str>>(patterns: impl IntoIterator<Item = S>) -> Self {
        Self {
            patterns: patterns
                .into_iter()
                .map(|p| WildMatch::new(p.as_ref()))
                .collect(),
        }
    }

    pub fn allows(&self, kind: &str) -> bool {
        self.patterns.iter().any(|p| p.matches(kind))
    }

    /// Names every part whose kind is not allowed. A part with no kind is skipped here; Gate 1
    /// reports it, but only if this check passes.
    pub fn check(&self, bundle: &Bundle<'_>) -> Result<(), RejectionReport> {
        let refused: Vec<Rejection> = bundle
            .parts
            .iter()
            .enumerate()
            .filter_map(|(index, part)| {
                let kind = part.headers.get(bundle::ES_EVENT_KIND)?;
                (!self.allows(kind)).then(|| Rejection::part(index, kind_not_allowed(kind)))
            })
            .collect();
        if refused.is_empty() {
            Ok(())
        } else {
            Err(RejectionReport::new(refused))
        }
    }
}

#[cfg(test)]
mod tests {
    use event_sorcerer_sdk::bundle;
    use event_sorcerer_sdk::bundle::Bundle;
    use event_sorcerer_sdk::bundle::Headers;
    use event_sorcerer_sdk::bundle::Part;

    use super::EventKindAllowList;
    use super::ALLOW_ALL;

    fn part(kind: &str) -> Part<'static> {
        let mut headers = Headers::new();
        headers.push(bundle::ES_EVENT_KIND, kind.to_string());
        Part::new(headers, b"x".to_vec())
    }

    #[test]
    fn allow_all_allows_every_kind() {
        let list = EventKindAllowList::new([ALLOW_ALL]);
        for kind in ["order.placed", "events.evict_progress", "events.ttl_chunk"] {
            assert!(list.allows(kind), "{kind}");
        }
    }

    #[test]
    fn patterns_match_whole_kinds_as_globs() {
        let list = EventKindAllowList::new(["order.*", "user.?ogged_in"]);
        assert!(list.allows("order.placed"));
        assert!(list.allows("user.logged_in"));
        assert!(!list.allows("events.evict_chunk"));
        assert!(!list.allows("my.order.placed"));
        assert!(!list.allows("user.logged_in.twice"));
    }

    #[test]
    fn an_empty_list_allows_nothing() {
        assert!(!EventKindAllowList::new(Vec::<String>::new()).allows("order.placed"));
    }

    #[test]
    fn check_names_every_refused_part_and_skips_a_part_with_no_kind() {
        let list = EventKindAllowList::new(["order.*"]);
        let bundle = Bundle::new(
            Headers::new(),
            vec![
                part("order.placed"),
                part("events.evict_progress"),
                Part::new(Headers::new(), b"x".to_vec()),
                part("events.ttl_chunk"),
            ],
        );

        let report = list.check(&bundle).expect_err("should be refused");

        let text = report.to_string();
        assert_eq!(report.len(), 2, "{text}");
        assert!(
            text.contains(r#"part 1: event kind "events.evict_progress" is not allowed"#),
            "{text}"
        );
        assert!(
            text.contains(r#"part 3: event kind "events.ttl_chunk" is not allowed"#),
            "{text}"
        );
    }

    #[test]
    fn check_passes_a_bundle_whose_kinds_all_match() {
        let list = EventKindAllowList::new(["order.*"]);
        let bundle = Bundle::new(
            Headers::new(),
            vec![part("order.placed"), part("order.shipped")],
        );
        assert!(list.check(&bundle).is_ok());
    }
}
