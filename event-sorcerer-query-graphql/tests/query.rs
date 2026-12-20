use event_sorcerer_query_graphql::{Query, QueryError, MAX_TEXT_BYTES};
use serde_json::{json, Value};

fn matches(text: &str, entry: &Value) -> bool {
    Query::parse(text).unwrap().matches(entry).value
}

fn select(text: &str, entry: &Value) -> Value {
    Query::parse(text).unwrap().select(entry).value
}

fn error(text: &str) -> QueryError {
    Query::parse(text).unwrap_err()
}

fn warnings(text: &str, entry: &Value) -> Vec<(String, String)> {
    Query::parse(text)
        .unwrap()
        .matches(entry)
        .warnings
        .into_iter()
        .map(|w| (w.path, w.message))
        .collect()
}

// Query forms

#[test]
fn an_empty_query_matches_everything_and_selects_the_whole_entry() {
    let entry = json!({"a": 1});
    let query = Query::parse("").unwrap();
    assert!(query.matches(&entry).value);
    assert_eq!(query.select(&entry).value, entry);
}

#[test]
fn a_filter_only_query_selects_the_whole_entry() {
    let entry = json!({"a": 1, "b": 2});
    assert_eq!(select("(where: {a: 1})", &entry), entry);
}

#[test]
fn a_selection_only_query_matches_everything() {
    assert!(matches("{ a }", &json!({"a": 1})));
}

#[test]
fn an_empty_where_matches_everything() {
    assert!(matches("(where: {})", &json!({"a": 1})));
}

#[test]
fn a_trailing_comment_does_not_swallow_the_closing_brace() {
    let query = Query::parse("(where: {a: 1}) # note").unwrap();
    assert!(query.matches(&json!({"a": 1})).value);
    assert!(Query::parse("{ a } # note").is_ok());
}

#[test]
fn the_document_form_accepts_what_the_short_form_can_express() {
    let entry = json!({"status": "open", "id": 1, "name": "x", "other": true});
    for text in [
        r#"{ entries(where: {status: "open"}) { id name } }"#,
        r#"query { entries(where: {status: "open"}) { id name } }"#,
        r#"query Open { entries(where: {status: "open"}) { id name } }"#,
    ] {
        let query = Query::parse_document(text).unwrap();
        assert!(query.matches(&entry).value);
        assert_eq!(query.select(&entry).value, json!({"id": 1, "name": "x"}));
    }
}

// Filter operators

#[test]
fn bare_value_means_eq_and_several_keys_mean_and() {
    let entry = json!({"status": "open", "n": 2});
    assert!(matches(r#"(where: {status: "open"})"#, &entry));
    assert!(!matches(r#"(where: {status: "closed"})"#, &entry));
    assert!(matches(r#"(where: {status: "open", n: 2})"#, &entry));
    assert!(!matches(r#"(where: {status: "open", n: 3})"#, &entry));
}

#[test]
fn eq_and_neq() {
    let entry = json!({"n": 2, "s": "x", "b": true});
    assert!(matches("(where: {n: {_eq: 2}})", &entry));
    assert!(matches("(where: {n: {_eq: 2.0}})", &entry));
    assert!(!matches("(where: {n: {_neq: 2}})", &entry));
    assert!(matches(r#"(where: {s: {_neq: "y"}})"#, &entry));
    assert!(matches("(where: {b: {_eq: true}})", &entry));
    assert!(!matches("(where: {b: {_eq: false}})", &entry));
}

#[test]
fn ordering_operators_on_numbers_and_strings() {
    let entry = json!({"n": 5, "s": "b"});
    assert!(matches("(where: {n: {_gt: 4}})", &entry));
    assert!(!matches("(where: {n: {_gt: 5}})", &entry));
    assert!(matches("(where: {n: {_gte: 5}})", &entry));
    assert!(matches("(where: {n: {_lt: 5.5}})", &entry));
    assert!(!matches("(where: {n: {_lt: 5}})", &entry));
    assert!(matches("(where: {n: {_lte: 5}})", &entry));
    assert!(matches("(where: {n: {_gt: 1, _lt: 9}})", &entry));
    assert!(matches(r#"(where: {s: {_gt: "a", _lt: "c"}})"#, &entry));
    assert!(!matches(r#"(where: {s: {_gt: "b"}})"#, &entry));
}

#[test]
fn large_integers_compare_exactly() {
    // 2^53 + 1 is not representable as an f64.
    let entry = json!({"id": 9007199254740993_i64});
    assert!(!matches("(where: {id: {_eq: 9007199254740992}})", &entry));
    assert!(matches("(where: {id: {_eq: 9007199254740993}})", &entry));
    assert!(matches("(where: {id: {_gt: 9007199254740992}})", &entry));
    assert!(!matches("(where: {id: {_lt: 9007199254740992}})", &entry));
}

#[test]
fn integers_of_mixed_sign_and_size_compare_correctly() {
    let big = json!({"id": u64::MAX});
    assert!(matches("(where: {id: {_gt: 5}})", &big));
    assert!(matches("(where: {id: {_gt: -5}})", &big));
    assert!(!matches("(where: {id: {_lt: 5}})", &big));
    let negative = json!({"id": -5});
    assert!(matches("(where: {id: {_lt: 5}})", &negative));
    assert!(matches("(where: {id: {_eq: -5}})", &negative));
    assert!(matches("(where: {id: {_lt: 1.5}})", &negative));
}

#[test]
fn in_and_nin() {
    let entry = json!({"s": "open"});
    assert!(matches(r#"(where: {s: {_in: ["open", "new"]}})"#, &entry));
    assert!(!matches(r#"(where: {s: {_in: ["done"]}})"#, &entry));
    assert!(!matches(r#"(where: {s: {_in: []}})"#, &entry));
    assert!(matches(r#"(where: {s: {_nin: ["done"]}})"#, &entry));
    assert!(!matches(r#"(where: {s: {_nin: ["open"]}})"#, &entry));
    assert!(matches(r#"(where: {s: {_nin: []}})"#, &entry));
}

#[test]
fn is_null() {
    assert!(matches(
        "(where: {a: {_is_null: true}})",
        &json!({"a": null})
    ));
    assert!(matches("(where: {a: {_is_null: true}})", &json!({})));
    assert!(!matches("(where: {a: {_is_null: true}})", &json!({"a": 1})));
    assert!(matches("(where: {a: {_is_null: false}})", &json!({"a": 1})));
    assert!(!matches("(where: {a: {_is_null: false}})", &json!({})));
}

#[test]
fn and_or_not() {
    let entry = json!({"a": 1, "b": 2});
    assert!(matches("(where: {_and: [{a: 1}, {b: 2}]})", &entry));
    assert!(!matches("(where: {_and: [{a: 1}, {b: 3}]})", &entry));
    assert!(matches("(where: {_or: [{a: 9}, {b: 2}]})", &entry));
    assert!(!matches("(where: {_or: [{a: 9}, {b: 9}]})", &entry));
    assert!(matches("(where: {_not: {a: 9}})", &entry));
    assert!(!matches("(where: {_not: {a: 1}})", &entry));
    assert!(matches("(where: {a: {_not: {_eq: 9}}})", &entry));
}

#[test]
fn empty_and_and_or_lists() {
    let entry = json!({"a": 1});
    assert!(matches("(where: {_and: []})", &entry));
    assert!(!matches("(where: {_or: []})", &entry));
}

#[test]
fn nested_objects_recurse_in_where() {
    let entry = json!({"a": {"b": {"c": 3}}});
    assert!(matches("(where: {a: {b: {c: 3}}})", &entry));
    assert!(matches("(where: {a: {b: {c: {_gt: 2}}}})", &entry));
    assert!(!matches("(where: {a: {b: {c: 4}}})", &entry));
}

// Missing fields and type mismatches

#[test]
fn a_missing_field_is_null_and_only_is_null_matches_it() {
    let entry = json!({});
    assert!(!matches("(where: {a: 1})", &entry));
    assert!(!matches("(where: {a: {_neq: 1}})", &entry));
    assert!(!matches("(where: {a: {_nin: [1]}})", &entry));
    assert!(!matches("(where: {a: {_some: {_eq: 1}}})", &entry));
    assert!(!matches("(where: {a: {_every: {_eq: 1}}})", &entry));
    assert!(matches("(where: {a: {b: {_is_null: true}}})", &entry));
    assert!(warnings("(where: {a: {_neq: 1}})", &entry).is_empty());
}

#[test]
fn a_type_mismatch_is_a_non_match_with_a_warning() {
    let entry = json!({"a": "x"});
    let found = warnings("(where: {a: {_gt: 2}})", &entry);
    assert_eq!(
        found,
        vec![(
            "a".to_owned(),
            "cannot compare string with number".to_owned()
        )]
    );
    assert!(!matches("(where: {a: {_gt: 2}})", &entry));
    assert!(!matches("(where: {a: {_neq: 2}})", &entry));
    assert!(!matches(r#"(where: {a: {_in: [1, 2]}})"#, &entry));
    assert!(!matches(r#"(where: {a: {_nin: [1]}})"#, &entry));
    assert_eq!(warnings(r#"(where: {a: {_nin: [1]}})"#, &entry).len(), 1);
}

#[test]
fn not_of_a_missing_field_does_not_match() {
    let entry = json!({});
    assert!(!matches("(where: {a: {_not: {_eq: 9}}})", &entry));
    assert!(!matches("(where: {_not: {a: 9}})", &entry));
    assert!(!matches("(where: {a: {_not: {_neq: 9}}})", &entry));
    assert!(matches("(where: {a: {_not: {_is_null: false}}})", &entry));
    assert!(warnings("(where: {a: {_not: {_eq: 9}}})", &entry).is_empty());
}

#[test]
fn not_of_a_type_mismatch_does_not_match_and_still_warns() {
    let entry = json!({"a": "x"});
    assert!(!matches("(where: {a: {_not: {_gt: 2}}})", &entry));
    assert_eq!(
        warnings("(where: {a: {_not: {_gt: 2}}})", &entry),
        vec![(
            "a".to_owned(),
            "cannot compare string with number".to_owned()
        )]
    );
}

#[test]
fn none_over_mismatched_elements_does_not_match() {
    let entry = json!({"tags": ["a"]});
    assert!(!matches("(where: {tags: {_none: {_gt: 5}}})", &entry));
    assert_eq!(
        warnings("(where: {tags: {_none: {_gt: 5}}})", &entry),
        vec![(
            "tags[]".to_owned(),
            "cannot compare string with number".to_owned()
        )]
    );
}

#[test]
fn or_with_is_null_matches_a_missing_field() {
    let entry = json!({});
    let text = "(where: {_or: [{a: 1}, {a: {_is_null: true}}]})";
    assert!(matches(text, &entry));
    assert!(!matches("(where: {_or: [{a: 1}, {b: 2}]})", &entry));
}

#[test]
fn and_and_or_follow_the_three_valued_rules() {
    // `a` is missing, so `{a: 1}` is unknown.
    let entry = json!({"b": 3});
    // false and unknown is false, so its negation is true.
    assert!(!matches("(where: {_and: [{a: 1}, {b: 2}]})", &entry));
    assert!(matches("(where: {_not: {_and: [{a: 1}, {b: 2}]}})", &entry));
    // true and unknown is unknown, so neither it nor its negation matches.
    assert!(!matches("(where: {_and: [{a: 1}, {b: 3}]})", &entry));
    assert!(!matches(
        "(where: {_not: {_and: [{a: 1}, {b: 3}]}})",
        &entry
    ));
    // true or unknown is true; false or unknown is unknown.
    assert!(matches("(where: {_or: [{a: 1}, {b: 3}]})", &entry));
    assert!(!matches("(where: {_not: {_or: [{a: 1}, {b: 2}]}})", &entry));
}

#[test]
fn every_over_unknown_elements_follows_the_three_valued_rules() {
    let text = "(where: {_not: {items: {_every: {n: {_gt: 0}}}}})";
    // true and unknown is unknown, so the negation does not match.
    assert!(!matches(text, &json!({"items": [{"n": 1}, {}]})));
    // false and unknown is false, so the negation matches.
    assert!(matches(text, &json!({"items": [{"n": 0}, {}]})));
}

#[test]
fn warnings_cover_only_what_evaluation_reaches() {
    let entry = json!({"a": 1, "b": "x"});
    // The first condition is decisive, so the mismatch on `b` is not reached.
    assert!(warnings("(where: {_or: [{a: 1}, {b: {_gt: 1}}]})", &entry).is_empty());
    assert!(warnings("(where: {_and: [{a: 2}, {b: {_gt: 1}}]})", &entry).is_empty());
    assert_eq!(
        warnings("(where: {_or: [{a: 2}, {b: {_gt: 1}}]})", &entry).len(),
        1
    );
}

#[test]
fn a_nested_mismatch_warns_with_the_full_path() {
    let found = warnings("(where: {a: {b: 1}})", &json!({"a": "x"}));
    assert_eq!(
        found,
        vec![("a".to_owned(), "cannot read field `b` of string".to_owned())]
    );
    let found = warnings("(where: {a: {b: {c: 1}}})", &json!({"a": {"b": "x"}}));
    assert_eq!(found[0].0, "a.b");
}

#[test]
fn a_matching_evaluation_has_no_warnings() {
    assert!(warnings("(where: {a: 1})", &json!({"a": 1})).is_empty());
}

// Arrays

#[test]
fn some_every_none_on_arrays_of_objects() {
    let entry = json!({"items": [{"n": 1}, {"n": 2}]});
    assert!(matches("(where: {items: {_some: {n: {_gt: 1}}}})", &entry));
    assert!(!matches("(where: {items: {_some: {n: {_gt: 2}}}})", &entry));
    assert!(matches("(where: {items: {_every: {n: {_gt: 0}}}})", &entry));
    assert!(!matches(
        "(where: {items: {_every: {n: {_gt: 1}}}})",
        &entry
    ));
    assert!(matches("(where: {items: {_none: {n: 5}}})", &entry));
    assert!(!matches("(where: {items: {_none: {n: 2}}})", &entry));
}

#[test]
fn quantifiers_on_arrays_of_scalars_take_a_comparison() {
    let entry = json!({"tags": ["a", "b"]});
    assert!(matches(r#"(where: {tags: {_some: {_eq: "a"}}})"#, &entry));
    assert!(!matches(r#"(where: {tags: {_some: {_eq: "z"}}})"#, &entry));
    assert!(matches(
        r#"(where: {tags: {_every: {_in: ["a", "b", "c"]}}})"#,
        &entry
    ));
    assert!(matches(r#"(where: {tags: {_none: {_eq: "z"}}})"#, &entry));
}

#[test]
fn empty_arrays_follow_the_vacuous_truth_rules() {
    let entry = json!({"tags": []});
    assert!(!matches("(where: {tags: {_some: {_eq: 1}}})", &entry));
    assert!(matches("(where: {tags: {_every: {_eq: 1}}})", &entry));
    assert!(matches("(where: {tags: {_none: {_eq: 1}}})", &entry));
}

#[test]
fn size_takes_a_comparison() {
    let entry = json!({"tags": ["a", "b"]});
    assert!(matches("(where: {tags: {_size: {_eq: 2}}})", &entry));
    assert!(matches("(where: {tags: {_size: {_gt: 1}}})", &entry));
    assert!(!matches("(where: {tags: {_size: {_eq: 0}}})", &entry));
    assert!(matches(
        "(where: {tags: {_size: {_eq: 0}}})",
        &json!({"tags": []})
    ));
}

#[test]
fn size_of_a_non_array_warns() {
    let entry = json!({"tags": "x"});
    assert!(!matches("(where: {tags: {_size: {_eq: 1}}})", &entry));
    assert_eq!(
        warnings("(where: {tags: {_size: {_eq: 1}}})", &entry),
        vec![(
            "tags".to_owned(),
            "expected an array, found string".to_owned()
        )]
    );
}

#[test]
fn a_plain_comparison_on_an_array_is_a_type_mismatch() {
    let entry = json!({"tags": ["a"]});
    assert!(!matches(r#"(where: {tags: "a"})"#, &entry));
    assert_eq!(
        warnings(r#"(where: {tags: "a"})"#, &entry),
        vec![(
            "tags".to_owned(),
            "cannot compare array with string".to_owned()
        )]
    );
    let found = warnings("(where: {tags: {n: 1}})", &entry);
    assert_eq!(found[0].1, "cannot read field `n` of array");
}

#[test]
fn a_quantifier_on_a_non_array_warns() {
    let found = warnings("(where: {a: {_some: {_eq: 1}}})", &json!({"a": "x"}));
    assert_eq!(
        found,
        vec![("a".to_owned(), "expected an array, found string".to_owned())]
    );
}

#[test]
fn one_warning_covers_every_element_that_mismatches() {
    let entry = json!({"items": [{"n": "a"}, {"n": "b"}, {"n": "c"}]});
    let found = warnings("(where: {items: {_some: {n: {_gt: 1}}}})", &entry);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].0, "items[].n");
}

// Aggregates

#[test]
fn aggregates_take_a_comparison() {
    let entry = json!({"v": [1, 2, 3]});
    assert!(matches("(where: {v: {_max: {_eq: 3}}})", &entry));
    assert!(matches("(where: {v: {_min: {_eq: 1}}})", &entry));
    assert!(matches("(where: {v: {_sum: {_eq: 6}}})", &entry));
    assert!(matches("(where: {v: {_avg: {_eq: 2}}})", &entry));
    assert!(!matches("(where: {v: {_max: {_gt: 3}}})", &entry));
    assert!(matches(
        "(where: {v: {_avg: {_gt: 1.5, _lt: 2.5}}})",
        &entry
    ));
}

#[test]
fn the_displacement_example_compares_the_maximum_to_a_constant() {
    let entry = json!({"absDisplacement": [0.1, 0.3, 0.2]});
    assert!(matches(
        "(where: {absDisplacement: {_max: {_gt: 0.25}}})",
        &entry
    ));
    assert!(!matches(
        "(where: {absDisplacement: {_max: {_gt: 0.3}}})",
        &entry
    ));
}

#[test]
fn an_aggregate_of_an_empty_array_is_null_and_never_matches() {
    let entry = json!({"v": []});
    for op in ["_max", "_min", "_sum", "_avg"] {
        for cmp in ["_eq: 0", "_neq: 0", "_gt: -1", "_lt: 1", "_is_null: true"] {
            let text = format!("(where: {{v: {{{op}: {{{cmp}}}}}}})");
            assert!(!matches(&text, &entry), "{text}");
        }
    }
}

#[test]
fn an_aggregate_of_non_numbers_warns() {
    let found = warnings("(where: {v: {_max: {_gt: 0}}})", &json!({"v": [1, "x"]}));
    assert_eq!(
        found,
        vec![(
            "v".to_owned(),
            "array has elements that are not numbers".to_owned()
        )]
    );
    assert_eq!(
        warnings("(where: {v: {_max: {_gt: 0}}})", &json!({"v": 1})).len(),
        1
    );
}

#[test]
fn an_aggregate_that_overflows_does_not_match_and_warns() {
    let entry = json!({"v": [1e308, 1e308]});
    assert!(!matches("(where: {v: {_sum: {_gt: 0}}})", &entry));
    assert_eq!(
        warnings("(where: {v: {_sum: {_gt: 0}}})", &entry),
        vec![("v".to_owned(), "aggregate is not finite".to_owned())]
    );
}

// Selection

#[test]
fn selection_keeps_only_the_named_fields() {
    let entry = json!({"id": 1, "name": "x", "extra": true});
    assert_eq!(select("{ id name }", &entry), json!({"id": 1, "name": "x"}));
}

#[test]
fn a_selected_missing_field_is_null() {
    assert_eq!(
        select("{ id gone }", &json!({"id": 1})),
        json!({"id": 1, "gone": null})
    );
}

#[test]
fn nested_selection_recurses() {
    let entry = json!({"a": {"b": 1, "c": 2}, "d": 3});
    assert_eq!(select("{ a { b } }", &entry), json!({"a": {"b": 1}}));
}

#[test]
fn selecting_a_whole_object_keeps_it_whole() {
    let entry = json!({"a": {"b": 1, "c": 2}});
    assert_eq!(select("{ a }", &entry), entry);
}

#[test]
fn selection_on_an_array_applies_to_each_element() {
    let entry = json!({"items": [{"a": 1, "b": 2}, {"a": 3, "b": 4}]});
    assert_eq!(
        select("{ items { a } }", &entry),
        json!({"items": [{"a": 1}, {"a": 3}]})
    );
}

#[test]
fn an_array_of_scalars_is_selectable_whole() {
    let entry = json!({"tags": ["a", "b"], "x": 1});
    assert_eq!(select("{ tags }", &entry), json!({"tags": ["a", "b"]}));
}

#[test]
fn a_sub_selection_on_a_scalar_is_null_with_a_warning() {
    let result = Query::parse("{ a { b } }")
        .unwrap()
        .select(&json!({"a": 1}));
    assert_eq!(result.value, json!({"a": null}));
    assert_eq!(result.warnings.len(), 1);
    assert_eq!(result.warnings[0].path, "a");
    assert_eq!(result.warnings[0].message, "cannot select fields of number");
}

#[test]
fn a_selection_on_a_scalar_entry_is_null_with_a_warning() {
    let result = Query::parse("{ a }").unwrap().select(&json!(5));
    assert_eq!(result.value, Value::Null);
    assert_eq!(result.warnings.len(), 1);
    assert_eq!(result.warnings[0].path, "");
    assert_eq!(result.warnings[0].message, "cannot select fields of number");
}

#[test]
fn a_null_selected_with_a_sub_selection_stays_null() {
    let result = Query::parse("{ a { b } }")
        .unwrap()
        .select(&json!({"a": null}));
    assert_eq!(result.value, json!({"a": null}));
    assert!(result.warnings.is_empty());
}

// The sampled-series example

fn sampled() -> Value {
    json!({
        "id": "frame-7",
        "samples": [
            {"id": 1, "length": 3, "dx": [0, 1, 0], "dy": [0, 0.25, 1]},
            {"id": 2, "length": 4, "dx": [0, 0, 0], "dy": [0, 0.1, 0.2]},
        ],
    })
}

#[test]
fn sampled_series_selection_keeps_arrays_of_scalars_whole() {
    let sample = sampled()["samples"][0].clone();
    assert_eq!(
        select("{ id length dx dy }", &sample),
        json!({"id": 1, "length": 3, "dx": [0, 1, 0], "dy": [0, 0.25, 1]})
    );
}

#[test]
fn sampled_series_nested_selection_applies_per_sample() {
    assert_eq!(
        select("{ samples { id dx dy } }", &sampled()),
        json!({"samples": [
            {"id": 1, "dx": [0, 1, 0], "dy": [0, 0.25, 1]},
            {"id": 2, "dx": [0, 0, 0], "dy": [0, 0.1, 0.2]},
        ]})
    );
}

#[test]
fn sampled_series_filter_reaches_into_samples() {
    let query = "(where: {samples: {_some: {dy: {_max: {_gt: 0.9}}}}})";
    assert!(matches(query, &sampled()));
    let query = "(where: {samples: {_every: {dy: {_max: {_gt: 0.9}}}}})";
    assert!(!matches(query, &sampled()));
}

// Rejected queries

#[test]
fn unknown_and_deferred_operators_are_rejected() {
    for operator in ["_like", "_regex", "_ref", "_abs", "_add", "_nope"] {
        let text = format!(r#"(where: {{a: {{{operator}: "x"}}}})"#);
        assert_eq!(
            error(&text),
            QueryError::UnknownOperator(operator.to_owned())
        );
    }
}

#[test]
fn a_leading_underscore_key_at_the_root_of_where_must_be_an_operator() {
    assert_eq!(
        error("(where: {_hidden: 1})"),
        QueryError::UnknownOperator("_hidden".to_owned())
    );
}

#[test]
fn a_malformed_where_is_rejected() {
    for text in [
        "(where: 1)",
        r#"(where: "x")"#,
        "(where: [1])",
        "(where: {a: null})",
        "(where: {a: {_eq: null}})",
        "(where: {a: {_eq: [1]}})",
        "(where: {a: {_eq: {b: 1}}})",
        "(where: {a: [1, 2]})",
        "(where: {a: OPEN})",
        "(where: {a: $x})",
        "(where: {a: {_is_null: 1}})",
        "(where: {a: {_in: 1}})",
        "(where: {a: {_in: [null]}})",
        "(where: {_and: {a: 1}})",
        "(where: {_not: [{a: 1}]})",
        "(where: {a: {_size: 1}})",
        "(where: {a: {_max: 1}})",
    ] {
        assert!(matches!(error(text), QueryError::Invalid(_)), "{text}");
    }
}

#[test]
fn a_number_too_large_for_a_float_is_rejected_by_the_parser() {
    // graphql-parser's tokenizer refuses this float, so it is a syntax error.
    assert!(matches!(
        error("(where: {a: 1e999})"),
        QueryError::Syntax(_)
    ));
}

#[test]
fn a_repeated_key_in_an_object_literal_is_rejected() {
    for text in [
        r#"(where: {status: "open", status: "closed"})"#,
        r#"(where: {status: "open" status: "closed"})"#,
        "(where: {a: {_gt: 1, _gt: 2}})",
        "(where: {a: 1, b: {c: 1, # note\n c: 2}})",
        "(where: {_and: [{a: 1}], _and: [{b: 2}]})",
        r#"(where: {s: """\\""" """, a: 1, a: 2})"#,
    ] {
        assert!(matches!(error(text), QueryError::Invalid(_)), "{text}");
    }
    assert!(matches!(
        Query::parse_document(r#"{ entries(where: {a: 1, a: 2}) }"#).unwrap_err(),
        QueryError::Invalid(_)
    ));
}

#[test]
fn the_same_key_in_different_objects_or_strings_is_accepted() {
    for text in [
        "(where: {_and: [{a: 1}, {a: 2}]})",
        "(where: {a: {a: 1}, b: {a: 1}})",
        r#"(where: {a: "b: 1, a: 2", b: 1})"#,
        "(where: {a: 1, # a: 2\n b: 2})",
        r#"(where: {s: """\""" """, a: 1})"#,
    ] {
        assert!(Query::parse(text).is_ok(), "{text}");
    }
}

#[test]
fn an_integer_beyond_64_bits_is_rejected() {
    assert!(matches!(
        error("(where: {a: 99999999999999999999})"),
        QueryError::Syntax(_)
    ));
}

#[test]
fn a_syntax_error_is_rejected() {
    for text in ["(where: {", "{ id", "(where {a: 1})"] {
        assert!(matches!(error(text), QueryError::Syntax(_)), "{text}");
    }
}

#[test]
fn only_the_entries_root_field_with_a_where_argument_is_accepted() {
    for text in [
        "(limit: 3)",
        "(where: {a: 1}, where: {b: 2})",
        "{ x: id }",
        "{ id(a: 1) }",
        "{ id @skip(if: true) }",
        "{ ...F }",
        "{ ... on T { id } }",
        "{ id } other { x }",
        " } query B { entries",
    ] {
        assert!(Query::parse(text).is_err(), "{text}");
    }
}

#[test]
fn the_document_form_rejects_what_the_short_form_cannot_express() {
    for text in [
        "{ other { id } }",
        "{ entries { id } other { id } }",
        "{ e: entries { id } }",
        "{ entries @skip(if: true) { id } }",
        "mutation { entries }",
        "subscription { entries }",
        "query ($a: Int) { entries }",
        "query @d { entries }",
        "{ entries { ...F } } fragment F on T { id }",
        "{ entries } { entries }",
        "",
    ] {
        assert!(Query::parse_document(text).is_err(), "{text}");
    }
}

// Limits

#[test]
fn query_text_is_limited_to_8_kib() {
    assert!(Query::parse(&" ".repeat(MAX_TEXT_BYTES)).is_ok());
    assert_eq!(
        error(&" ".repeat(MAX_TEXT_BYTES + 1)),
        QueryError::TextTooLong
    );
    assert_eq!(
        Query::parse_document(&" ".repeat(MAX_TEXT_BYTES + 1)).unwrap_err(),
        QueryError::TextTooLong
    );
}

fn nested_where(depth: usize) -> String {
    format!("(where: {}1{})", "{a: ".repeat(depth), "}".repeat(depth))
}

fn nested_selection(depth: usize) -> String {
    format!("{}{{ a{}", "{ a ".repeat(depth - 1), " }".repeat(depth))
}

#[test]
fn where_nesting_is_limited_to_8_levels() {
    assert!(Query::parse(&nested_where(8)).is_ok());
    assert_eq!(error(&nested_where(9)), QueryError::TooDeep);
}

#[test]
fn selection_nesting_is_limited_to_8_levels() {
    assert!(Query::parse(&nested_selection(8)).is_ok());
    assert_eq!(error(&nested_selection(9)), QueryError::TooDeep);
}

#[test]
fn absurd_nesting_is_rejected_without_recursing_through_the_parser() {
    assert_eq!(error(&"{".repeat(4000)), QueryError::TooDeep);
    assert_eq!(error(&"(where: [".repeat(800)), QueryError::TooDeep);
}

#[test]
fn a_carriage_return_ends_a_comment_for_the_depth_check() {
    let text = format!("# \r{}", "{".repeat(4000));
    assert_eq!(error(&text), QueryError::TooDeep);
    assert_eq!(
        Query::parse_document(&text).unwrap_err(),
        QueryError::TooDeep
    );
    let text = format!("# \r{}", "(".repeat(4000));
    assert_eq!(error(&text), QueryError::TooDeep);
    let text = format!("# \r{}", "[".repeat(4000));
    assert_eq!(error(&text), QueryError::TooDeep);
}

#[test]
fn brackets_inside_strings_do_not_count_toward_depth() {
    let text = format!(r#"(where: {{a: "{}"}})"#, "(".repeat(100));
    assert!(Query::parse(&text).is_ok());
}

#[test]
fn brackets_after_an_escaped_quote_in_a_string_do_not_count_toward_depth() {
    let text = format!(r#"(where: {{a: "\"{}"}})"#, "(".repeat(100));
    assert!(Query::parse(&text).is_ok());
}

#[test]
fn brackets_inside_a_comment_do_not_count_toward_depth() {
    let text = format!("(where: {{a: 1}}) # {}\n{{ a }}", "(".repeat(100));
    assert!(Query::parse(&text).is_ok());
}

#[test]
fn brackets_inside_a_block_string_do_not_count_toward_depth() {
    let text = format!(r#"(where: {{a: """{}"""}})"#, "(".repeat(100));
    assert!(Query::parse(&text).is_ok());
}

#[test]
fn a_real_deep_nest_after_a_string_is_rejected() {
    let text = format!(r#"(where: {{a: "}}"}}) {}"#, "{ a ".repeat(20));
    assert_eq!(error(&text), QueryError::TooDeep);
}

fn operators(count: usize) -> String {
    // `_and` is one operator, and each item adds one more.
    let items = vec!["{a: {_gt: 1}}"; count - 1].join(", ");
    format!("(where: {{_and: [{items}]}})")
}

#[test]
fn a_where_is_limited_to_64_operators() {
    assert!(Query::parse(&operators(64)).is_ok());
    assert_eq!(error(&operators(65)), QueryError::TooManyOperators);
}

fn list_of(count: usize, operator: &str) -> String {
    let values = vec!["1"; count].join(", ");
    format!("(where: {{a: {{{operator}: [{values}]}}}})")
}

#[test]
fn in_and_nin_are_limited_to_1000_values() {
    for operator in ["_in", "_nin"] {
        assert!(Query::parse(&list_of(1000, operator)).is_ok());
        assert_eq!(
            error(&list_of(1001, operator)),
            QueryError::TooManyListValues
        );
    }
}
