//! The JSON view of an entry that a query is evaluated against.
//!
//! An entry is a set of envelope headers and a body. The view is one JSON object holding both:
//! each header as a string field (`es-event-kind` as `es_event_kind`, `content-type` as
//! `content_type`), and, when the body is a JSON object, each of the body's fields.
//! A body that is not a JSON object adds no fields, so such an entry can still be filtered on its
//! headers.
//!
//! GraphQL names match `[_A-Za-z][_0-9A-Za-z]*`, so a hyphenated name cannot be written in a
//! query. Every key of the view's objects, at every depth (including inside arrays), is mapped by
//! replacing each `-` with `_`, and nothing else. The mapping is mechanical, so a client can
//! predict it without a table.
//!
//! Two keys of one object can map to the same name, such as `a-b` and `a_b`, or a body field
//! `es_id` beside the header `es-id`. The view then leaves out all of the colliding keys of that
//! object, so a query never silently reads one of them, and each collision adds a warning that
//! names the keys and where they are. The query then sees those fields as missing.

use event_sorcerer_sdk::bundle::Headers;
use serde_json::Map;
use serde_json::Value;

use super::Warnings;

/// The view of the entry with `headers` and `body`. Collisions add to `warnings`.
pub(crate) fn entry_view(headers: &Headers, body: &[u8], warnings: &mut Warnings) -> Value {
    let mut fields: Vec<(String, Value)> = headers
        .iter()
        .map(|(name, value)| (name.to_string(), Value::String(value.to_string())))
        .collect();
    if let Ok(Value::Object(object)) = serde_json::from_slice::<Value>(body) {
        fields.extend(object);
    }
    let mut found = Vec::new();
    let view = map_fields(fields, "", &mut found);
    warnings.extend(found);
    view
}

/// The name that a query uses for `name`.
pub(crate) fn query_name(name: &str) -> String {
    name.replace('-', "_")
}

fn map_fields(fields: Vec<(String, Value)>, path: &str, warnings: &mut Vec<String>) -> Value {
    let mapped: Vec<String> = fields.iter().map(|(name, _)| query_name(name)).collect();
    let mut out = Map::new();
    for (index, (_, value)) in fields.iter().enumerate() {
        let target = &mapped[index];
        let clashes: Vec<&str> = fields
            .iter()
            .enumerate()
            .filter(|(other, _)| mapped[*other] == *target)
            .map(|(_, (name, _))| name.as_str())
            .collect();
        if clashes.len() > 1 {
            // Reported once per group, by its first member.
            if mapped[..index].iter().all(|earlier| earlier != target) {
                let at = if path.is_empty() {
                    "the entry".to_string()
                } else {
                    format!("`{path}`")
                };
                let names: Vec<String> = clashes.iter().map(|name| format!("`{name}`")).collect();
                warnings.push(format!(
                    "{} all map to `{target}` in {at}, so the query does not see any of them",
                    names.join(", ")
                ));
            }
            continue;
        }
        out.insert(
            target.clone(),
            map_value(value.clone(), &child(path, target), warnings),
        );
    }
    Value::Object(out)
}

fn map_value(value: Value, path: &str, warnings: &mut Vec<String>) -> Value {
    match value {
        Value::Object(object) => map_fields(object.into_iter().collect(), path, warnings),
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| map_value(item, &format!("{path}[]"), warnings))
                .collect(),
        ),
        other => other,
    }
}

fn child(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_string()
    } else {
        format!("{path}.{name}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn view(headers: &[(&str, &str)], body: &str) -> (Value, Vec<String>) {
        let mut h = Headers::new();
        for (name, value) in headers {
            h.push(name.to_string(), value.to_string());
        }
        let mut warnings = Warnings::default();
        let value = entry_view(&h, body.as_bytes(), &mut warnings);
        let values = warnings
            .values()
            .iter()
            .map(|v| event_sorcerer_sdk::bundle::percent_decode(v).expect("decodes"))
            .collect();
        (value, values)
    }

    #[test]
    fn headers_and_body_fields_share_one_object_with_hyphens_mapped_to_underscores() {
        let (value, warnings) = view(
            &[
                ("es-event-kind", "thing.happened"),
                ("content-type", "application/json"),
            ],
            r#"{"status":"open","my-field":1}"#,
        );
        assert_eq!(
            value,
            json!({
                "es_event_kind": "thing.happened",
                "content_type": "application/json",
                "status": "open",
                "my_field": 1,
            })
        );
        assert!(warnings.is_empty());
    }

    #[test]
    fn nested_objects_and_the_objects_in_arrays_are_mapped_too() {
        let (value, warnings) = view(&[], r#"{"a-b":{"c-d":[{"e-f":1},2]}}"#);
        assert_eq!(value, json!({"a_b": {"c_d": [{"e_f": 1}, 2]}}));
        assert!(warnings.is_empty());
    }

    #[test]
    fn a_body_that_is_not_a_json_object_adds_no_fields() {
        for body in ["not json", "[1,2]", "7", ""] {
            let (value, _) = view(&[("es-id", "x")], body);
            assert_eq!(value, json!({"es_id": "x"}), "{body}");
        }
    }

    #[test]
    fn colliding_keys_are_left_out_and_named_in_a_warning() {
        let (value, warnings) = view(&[], r#"{"a-b":1,"a_b":2,"ok":3}"#);
        assert_eq!(value, json!({"ok": 3}));
        assert_eq!(
            warnings,
            vec![
                "`a-b`, `a_b` all map to `a_b` in the entry, so the query does not see any of them"
            ]
        );
    }

    #[test]
    fn a_body_field_that_collides_with_a_header_hides_both() {
        let (value, warnings) = view(&[("es-id", "h")], r#"{"es_id":"b","n":1}"#);
        assert_eq!(value, json!({"n": 1}));
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("`es-id`") && warnings[0].contains("`es_id`"));
    }

    #[test]
    fn a_collision_inside_a_nested_object_names_its_path_and_spares_the_rest() {
        let (value, warnings) = view(
            &[],
            r#"{"o":{"x-y":1,"x_y":2,"z":3},"w":[{"p-q":1,"p_q":2}]}"#,
        );
        assert_eq!(value, json!({"o": {"z": 3}, "w": [{}]}));
        assert_eq!(warnings.len(), 2);
        assert!(warnings[0].contains("in `o`"), "{warnings:?}");
        assert!(warnings[1].contains("in `w[]`"), "{warnings:?}");
    }

    #[test]
    fn a_collision_among_three_keys_is_one_warning() {
        let (value, warnings) = view(&[], r#"{"a-b-c":1,"a_b-c":2,"a-b_c":3}"#);
        assert_eq!(value, json!({}));
        assert_eq!(warnings.len(), 1);
    }
}
