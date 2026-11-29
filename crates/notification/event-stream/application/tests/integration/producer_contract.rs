//! The conformance check of the producer contract (`docs/producer-contract.md`): the registry
//! `docs/event-types.json` is well formed, each sample it holds is accepted by the schema of its
//! type and, wrapped in an envelope, by `parse_event`, and every invalid envelope of the kit is
//! refused for the reason it names.

use event_stream_application::{RejectReason, parse_event};
use event_stream_domain::{EventType, Offset};
use serde_json::{Value, json};
use uuid::Uuid;

const REGISTRY: &str = include_str!("../../../../../../docs/event-types.json");
const INVALID_ENVELOPES: &str =
    include_str!("../../../../../../docs/conformance/invalid-envelopes.json");

/// The default of `EVENT_MAX_DATA_BYTES`.
const MAX_BYTES: usize = 65_536;
/// The largest catalog `EVENT_TYPES` accepts.
const MAX_CATALOG: usize = 1_000;
const SCOPES: [&str; 3] = ["user", "project", "global"];
const OWNERS: [&str; 1] = ["user-service"];
/// A UUID version 7 and a deterministic version 5, the two kinds the contract allows.
const IDS: [(&str, usize); 2] = [
    ("0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55", 7),
    ("ac8b66f4-5dbf-55b2-8737-023d990e827a", 5),
];

fn load(text: &str) -> Value {
    serde_json::from_str(text).expect("the file is JSON")
}

fn registry_types() -> Vec<Value> {
    let registry = load(REGISTRY);
    assert_eq!(registry["registryVersion"], 1);
    registry["types"]
        .as_array()
        .expect("types is an array")
        .clone()
}

fn text<'a>(entry: &'a Value, member: &str) -> &'a str {
    entry[member]
        .as_str()
        .unwrap_or_else(|| panic!("{member} is a string"))
}

/// Checks `value` against the subset of JSON Schema the registry uses; returns the first breach.
fn check(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    if let Some(expected) = schema.get("const") {
        return (expected == value)
            .then_some(())
            .ok_or_else(|| format!("{path}: not the constant"));
    }
    match schema["type"].as_str() {
        Some("string") => check_string(schema, value, path),
        Some("integer") => check_integer(schema, value, path),
        Some("object") => check_object(schema, value, path),
        other => Err(format!("{path}: unsupported schema type {other:?}")),
    }
}

fn check_string(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    let text = value
        .as_str()
        .ok_or_else(|| format!("{path}: not a string"))?;
    let length = text
        .chars()
        .count()
        .try_into()
        .map_err(|_error| "length overflow".to_owned())?;
    let min = schema["minLength"].as_u64().unwrap_or(0);
    let max = schema["maxLength"].as_u64().unwrap_or(u64::MAX);
    (min..=max)
        .contains(&length)
        .then_some(())
        .ok_or_else(|| format!("{path}: bad length"))
}

fn check_integer(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    let number = value
        .as_i64()
        .ok_or_else(|| format!("{path}: not an integer"))?;
    let min = schema["minimum"].as_i64().unwrap_or(i64::MIN);
    (number >= min)
        .then_some(())
        .ok_or_else(|| format!("{path}: below the minimum"))
}

fn check_object(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    let members = value
        .as_object()
        .ok_or_else(|| format!("{path}: not an object"))?;
    let properties = schema["properties"]
        .as_object()
        .ok_or("properties is an object")?;
    for name in schema["required"].as_array().into_iter().flatten() {
        let name = name.as_str().ok_or("required holds strings")?;
        members
            .contains_key(name)
            .then_some(())
            .ok_or_else(|| format!("{path}.{name}: missing"))?;
    }
    for (name, member) in members {
        match properties.get(name) {
            Some(sub) => check(sub, member, &format!("{path}.{name}"))?,
            None if schema["additionalProperties"] == json!(false) => {
                return Err(format!("{path}.{name}: not allowed"));
            }
            None => {}
        }
    }
    Ok(())
}

/// The record value of one event of `entry` carrying `data`.
fn record(entry: &Value, id: &str, data: &Value) -> String {
    let mut envelope = json!({
        "id": id,
        "type": text(entry, "name"),
        "occurredAt": "2026-11-28T10:15:30Z",
        "data": data,
    });
    match text(entry, "scope") {
        "user" => envelope["userId"] = json!("0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e00"),
        "project" => envelope["projectId"] = json!("0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e01"),
        _ => {}
    }
    envelope.to_string()
}

#[test]
fn registry_entries_are_well_formed_and_unique() {
    let types = registry_types();
    assert!(!types.is_empty() && types.len() <= MAX_CATALOG);
    let mut names: Vec<&str> = types.iter().map(|entry| text(entry, "name")).collect();
    for name in &names {
        assert!(
            EventType::new((*name).to_owned()).is_ok(),
            "{name} is not an event type name"
        );
    }
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), types.len(), "a type name occurs twice");
    for entry in &types {
        let name = text(entry, "name");
        assert!(
            SCOPES.contains(&text(entry, "scope")),
            "{name}: unknown scope"
        );
        assert!(
            OWNERS.contains(&text(entry, "owner")),
            "{name}: unknown owner"
        );
        assert!(
            !text(entry, "description").is_empty(),
            "{name}: no description"
        );
        let namespace = name.split('.').next().expect("a name has a first part");
        assert!(
            text(entry, "name").len() > namespace.len(),
            "{name}: no namespace"
        );
        assert!(
            entry["dataSchema"]["type"] == "object",
            "{name}: data is an object"
        );
    }
}

#[test]
fn every_sample_matches_its_schema_and_every_invalid_sample_does_not() {
    for entry in registry_types() {
        let name = text(&entry, "name");
        let samples = entry["samples"].as_array().expect("samples is an array");
        let invalid = entry["invalidSamples"]
            .as_array()
            .expect("invalidSamples is an array");
        assert!(
            !samples.is_empty() && !invalid.is_empty(),
            "{name}: needs both kinds"
        );
        for sample in samples {
            check(&entry["dataSchema"], sample, "data")
                .unwrap_or_else(|why| panic!("{name}: {why}"));
        }
        for sample in invalid {
            assert!(
                check(&entry["dataSchema"], sample, "data").is_err(),
                "{name}: {sample}"
            );
        }
    }
}

#[test]
fn every_sample_envelope_is_accepted_by_the_parser() {
    for entry in registry_types() {
        for (id, version) in IDS {
            let parsed = Uuid::parse_str(id).expect("a UUID");
            assert_eq!(parsed.get_version_num(), version);
            for sample in entry["samples"].as_array().expect("samples is an array") {
                let value = record(&entry, id, sample);
                let event = parse_event(Offset::new(0), Some(value.as_bytes()), MAX_BYTES)
                    .unwrap_or_else(|why| panic!("{}: {why}", text(&entry, "name")));
                assert_eq!(event.event_type.as_str(), text(&entry, "name"));
                assert_eq!(event.id, parsed);
            }
        }
    }
}

#[test]
fn the_parser_reads_the_scope_members_as_ignored_extras() {
    // Until #16 the service ignores `userId` and `projectId`: they never reach a client.
    let entry = &registry_types()[0];
    let value = record(entry, IDS[0].0, &entry["samples"][0]);
    let event = parse_event(Offset::new(0), Some(value.as_bytes()), MAX_BYTES).expect("valid");
    assert!(!event.json.contains("userId"));
}

#[test]
fn every_invalid_envelope_of_the_kit_is_refused_for_its_reason() {
    let kit = load(INVALID_ENVELOPES);
    let cases = kit["cases"].as_array().expect("cases is an array");
    assert!(cases.len() > 1);
    for case in cases {
        let value = text(case, "record");
        let refused = parse_event(Offset::new(0), Some(value.as_bytes()), MAX_BYTES);
        let reason = refused.expect_err(text(case, "name")).to_string();
        assert_eq!(reason, text(case, "reason"), "{}", text(case, "name"));
    }
}

#[test]
fn a_record_value_over_the_limit_is_refused_whatever_member_holds_the_bytes() {
    // The limit counts the whole value, not `data` alone.
    let entry = &registry_types()[0];
    let padding = "x".repeat(MAX_BYTES);
    let mut envelope = load(&record(entry, IDS[0].0, &entry["samples"][0]));
    envelope["padding"] = json!(padding);
    let value = envelope.to_string();
    let refused = parse_event(Offset::new(0), Some(value.as_bytes()), MAX_BYTES);
    assert_eq!(refused.expect_err("too large"), RejectReason::TooLarge);
    let shell = format!(
        "{{\"id\":\"{}\",\"type\":\"a\",\"occurredAt\":\"2026-11-28T10:15:30Z\",\"data\":\"\"}}",
        IDS[0].0
    );
    let exact = shell.replace(
        "\"data\":\"\"",
        &format!("\"data\":\"{}\"", "x".repeat(MAX_BYTES - shell.len())),
    );
    assert_eq!(exact.len(), MAX_BYTES);
    assert!(parse_event(Offset::new(0), Some(exact.as_bytes()), MAX_BYTES).is_ok());
    assert!(
        parse_event(
            Offset::new(0),
            Some(format!("{exact} ").as_bytes()),
            MAX_BYTES
        )
        .is_err()
    );
}
