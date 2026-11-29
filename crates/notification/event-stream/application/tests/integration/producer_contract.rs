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
/// The one place that maps an owner service to the namespace its type names start with.
const OWNER_PREFIXES: [(&str, &str); 1] = [("user-service", "user.")];
/// The known `EVENT_TYPES` line of the repository, which must list exactly the registry.
const EVENT_TYPES_LINE: &str = include_str!("../../../../../../docs/conformance/event-types.txt");
/// The family of names that is reserved for the registered account notifications.
const RESERVED_FAMILY: &str = "user.account.";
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
    if let Some(allowed) = schema.get("enum") {
        let allowed = allowed.as_array().ok_or("enum is an array")?;
        if !allowed.contains(value) {
            return Err(format!("{path}: not one of the enum values"));
        }
        if schema.get("type").is_none() {
            return Ok(());
        }
    }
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

/// The namespace prefix of `owner`, or none for an unknown owner.
fn owner_prefix(owner: &str) -> Option<&'static str> {
    OWNER_PREFIXES
        .iter()
        .find(|(name, _prefix)| *name == owner)
        .map(|(_name, prefix)| *prefix)
}

/// Checks the rules of one registry entry that need no other entry; returns the first breach.
fn validate_entry(entry: &Value) -> Result<(), String> {
    let name = text(entry, "name");
    EventType::new(name.to_owned()).map_err(|_error| format!("{name}: not an event type name"))?;
    if !SCOPES.contains(&text(entry, "scope")) {
        return Err(format!("{name}: unknown scope"));
    }
    let owner = text(entry, "owner");
    let prefix = owner_prefix(owner).ok_or_else(|| format!("{name}: unknown owner {owner}"))?;
    if !name.starts_with(prefix) || name.len() == prefix.len() {
        return Err(format!("{name}: owner {owner} writes only {prefix}* names"));
    }
    if text(entry, "description").is_empty() {
        return Err(format!("{name}: no description"));
    }
    if entry["dataSchema"]["type"] != "object" {
        return Err(format!("{name}: data is an object"));
    }
    Ok(())
}

/// Checks `deprecated` and `replacedBy` of every entry against the whole registry.
fn validate_deprecation(types: &[Value]) -> Result<(), String> {
    for entry in types {
        let name = text(entry, "name");
        let deprecated = match entry.get("deprecated") {
            None => false,
            Some(Value::Bool(flag)) => *flag,
            Some(_) => return Err(format!("{name}: deprecated is a boolean")),
        };
        match entry.get("replacedBy") {
            None => {}
            Some(_) if !deprecated => {
                return Err(format!("{name}: replacedBy needs deprecated true"));
            }
            Some(Value::String(target)) => {
                let known = types.iter().any(|other| text(other, "name") == target);
                if !known || target == name {
                    return Err(format!("{name}: replacedBy names no other registered type"));
                }
            }
            Some(_) => return Err(format!("{name}: replacedBy is a string")),
        }
    }
    Ok(())
}

/// Checks every entry and the registry as a whole: unique names, a bounded size.
fn validate_registry(types: &[Value]) -> Result<(), String> {
    if types.is_empty() || types.len() > MAX_CATALOG {
        return Err("the registry is empty or too large".to_owned());
    }
    let mut names: Vec<&str> = types.iter().map(|entry| text(entry, "name")).collect();
    names.sort_unstable();
    names.dedup();
    if names.len() != types.len() {
        return Err("a type name occurs twice".to_owned());
    }
    for entry in types {
        validate_entry(entry)?;
    }
    validate_deprecation(types)
}

#[test]
fn registry_entries_are_well_formed_and_unique() {
    validate_registry(&registry_types()).unwrap_or_else(|why| panic!("{why}"));
}

#[test]
fn a_name_outside_the_namespace_of_its_owner_is_refused() {
    let mut types = registry_types();
    types[0]["name"] = json!("crm.account.password_changed");
    let why = validate_registry(&types).expect_err("wrong namespace");
    assert!(why.contains("writes only user."), "{why}");
    types[0]["name"] = json!("user.account.password_changed");
    types[0]["owner"] = json!("someone-else");
    assert!(validate_registry(&types).is_err());
    types[0]["owner"] = json!("user-service");
    types[0]["name"] = json!("user.");
    assert!(validate_registry(&types).is_err());
}

#[test]
fn a_duplicate_name_an_unknown_scope_and_a_bad_name_are_refused() {
    let mut types = registry_types();
    let first = types[0].clone();
    types.push(first);
    assert!(validate_registry(&types).is_err());
    let mut types = registry_types();
    types[0]["scope"] = json!("tenant");
    assert!(validate_registry(&types).is_err());
    let mut types = registry_types();
    types[0]["name"] = json!("user.Account.x");
    assert!(validate_registry(&types).is_err());
}

#[test]
fn deprecation_members_are_checked() {
    let mut types = registry_types();
    let target = text(&types[1], "name").to_owned();
    types[0]["deprecated"] = json!(true);
    types[0]["replacedBy"] = json!(target);
    assert_eq!(validate_registry(&types), Ok(()));
    types[0]["replacedBy"] = json!("user.account.nothing");
    assert!(validate_registry(&types).is_err(), "unknown target");
    types[0]["replacedBy"] = json!(text(&types[0], "name"));
    assert!(validate_registry(&types).is_err(), "replaced by itself");
    types[0]["replacedBy"] = json!(1);
    assert!(validate_registry(&types).is_err(), "not a string");
    types[0]["deprecated"] = json!("yes");
    assert!(validate_registry(&types).is_err(), "not a boolean");
    types[0]["deprecated"] = json!(false);
    types[0]["replacedBy"] = json!(target);
    assert!(
        validate_registry(&types).is_err(),
        "replacedBy without deprecated"
    );
}

#[test]
fn enum_is_checked_with_and_without_a_type() {
    let typed = json!({"type": "string", "enum": ["a", "b"]});
    assert!(check(&typed, &json!("a"), "data").is_ok());
    assert!(check(&typed, &json!("c"), "data").is_err());
    assert!(check(&typed, &json!(1), "data").is_err());
    let untyped = json!({"enum": ["a", 1]});
    assert!(check(&untyped, &json!(1), "data").is_ok());
    assert!(check(&untyped, &json!("z"), "data").is_err());
    let object = json!({"type": "object", "properties": {"k": {"type": "string", "enum": ["x"]}},
        "required": ["k"], "additionalProperties": false});
    assert!(check(&object, &json!({"k": "x"}), "data").is_ok());
    assert!(check(&object, &json!({"k": "y"}), "data").is_err());
}

/// The `EVENT_TYPES` line for `types`: sorted names, comma separated.
fn event_types_line(types: &[Value]) -> String {
    let mut names: Vec<&str> = types.iter().map(|entry| text(entry, "name")).collect();
    names.sort_unstable();
    names.join(",")
}

/// Checks that `line` is exactly the `EVENT_TYPES` of `types`.
fn check_event_types_line(types: &[Value], line: &str) -> Result<(), String> {
    let expected = event_types_line(types);
    (line.trim() == expected)
        .then_some(())
        .ok_or_else(|| format!("docs/conformance/event-types.txt must hold exactly: {expected}"))
}

#[test]
fn the_known_event_types_line_equals_the_registry() {
    // Adding a type to the line without a registry entry, or the reverse, fails here (CI).
    check_event_types_line(&registry_types(), EVENT_TYPES_LINE)
        .unwrap_or_else(|why| panic!("{why}"));
}

#[test]
fn a_type_missing_from_the_registry_or_from_the_line_is_refused() {
    let types = registry_types();
    let extra = format!("{},user.account.unregistered", event_types_line(&types));
    assert!(check_event_types_line(&types, &extra).is_err());
    let shorter = event_types_line(&types[1..]);
    assert!(check_event_types_line(&types, &shorter).is_err());
}

/// Every name of the reserved family that `body` mentions.
fn reserved_names(body: &str) -> Vec<String> {
    body.split(|c: char| !(c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '.'))
        .map(|token| token.trim_end_matches('.'))
        .filter(|token| token.starts_with(RESERVED_FAMILY))
        .map(|token| {
            // `<name>.v2` is the example of a breaking change of a registered name: the base counts.
            match token.rsplit_once(".v") {
                Some((base, version))
                    if !version.is_empty() && version.bytes().all(|byte| byte.is_ascii_digit()) =>
                {
                    base
                }
                _ => token,
            }
        })
        .filter(|name| name.len() > RESERVED_FAMILY.len())
        .map(str::to_owned)
        .collect()
}

/// The names of `names` that the registry does not hold.
fn unregistered<'a>(types: &[Value], names: &'a [String]) -> Vec<&'a str> {
    names
        .iter()
        .map(String::as_str)
        .filter(|name| !types.iter().any(|entry| text(entry, "name") == *name))
        .collect()
}

#[test]
fn every_reserved_name_the_docs_and_the_kit_use_is_registered() {
    let docs = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../docs");
    let types = registry_types();
    let mut mentioned = Vec::new();
    for dir in [docs.clone(), docs.join("conformance")] {
        for file in std::fs::read_dir(dir)
            .expect("docs is a directory")
            .flatten()
        {
            let path = file.path();
            let extension = path.extension().and_then(|ext| ext.to_str()).unwrap_or("");
            let skipped = path
                .file_name()
                .is_some_and(|name| name == "event-types.json");
            if ["md", "txt", "http", "json"].contains(&extension) && !skipped {
                mentioned.extend(reserved_names(
                    &std::fs::read_to_string(&path).expect("text"),
                ));
            }
        }
    }
    assert!(mentioned.len() > 1);
    let missing = unregistered(&types, &mentioned);
    assert!(
        missing.is_empty(),
        "types used without a registry entry: {missing:?}"
    );
}

#[test]
fn a_reserved_name_without_an_entry_is_found() {
    let types = registry_types();
    let names = reserved_names("see user.account.unregistered and user.account.name_changed.");
    assert_eq!(
        unregistered(&types, &names),
        vec!["user.account.unregistered"]
    );
    assert_eq!(reserved_names("the user.account.* family").len(), 0);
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
fn the_parser_keeps_the_scope_members_of_a_sample() {
    // The scope is enforced (#16): the parser keeps `userId` and `projectId` and delivers them.
    let entry = &registry_types()[0];
    assert_eq!(text(entry, "scope"), "user");
    let value = record(entry, IDS[0].0, &entry["samples"][0]);
    let event = parse_event(Offset::new(0), Some(value.as_bytes()), MAX_BYTES).expect("valid");
    let user = Uuid::parse_str("0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e00").expect("a UUID");
    assert_eq!(event.scope.user_id(), Some(user));
    assert_eq!(event.scope.project_id(), None);
    assert!(
        event
            .json
            .contains("\"userId\":\"0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e00\"")
    );
}

#[test]
fn a_project_event_keeps_its_project_id() {
    let mut entry = registry_types()[0].clone();
    entry["scope"] = json!("project");
    let value = record(&entry, IDS[0].0, &entry["samples"][0]);
    let event = parse_event(Offset::new(0), Some(value.as_bytes()), MAX_BYTES).expect("valid");
    assert_eq!(event.scope.user_id(), None);
    assert!(event.scope.project_id().is_some());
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
