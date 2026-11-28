//! The event type registry: reading `event-types.yaml`, checking it, and writing what is generated
//! from it (the `EVENT_TYPES` value and the table of `docs/producer-contract.md`).

use std::collections::BTreeSet;

use serde::Deserialize;
use serde_json::Value;

/// The only version of the registry format.
pub(crate) const VERSION: u32 = 1;

/// The longest event type name, and the most names of `EVENT_TYPES` (the limits of the service).
const MAX_NAME_LEN: usize = 128;
const MAX_TYPES: usize = 1_000;

/// The marker lines that enclose the generated table in the producer contract.
pub(crate) const TABLE_START: &str = "<!-- event-types:start -->";
pub(crate) const TABLE_END: &str = "<!-- event-types:end -->";

/// Which members of the envelope a type must carry, and so which subscriptions may receive it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Scope {
    /// No scope member: every subscriber of the type receives the event.
    None,
    /// `userId` is required.
    User,
    /// `projectId` is required.
    Project,
    /// `userId` and `projectId` are both required.
    Both,
}

impl Scope {
    const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::User => "user",
            Self::Project => "project",
            Self::Both => "both",
        }
    }
}

/// One registered event type.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TypeEntry {
    pub(crate) name: String,
    pub(crate) owner: String,
    pub(crate) scope: Scope,
    pub(crate) description: String,
    /// The JSON Schema of the `data` member.
    pub(crate) data: Value,
}

/// The content of `event-types.yaml`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Registry {
    pub(crate) version: u32,
    pub(crate) types: Vec<TypeEntry>,
}

/// Reads a registry from YAML text.
pub(crate) fn parse(text: &str) -> Result<Registry, String> {
    yaml_serde::from_str(text).map_err(|error| format!("event-types.yaml is not valid: {error}"))
}

/// Whether `name` is an event type name: 1 to 128 characters matching
/// `^[a-z][a-z0-9]*([._-][a-z0-9]+)*$`.
pub(crate) fn is_type_name(name: &str) -> bool {
    if name.is_empty() || name.len() > MAX_NAME_LEN {
        return false;
    }
    let mut previous_separator = true;
    for (position, byte) in name.bytes().enumerate() {
        let alphanumeric = byte.is_ascii_lowercase() || (byte.is_ascii_digit() && position > 0);
        let separator = position > 0 && matches!(byte, b'.' | b'_' | b'-');
        if separator && previous_separator {
            return false;
        }
        if !(alphanumeric || separator) {
            return false;
        }
        previous_separator = separator;
    }
    !previous_separator
}

/// An owner is a service name: lowercase words separated by single hyphens.
fn is_owner(owner: &str) -> bool {
    !owner.is_empty()
        && owner.split('-').all(|word| {
            !word.is_empty()
                && word
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
        && owner.starts_with(|first: char| first.is_ascii_lowercase())
}

/// The problems of a registry, one line each; empty when it is valid.
pub(crate) fn check(registry: &Registry) -> Vec<String> {
    let mut problems = check_header(registry);
    let mut seen = BTreeSet::new();
    for entry in &registry.types {
        if !seen.insert(entry.name.as_str()) {
            problems.push(format!("`{}` is listed more than once", entry.name));
        }
        problems.extend(check_entry(entry));
    }
    problems
}

/// The problems of the version and of the number of types.
fn check_header(registry: &Registry) -> Vec<String> {
    let mut problems = Vec::new();
    if registry.version != VERSION {
        problems.push(format!(
            "version is {}, the only supported version is {VERSION}",
            registry.version
        ));
    }
    if registry.types.is_empty() {
        problems.push("the registry lists no type".to_owned());
    }
    if registry.types.len() > MAX_TYPES {
        problems.push(format!("more than {MAX_TYPES} types"));
    }
    problems
}

/// The problems of one entry, without the duplicate check.
fn check_entry(entry: &TypeEntry) -> Vec<String> {
    let name = &entry.name;
    let mut problems = Vec::new();
    if !is_type_name(name) {
        problems.push(format!(
            "`{name}` is not an event type name (^[a-z][a-z0-9]*([._-][a-z0-9]+)*$, at most {MAX_NAME_LEN} characters)"
        ));
    }
    if !is_owner(&entry.owner) {
        problems.push(format!(
            "`{name}`: owner `{}` is not a service name (lowercase words joined by hyphens)",
            entry.owner
        ));
    }
    if entry.description.trim().is_empty() {
        problems.push(format!("`{name}`: description is empty"));
    }
    problems.extend(check_schema(name, &entry.data));
    problems
}

/// A data schema must be a JSON Schema object that describes an object.
fn check_schema(name: &str, schema: &Value) -> Vec<String> {
    let Some(map) = schema.as_object() else {
        return vec![format!("`{name}`: data is not a JSON Schema object")];
    };
    let mut problems = Vec::new();
    if map.get("type").and_then(Value::as_str) != Some("object") {
        problems.push(format!("`{name}`: data must have `type: object`"));
    }
    if map.get("additionalProperties").is_none() {
        problems.push(format!(
            "`{name}`: data must say `additionalProperties` (true or false), so that evolution is explicit"
        ));
    }
    problems
}

/// The names, distinct and in byte order.
fn names(registry: &Registry) -> BTreeSet<&str> {
    registry
        .types
        .iter()
        .map(|entry| entry.name.as_str())
        .collect()
}

/// The value of `EVENT_TYPES`: the names, comma-separated, in byte order.
pub(crate) fn event_types_value(registry: &Registry) -> String {
    names(registry).into_iter().collect::<Vec<_>>().join(",")
}

/// The table of the producer contract: one row per type, in byte order of the name.
pub(crate) fn table(registry: &Registry) -> String {
    let mut entries: Vec<&TypeEntry> = registry.types.iter().collect();
    entries.sort_by(|left, right| left.name.cmp(&right.name));
    let mut lines = vec![
        "| Type | Owner | Scope | Meaning |".to_owned(),
        "| --- | --- | --- | --- |".to_owned(),
    ];
    lines.extend(entries.into_iter().map(|entry| {
        format!(
            "| `{}` | `{}` | {} | {} |",
            entry.name,
            entry.owner,
            entry.scope.as_str(),
            entry.description.trim().replace('|', "\\|"),
        )
    }));
    lines.push(String::new());
    lines.join("\n")
}

/// The text between the markers of a document, or `None` when a marker is missing.
pub(crate) fn between_markers(document: &str) -> Option<&str> {
    let (_, rest) = document.split_once(TABLE_START)?;
    let (inside, _) = rest.split_once(TABLE_END)?;
    Some(inside.trim_matches('\n'))
}

/// The registered names a configuration text sets in `EVENT_TYPES` that the registry does not list.
pub(crate) fn unregistered(registry: &Registry, text: &str) -> Vec<String> {
    let known = names(registry);
    let mut missing = Vec::new();
    for line in text.lines() {
        let Some(value) = configured_value(line) else {
            continue;
        };
        for name in value.split(',').map(str::trim).filter(|n| !n.is_empty()) {
            if !known.contains(name) && !missing.iter().any(|seen| seen == name) {
                missing.push(name.to_owned());
            }
        }
    }
    missing
}

/// The value of an `EVENT_TYPES=...` or `EVENT_TYPES: ...` line (an environment file or a compose
/// file); `None` for any other line and for a value that is built from another variable.
fn configured_value(line: &str) -> Option<&str> {
    let trimmed = line.trim().trim_start_matches('-').trim();
    let trimmed = trimmed.strip_prefix("export ").unwrap_or(trimmed);
    let rest = trimmed.strip_prefix("EVENT_TYPES")?;
    let value = rest.strip_prefix('=').or_else(|| rest.strip_prefix(':'))?;
    let value = value.trim().trim_matches(['"', '\'']);
    (!value.contains('$')).then_some(value)
}
