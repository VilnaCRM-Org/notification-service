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

/// The words that a history parameter must not contain, in any letter case: a parameter named like
/// a credential or an address never reaches the table of notifications (decision D7 of issue 17).
pub(crate) const FORBIDDEN_PARAMETER_WORDS: [&str; 8] = [
    "password", "token", "secret", "code", "otp", "recovery", "email", "mail",
];

/// The JSON Schema types of a value that the history can keep as a parameter.
const SCALAR_TYPES: [&str; 4] = ["string", "number", "integer", "boolean"];

/// What the notification history keeps of a type: the members of `data` it copies into the
/// parameters of a notification.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct History {
    /// Members of `data` that are scalars; none when the history keeps the type code only.
    #[serde(default)]
    pub(crate) parameters: Vec<String>,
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
    /// Present when the notification history stores the type.
    #[serde(default)]
    pub(crate) history: Option<History>,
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
        let separator = matches!(byte, b'.' | b'_' | b'-');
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
    problems.extend(check_history(entry));
    problems
}

/// The problems of the history parameters of an entry; none for an entry without `history`.
fn check_history(entry: &TypeEntry) -> Vec<String> {
    let Some(history) = &entry.history else {
        return Vec::new();
    };
    let properties = entry.data.get("properties").and_then(Value::as_object);
    let mut seen = BTreeSet::new();
    let mut problems = Vec::new();
    for member in &history.parameters {
        if !seen.insert(member.as_str()) {
            problems.push(format!(
                "`{}`: history parameter `{member}` is listed more than once",
                entry.name
            ));
        }
        let schema = properties.and_then(|map| map.get(member));
        problems.extend(check_parameter(&entry.name, member, schema));
    }
    problems
}

/// The problems of one history parameter, given the schema of the `data` property of that name.
fn check_parameter(name: &str, member: &str, schema: Option<&Value>) -> Vec<String> {
    let mut problems = Vec::new();
    if !is_member_name(member) {
        problems.push(format!(
            "`{name}`: history parameter `{member}` is not a member name (^[a-z][A-Za-z0-9]*$)"
        ));
    }
    if let Some(word) = forbidden_word(member) {
        problems.push(format!(
            "`{name}`: history parameter `{member}` is named like a credential or an address (it contains `{word}`)"
        ));
    }
    match schema {
        None => problems.push(format!(
            "`{name}`: history parameter `{member}` is not a property of data"
        )),
        Some(schema) if !is_scalar_schema(schema) => problems.push(format!(
            "`{name}`: history parameter `{member}` is not a scalar (string, number, integer or boolean)"
        )),
        Some(_) => {}
    }
    problems
}

/// Whether `member` matches `^[a-z][A-Za-z0-9]*$`.
pub(crate) fn is_member_name(member: &str) -> bool {
    let mut bytes = member.bytes();
    bytes.next().is_some_and(|first| first.is_ascii_lowercase())
        && bytes.all(|byte| byte.is_ascii_alphanumeric())
}

/// The first of the forbidden words that `member` contains, in any letter case.
pub(crate) fn forbidden_word(member: &str) -> Option<&'static str> {
    let lower = member.to_ascii_lowercase();
    FORBIDDEN_PARAMETER_WORDS
        .into_iter()
        .find(|word| lower.contains(word))
}

/// Whether a property schema says that the value is a string, a number, an integer or a boolean.
fn is_scalar_schema(schema: &Value) -> bool {
    schema
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(|kind| SCALAR_TYPES.contains(&kind))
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

/// The value of `HISTORY_EVENT_TYPES`: the types that carry `history`, in byte order, each followed
/// by `:` and its parameters joined by `+` in byte order when it has any.
pub(crate) fn history_types_value(registry: &Registry) -> String {
    let mut entries: Vec<&TypeEntry> = registry
        .types
        .iter()
        .filter(|entry| entry.history.is_some())
        .collect();
    entries.sort_by(|left, right| left.name.cmp(&right.name));
    entries
        .into_iter()
        .map(|entry| {
            let parameters = sorted_parameters(entry);
            if parameters.is_empty() {
                entry.name.clone()
            } else {
                format!("{}:{}", entry.name, parameters.join("+"))
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// The history parameters of an entry, distinct and in byte order.
fn sorted_parameters(entry: &TypeEntry) -> Vec<&str> {
    let parameters: BTreeSet<&str> = entry
        .history
        .iter()
        .flat_map(|history| history.parameters.iter().map(String::as_str))
        .collect();
    parameters.into_iter().collect()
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
        let Some(value) = configured_value(line, "EVENT_TYPES") else {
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

/// The value of a `<variable>=...` or `<variable>: ...` line (an environment file or a compose
/// file); `None` for any other line and for a value that is built from another variable.
fn configured_value<'a>(line: &'a str, variable: &str) -> Option<&'a str> {
    let trimmed = line.trim().trim_start_matches('-').trim();
    let trimmed = trimmed.strip_prefix("export ").unwrap_or(trimmed);
    let rest = trimmed.strip_prefix(variable)?;
    let value = rest.strip_prefix('=').or_else(|| rest.strip_prefix(':'))?;
    let value = value.trim().trim_matches(['"', '\'']);
    (!value.contains('$')).then_some(value)
}

/// What a configuration text sets in `HISTORY_EVENT_TYPES` that the registry does not allow, one
/// problem per entry and fault. An entry is `<type>` or `<type>:<member>+<member>`; it must name a
/// registered type that carries `history` and list exactly the parameters of the registry, none of
/// them named like a credential or an address.
pub(crate) fn history_problems(registry: &Registry, text: &str) -> Vec<String> {
    let mut problems = Vec::new();
    for line in text.lines() {
        let Some(value) = configured_value(line, "HISTORY_EVENT_TYPES") else {
            continue;
        };
        for entry in value.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            problems.extend(history_entry_problems(registry, entry));
        }
    }
    problems
}

/// The problems of one entry of `HISTORY_EVENT_TYPES`.
fn history_entry_problems(registry: &Registry, entry: &str) -> Vec<String> {
    let (name, members) = entry
        .split_once(':')
        .map_or((entry, None), |(name, members)| (name, Some(members)));
    let configured: Option<Vec<&str>> = members.map(|list| list.split('+').collect());
    if configured
        .iter()
        .flatten()
        .any(|member| !is_member_name(member))
    {
        return vec![format!(
            "sets HISTORY_EVENT_TYPES to `{entry}`, which is not `<type>` or `<type>:<member>+<member>` with member names of ^[a-z][A-Za-z0-9]*$"
        )];
    }
    let configured: BTreeSet<&str> = configured.into_iter().flatten().collect();
    let mut problems = Vec::new();
    for member in &configured {
        if forbidden_word(member).is_some() {
            problems.push(format!(
                "sets HISTORY_EVENT_TYPES to `{entry}`, whose parameter `{member}` is named like a credential or an address"
            ));
        }
    }
    problems.extend(history_registry_problems(registry, name, &configured));
    problems
}

/// The problems of a configured type and parameter set against the registry.
fn history_registry_problems(
    registry: &Registry,
    name: &str,
    configured: &BTreeSet<&str>,
) -> Vec<String> {
    let Some(entry) = registry.types.iter().find(|entry| entry.name == name) else {
        return vec![format!(
            "sets HISTORY_EVENT_TYPES to `{name}`, which is not in the registry"
        )];
    };
    if entry.history.is_none() {
        return vec![format!(
            "sets HISTORY_EVENT_TYPES to `{name}`, which the registry does not mark with `history`"
        )];
    }
    let registered: BTreeSet<&str> = sorted_parameters(entry).into_iter().collect();
    if &registered == configured {
        return Vec::new();
    }
    vec![format!(
        "sets HISTORY_EVENT_TYPES to `{name}` with the parameters [{}], the registry lists [{}]",
        join(configured),
        join(&registered)
    )]
}

/// The members joined by `+`.
fn join(members: &BTreeSet<&str>) -> String {
    members.iter().copied().collect::<Vec<_>>().join("+")
}
