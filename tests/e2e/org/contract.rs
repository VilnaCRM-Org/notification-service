//! The contract preflight: the registry, the envelope rules and the compose values (story 3.2b).
//!
//! The suite writes events as a producer does, so it reads the same sources of truth: `event-types.yaml` for the types,
//! their scope and the schema of `data`, and `producer-kit/manifest.json` for the envelope rules. The schema check is a
//! hand-written subset that supports exactly the vocabulary of the registry; a keyword outside it fails the check
//! instead of passing silently. The preflight runs before the seed, so that a renamed type or a drifting compose value
//! fails first, with the component `contract`.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::Value;
use tokio::process::Command;
use uuid::Uuid;

/// The component of a failed preflight.
pub(crate) const COMPONENT: &str = "contract";

/// A failure of the contract, in the form of the report (D15).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ContractError {
    /// The component that failed: `contract` or `producer`.
    pub(crate) component: &'static str,
    /// What was wanted or what was found; it never holds a token.
    pub(crate) what: String,
}

impl ContractError {
    /// A failure of the preflight.
    pub(crate) fn new(what: impl Into<String>) -> Self {
        Self {
            component: COMPONENT,
            what: what.into(),
        }
    }
}

impl fmt::Display for ContractError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.component, self.what)
    }
}

impl std::error::Error for ContractError {}

/// The scope of an event type: which of `userId` and `projectId` an event of the type carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scope {
    /// Neither member.
    None,
    /// `userId`.
    User,
    /// `projectId`.
    Project,
    /// Both members.
    Both,
}

impl Scope {
    /// The scope that the registry word `word` names.
    fn parse(word: &str) -> Option<Self> {
        match word {
            "none" => Some(Self::None),
            "user" => Some(Self::User),
            "project" => Some(Self::Project),
            "both" => Some(Self::Both),
            _ => None,
        }
    }

    /// Whether an event of this scope carries `userId`.
    pub(crate) const fn has_user(self) -> bool {
        matches!(self, Self::User | Self::Both)
    }

    /// Whether an event of this scope carries `projectId`.
    pub(crate) const fn has_project(self) -> bool {
        matches!(self, Self::Project | Self::Both)
    }
}

/// The types that the suite writes and the scope that the pinned producers give them (D10).
pub(crate) const SUITE_TYPES: [(&str, Scope); 8] = [
    ("crm.broadcast", Scope::None),
    ("user.account.all_sessions_revoked", Scope::User),
    ("user.account.email_changed", Scope::User),
    ("user.account.name_changed", Scope::User),
    ("user.account.password_changed", Scope::User),
    ("user.account.password_reset", Scope::User),
    ("user.account.two_factor_disabled", Scope::User),
    ("user.account.two_factor_enabled", Scope::User),
];

/// One registered event type.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EventType {
    /// The scope of the type.
    pub(crate) scope: Scope,
    /// The JSON schema of `data`.
    pub(crate) schema: Value,
}

/// `event-types.yaml`, as far as a producer needs it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Registry {
    types: BTreeMap<String, EventType>,
}

impl Registry {
    /// Reads the registry in `text`; the vocabulary of every schema is checked.
    pub(crate) fn parse(text: &str) -> Result<Self, ContractError> {
        let document: Value = yaml_serde::from_str(text).map_err(|error| {
            ContractError::new(format!("event-types.yaml is not YAML: {error}"))
        })?;
        let entries = document
            .get("types")
            .and_then(Value::as_array)
            .ok_or_else(|| ContractError::new("event-types.yaml has no list `types`"))?;
        let mut types = BTreeMap::new();
        for entry in entries {
            let name = entry
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| ContractError::new("a registry entry has no `name`"))?;
            let scope = entry
                .get("scope")
                .and_then(Value::as_str)
                .and_then(Scope::parse)
                .ok_or_else(|| {
                    ContractError::new(format!("the type {name} has no valid `scope`"))
                })?;
            let schema = entry.get("data").ok_or_else(|| {
                ContractError::new(format!("the type {name} has no `data` schema"))
            })?;
            check_vocabulary(schema)
                .map_err(|error| ContractError::new(format!("the schema of {name}: {error}")))?;
            if types
                .insert(
                    name.to_owned(),
                    EventType {
                        scope,
                        schema: schema.clone(),
                    },
                )
                .is_some()
            {
                return Err(ContractError::new(format!(
                    "the type {name} is listed twice"
                )));
            }
        }
        Ok(Self { types })
    }

    /// Reads `event-types.yaml` of the checkout below `root`.
    pub(crate) fn read(root: &Path) -> Result<Self, ContractError> {
        let path = root.join("event-types.yaml");
        let text = std::fs::read_to_string(&path).map_err(|error| {
            ContractError::new(format!("{} cannot be read: {error}", path.display()))
        })?;
        Self::parse(&text)
    }

    /// The registered type `name`.
    pub(crate) fn get(&self, name: &str) -> Option<&EventType> {
        self.types.get(name)
    }

    /// Fails when a type that the suite writes is not registered or has another scope than the suite assumes.
    pub(crate) fn check_suite_types(&self) -> Result<(), ContractError> {
        for (name, scope) in SUITE_TYPES {
            match self.get(name) {
                None => {
                    return Err(ContractError::new(format!(
                        "the type {name}, which the suite writes, is not registered"
                    )));
                }
                Some(found) if found.scope != scope => {
                    return Err(ContractError::new(format!(
                        "the type {name} has the scope {:?}, the suite writes it with {scope:?}",
                        found.scope
                    )));
                }
                Some(_) => {}
            }
        }
        Ok(())
    }
}

/// The keywords of the schemas of the registry.
const KEYWORDS: [&str; 9] = [
    "$schema",
    "type",
    "required",
    "properties",
    "additionalProperties",
    "minLength",
    "maxLength",
    "enum",
    "minimum",
];

/// The JSON types that the registry uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Object,
    String,
    Integer,
}

impl Kind {
    fn of(schema: &serde_json::Map<String, Value>) -> Result<Self, String> {
        match schema.get("type").and_then(Value::as_str) {
            Some("object") => Ok(Self::Object),
            Some("string") => Ok(Self::String),
            Some("integer") => Ok(Self::Integer),
            Some(other) => Err(format!("the type `{other}` is not supported")),
            None => Err("a schema has no `type`".to_owned()),
        }
    }

    /// The keywords that only this type takes.
    const fn own_keywords(self) -> &'static [&'static str] {
        match self {
            Self::Object => &["required", "properties", "additionalProperties"],
            Self::String => &["minLength", "maxLength"],
            Self::Integer => &["minimum"],
        }
    }
}

/// Fails on the first keyword outside the vocabulary of the registry, or on a keyword of another type.
fn check_vocabulary(schema: &Value) -> Result<(), String> {
    let object = schema
        .as_object()
        .ok_or_else(|| "a schema is not an object".to_owned())?;
    let kind = Kind::of(object)?;
    let mut allowed: Vec<&str> = vec!["$schema", "type", "enum"];
    allowed.extend(kind.own_keywords());
    for keyword in object.keys() {
        if !KEYWORDS.contains(&keyword.as_str()) {
            return Err(format!("the keyword `{keyword}` is not supported"));
        }
        if !allowed.contains(&keyword.as_str()) {
            return Err(format!(
                "the keyword `{keyword}` does not belong to the type {kind:?}"
            ));
        }
    }
    if let Some(properties) = object.get("properties") {
        let properties = properties
            .as_object()
            .ok_or_else(|| "`properties` is not an object".to_owned())?;
        for (name, child) in properties {
            check_vocabulary(child).map_err(|error| format!("{name}: {error}"))?;
        }
    }
    Ok(())
}

/// Validates `value` against `schema`; the error names the path of the first member that breaks a rule.
pub(crate) fn validate(schema: &Value, value: &Value) -> Result<(), String> {
    check_value(schema, value, "data")
}

fn check_value(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    check_vocabulary_node(schema)?;
    let object = schema
        .as_object()
        .ok_or_else(|| format!("{path}: the schema is not an object"))?;
    let kind = Kind::of(object).map_err(|error| format!("{path}: {error}"))?;
    if let Some(allowed) = object.get("enum") {
        let allowed = allowed
            .as_array()
            .ok_or_else(|| format!("{path}: `enum` is not a list"))?;
        if !allowed.contains(value) {
            return Err(format!("{path}: is not one of the values of `enum`"));
        }
    }
    match kind {
        Kind::Object => check_object(object, value, path),
        Kind::String => check_string(object, value, path),
        Kind::Integer => check_integer(object, value, path),
    }
}

/// The keyword rules of one node, without its children.
fn check_vocabulary_node(schema: &Value) -> Result<(), String> {
    let object = schema
        .as_object()
        .ok_or_else(|| "a schema is not an object".to_owned())?;
    let kind = Kind::of(object)?;
    for keyword in object.keys() {
        let known = ["$schema", "type", "enum"].contains(&keyword.as_str())
            || kind.own_keywords().contains(&keyword.as_str());
        if !known {
            return Err(format!(
                "the keyword `{keyword}` is not supported for {kind:?}"
            ));
        }
    }
    Ok(())
}

fn check_object(
    schema: &serde_json::Map<String, Value>,
    value: &Value,
    path: &str,
) -> Result<(), String> {
    let members = value
        .as_object()
        .ok_or_else(|| format!("{path}: is not an object"))?;
    if let Some(required) = schema.get("required") {
        let required = required
            .as_array()
            .ok_or_else(|| format!("{path}: `required` is not a list"))?;
        for name in required {
            let name = name
                .as_str()
                .ok_or_else(|| format!("{path}: `required` holds a non-string"))?;
            if !members.contains_key(name) {
                return Err(format!("{path}: lacks the member `{name}`"));
            }
        }
    }
    let empty = serde_json::Map::new();
    let properties = match schema.get("properties") {
        None => &empty,
        Some(found) => found
            .as_object()
            .ok_or_else(|| format!("{path}: `properties` is not an object"))?,
    };
    let closed = match schema.get("additionalProperties") {
        None | Some(Value::Bool(true)) => false,
        Some(Value::Bool(false)) => true,
        Some(_) => return Err(format!("{path}: `additionalProperties` must be a boolean")),
    };
    for (name, member) in members {
        match properties.get(name) {
            Some(child) => check_value(child, member, &format!("{path}.{name}"))?,
            None if closed => {
                return Err(format!(
                    "{path}: has the member `{name}` that the schema does not list"
                ));
            }
            None => {}
        }
    }
    Ok(())
}

fn limit(
    schema: &serde_json::Map<String, Value>,
    keyword: &str,
    path: &str,
) -> Result<Option<u64>, String> {
    schema.get(keyword).map_or(Ok(None), |found| {
        found
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("{path}: `{keyword}` is not a non-negative integer"))
    })
}

fn check_string(
    schema: &serde_json::Map<String, Value>,
    value: &Value,
    path: &str,
) -> Result<(), String> {
    let text = value
        .as_str()
        .ok_or_else(|| format!("{path}: is not a string"))?;
    let length = u64::try_from(text.chars().count()).unwrap_or(u64::MAX);
    if let Some(minimum) = limit(schema, "minLength", path)?
        && length < minimum
    {
        return Err(format!("{path}: is shorter than `minLength` {minimum}"));
    }
    if let Some(maximum) = limit(schema, "maxLength", path)?
        && length > maximum
    {
        return Err(format!("{path}: is longer than `maxLength` {maximum}"));
    }
    Ok(())
}

fn check_integer(
    schema: &serde_json::Map<String, Value>,
    value: &Value,
    path: &str,
) -> Result<(), String> {
    let number = value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|big| i64::try_from(big).ok()))
        .ok_or_else(|| format!("{path}: is not an integer"))?;
    if let Some(minimum) = schema.get("minimum") {
        let minimum = minimum
            .as_i64()
            .ok_or_else(|| format!("{path}: `minimum` is not an integer"))?;
        if number < minimum {
            return Err(format!("{path}: is below `minimum` {minimum}"));
        }
    }
    Ok(())
}

/// Why the envelope rules refuse a record value; the words are those of the service and of `producer-kit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The value is larger than the kit allows.
    TooLarge,
    /// The value is not a JSON object with each envelope member once.
    Shape,
    /// `id` is not a hyphenated UUID.
    Id,
    /// `type` is not an event type name.
    Type,
    /// `occurredAt` is not a UTC time.
    OccurredAt,
    /// `userId` or `projectId` is not a scope id.
    Scope,
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TooLarge => "value too large",
            Self::Shape => "not a JSON object with the envelope members",
            Self::Id => "invalid id",
            Self::Type => "invalid type",
            Self::OccurredAt => "invalid occurredAt",
            Self::Scope => "invalid scope",
        })
    }
}

/// The members of an envelope as they were read.
#[derive(Default)]
struct Members {
    id: Option<String>,
    event_type: Option<String>,
    occurred_at: Option<String>,
    data: Option<IgnoredAny>,
    user_id: Option<Value>,
    project_id: Option<Value>,
}

struct MembersVisitor;

impl<'de> Visitor<'de> for MembersVisitor {
    type Value = Members;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an envelope object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Members, A::Error> {
        let mut members = Members::default();
        let mut names = HashSet::new();
        while let Some(name) = map.next_key::<String>()? {
            match name.as_str() {
                "id" => members.id = Some(map.next_value()?),
                "type" => members.event_type = Some(map.next_value()?),
                "occurredAt" => members.occurred_at = Some(map.next_value()?),
                "data" => members.data = Some(map.next_value()?),
                "userId" => members.user_id = Some(map.next_value()?),
                "projectId" => members.project_id = Some(map.next_value()?),
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
            if !names.insert(name) {
                return Err(de::Error::custom("a member name occurs twice"));
            }
        }
        Ok(members)
    }
}

impl<'de> Deserialize<'de> for Members {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(MembersVisitor)
    }
}

/// The rules of the envelope that `producer-kit/manifest.json` pins (the checks of the service's parser): the size,
/// a JSON object with `id`, `type`, `occurredAt` and `data` once each and no repeated member name, a hyphenated UUID
/// as `id`, an event type name, a UTC time and scope ids that match their grammar.
pub(crate) fn check_envelope(value: &[u8], max_bytes: usize) -> Result<(), Refusal> {
    if value.len() > max_bytes {
        return Err(Refusal::TooLarge);
    }
    let text = std::str::from_utf8(value).map_err(|_error| Refusal::Shape)?;
    let members: Members = serde_json::from_str(text).map_err(|_error| Refusal::Shape)?;
    let (Some(id), Some(event_type), Some(occurred_at), Some(_data)) = (
        members.id,
        members.event_type,
        members.occurred_at,
        members.data,
    ) else {
        return Err(Refusal::Shape);
    };
    if id.len() != 36 || Uuid::try_parse(&id).is_err() {
        return Err(Refusal::Id);
    }
    if !is_type_name(&event_type) {
        return Err(Refusal::Type);
    }
    if !is_utc_time(&occurred_at) {
        return Err(Refusal::OccurredAt);
    }
    for scope in [members.user_id, members.project_id].into_iter().flatten() {
        if !matches!(&scope, Value::String(text) if is_scope_id(text)) {
            return Err(Refusal::Scope);
        }
    }
    Ok(())
}

/// `^[a-z][a-z0-9]*([._-][a-z0-9]+)*$`, 1 to 128 characters.
fn is_type_name(text: &str) -> bool {
    if text.is_empty()
        || text.len() > 128
        || !text.starts_with(|first: char| first.is_ascii_lowercase())
    {
        return false;
    }
    text.split(['.', '_', '-']).all(|part| {
        !part.is_empty()
            && part
                .chars()
                .all(|character| character.is_ascii_lowercase() || character.is_ascii_digit())
    })
}

/// `^[A-Za-z0-9._:-]+$`, 1 to 128 characters.
fn is_scope_id(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 128
        && text
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || ".:_-".contains(character))
}

/// An RFC 3339 time in UTC from 1970: `YYYY-MM-DDTHH:MM:SS`, an optional fraction of one or more digits, then `Z` or
/// `+00:00`.
fn is_utc_time(text: &str) -> bool {
    let Some(body) = text
        .strip_suffix('Z')
        .or_else(|| text.strip_suffix("+00:00"))
    else {
        return false;
    };
    let Some((head, fraction)) = body.is_char_boundary(19).then(|| body.split_at(19)) else {
        return false;
    };
    let fraction_valid = match fraction.as_bytes() {
        [] => true,
        [b'.', digits @ ..] => !digits.is_empty() && digits.iter().all(u8::is_ascii_digit),
        _ => false,
    };
    fraction_valid && is_calendar_time(head.as_bytes())
}

/// The number that the ASCII digits at `range` of `bytes` write.
fn digits(bytes: &[u8], range: std::ops::Range<usize>) -> Option<i16> {
    let part = bytes.get(range)?;
    part.iter().try_fold(0_i16, |number, &byte| {
        byte.is_ascii_digit().then(|| {
            number
                .saturating_mul(10)
                .saturating_add(i16::from(byte.saturating_sub(b'0')))
        })
    })
}

/// `YYYY-MM-DDTHH:MM:SS` with a day of the calendar, hour 0 to 23, minute 0 to 59 and second 0 to 60.
fn is_calendar_time(bytes: &[u8]) -> bool {
    let separated = [(4, b'-'), (7, b'-'), (10, b'T'), (13, b':'), (16, b':')]
        .iter()
        .all(|&(position, separator)| bytes.get(position) == Some(&separator));
    let (Some(year), Some(month), Some(day), Some(hour), Some(minute), Some(second)) = (
        digits(bytes, 0..4),
        digits(bytes, 5..7),
        digits(bytes, 8..10),
        digits(bytes, 11..13),
        digits(bytes, 14..16),
        digits(bytes, 17..19),
    ) else {
        return false;
    };
    let date = i8::try_from(month)
        .ok()
        .zip(i8::try_from(day).ok())
        .is_some_and(|(month, day)| jiff::civil::Date::new(year, month, day).is_ok());
    separated && year >= 1970 && date && hour <= 23 && minute <= 59 && second <= 60
}

/// One sample of `producer-kit/manifest.json` with the bytes of its file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Sample {
    /// The file below `producer-kit/`.
    pub(crate) file: String,
    /// Whether the rules accept the sample.
    pub(crate) accepted: bool,
    /// The refusal text of a refused sample.
    pub(crate) reason: Option<String>,
    /// The content of the file.
    pub(crate) bytes: Vec<u8>,
}

/// The conformance kit: the samples and the size limit of its manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Kit {
    /// The largest record value the kit allows.
    pub(crate) max_bytes: usize,
    /// The samples.
    pub(crate) samples: Vec<Sample>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    max_data_bytes: usize,
    samples: Vec<ManifestSample>,
}

#[derive(Deserialize)]
struct ManifestSample {
    file: String,
    accepted: bool,
    reason: Option<String>,
}

impl Kit {
    /// Reads `manifest.json` and the sample files of the kit directory `directory`.
    pub(crate) fn read(directory: &Path) -> Result<Self, ContractError> {
        let path = directory.join("manifest.json");
        let text = std::fs::read_to_string(&path).map_err(|error| {
            ContractError::new(format!("{} cannot be read: {error}", path.display()))
        })?;
        let manifest: Manifest = serde_json::from_str(&text).map_err(|error| {
            ContractError::new(format!("{} is not a manifest: {error}", path.display()))
        })?;
        let mut samples = Vec::new();
        for sample in manifest.samples {
            let file = directory.join(&sample.file);
            let bytes = std::fs::read(&file).map_err(|error| {
                ContractError::new(format!("{} cannot be read: {error}", file.display()))
            })?;
            samples.push(Sample {
                file: sample.file,
                accepted: sample.accepted,
                reason: sample.reason,
                bytes: bytes.trim_ascii_end().to_vec(),
            });
        }
        Ok(Self {
            max_bytes: manifest.max_data_bytes,
            samples,
        })
    }

    /// Runs every sample through the envelope rules: each must get the verdict and the reason the manifest states.
    pub(crate) fn verify(&self) -> Result<(), ContractError> {
        if self.samples.is_empty() {
            return Err(ContractError::new(
                "the manifest of the kit lists no sample",
            ));
        }
        for sample in &self.samples {
            let verdict = check_envelope(&sample.bytes, self.max_bytes);
            let reason = verdict.err().map(|refusal| refusal.to_string());
            if verdict.is_ok() != sample.accepted || reason != sample.reason {
                return Err(ContractError::new(format!(
                    "the envelope rules and the kit disagree on {}: got {reason:?}, the manifest says {:?}",
                    sample.file, sample.reason
                )));
            }
        }
        Ok(())
    }
}

/// The value after `key:` on its line in `text` (the compose file), without quotes.
pub(crate) fn compose_value(text: &str, key: &str) -> Option<String> {
    text.lines().find_map(|line| {
        line.trim()
            .strip_prefix(key)
            .and_then(|rest| rest.strip_prefix(':'))
            .map(|value| value.trim().trim_matches(['"', '\'']).to_owned())
    })
}

/// Fails when `EVENT_TYPES` or `HISTORY_EVENT_TYPES` of the compose file differs from what the registry tool prints.
pub(crate) fn check_compose(
    compose: &str,
    event_types: &str,
    history_types: &str,
) -> Result<(), ContractError> {
    for (key, expected) in [
        ("EVENT_TYPES", event_types.trim()),
        ("HISTORY_EVENT_TYPES", history_types.trim()),
    ] {
        let found = compose_value(compose, key)
            .ok_or_else(|| ContractError::new(format!("compose.service.yml sets no {key}")))?;
        if found != expected {
            return Err(ContractError::new(format!(
                "{key} of compose.service.yml differs from the registry: has {found}, the registry gives {expected}"
            )));
        }
    }
    Ok(())
}

/// The output of `event-types <command>` of the registry tool, run with `cargo` in `root`.
pub(crate) async fn tool_output(
    cargo: &Path,
    root: &Path,
    command: &str,
) -> Result<String, ContractError> {
    tool_output_within(cargo, root, command, TOOL_LIMIT).await
}

/// How long the registry tool may run: a cold compile of `xtask` is the slow case.
pub(crate) const TOOL_LIMIT: Duration = Duration::from_secs(300);

/// [`tool_output`] with a limit; the child is killed when the limit ends the wait.
pub(crate) async fn tool_output_within(
    cargo: &Path,
    root: &Path,
    command: &str,
    limit: Duration,
) -> Result<String, ContractError> {
    let run = Command::new(cargo)
        .kill_on_drop(true)
        .current_dir(root)
        .args([
            "run",
            "--locked",
            "--quiet",
            "-p",
            "xtask",
            "--bin",
            "event-types",
            "--",
            command,
        ])
        .output();
    let output = tokio::time::timeout(limit, run)
        .await
        .map_err(|_elapsed| {
            ContractError::new(format!(
                "event-types {command} did not finish within {} s",
                limit.as_secs_f32()
            ))
        })?
        .map_err(|error| {
            ContractError::new(format!("event-types {command} did not start: {error}"))
        })?;
    if !output.status.success() {
        return Err(ContractError::new(format!(
            "event-types {command} failed with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    String::from_utf8(output.stdout)
        .map_err(|_error| ContractError::new(format!("event-types {command} printed no text")))
}

/// What the preflight read: the registry and the kit.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Contract {
    /// The registry.
    pub(crate) registry: Registry,
    /// The kit, whose samples agree with the envelope rules.
    pub(crate) kit: Kit,
}

/// The preflight (FR-17): the suite's types are registered with their scope, the kit agrees with the envelope rules and
/// the compose values equal the output of the registry tool. Every failure is returned, not only the first.
pub(crate) async fn preflight(root: &Path, cargo: &Path) -> Result<Contract, Vec<ContractError>> {
    let mut errors = Vec::new();
    let registry = Registry::read(root)
        .and_then(|registry| registry.check_suite_types().map(|()| registry))
        .map_err(|error| errors.push(error))
        .ok();
    let kit = Kit::read(&root.join("producer-kit"))
        .and_then(|kit| kit.verify().map(|()| kit))
        .map_err(|error| errors.push(error))
        .ok();
    match compose_check(root, cargo).await {
        Ok(()) => {}
        Err(error) => errors.push(error),
    }
    match (registry, kit) {
        (Some(registry), Some(kit)) if errors.is_empty() => Ok(Contract { registry, kit }),
        _ => Err(errors),
    }
}

fn compose_path(root: &Path) -> PathBuf {
    root.join("tests/e2e/org/compose/compose.service.yml")
}

async fn compose_check(root: &Path, cargo: &Path) -> Result<(), ContractError> {
    let path = compose_path(root);
    let compose = std::fs::read_to_string(&path).map_err(|error| {
        ContractError::new(format!("{} cannot be read: {error}", path.display()))
    })?;
    let event_types = tool_output(cargo, root, "value").await?;
    let history = tool_output(cargo, root, "history-value").await?;
    check_compose(&compose, &event_types, &history)
}
