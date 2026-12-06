//! The envelope of a record value, read for the history (the producer contract).
//!
//! This reader is the history's own: it follows the rules of `docs/producer-contract.md` and does
//! not share code with the reader of the event stream. A parity test in `crates/service` feeds both
//! the same samples.

use std::collections::HashSet;
use std::fmt;

use history_domain::{NotificationId, OccurredAt, OwnerId, SkipReason, TypeCode};
use serde::de::{self, Deserialize, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::Value;

/// A valid envelope of a scoped record. `Debug` shows no member that a producer fills with
/// personal data: not the owner, not the project and not `data`.
#[derive(Clone, PartialEq, Eq)]
pub struct Envelope {
    /// The id the publisher gave the event.
    pub id: NotificationId,
    /// The type of the event.
    pub type_code: TypeCode,
    /// When the event occurred.
    pub occurred_at: OccurredAt,
    /// The user the event is for.
    pub owner: OwnerId,
    /// The project the event is for, when it names one.
    pub project: Option<OwnerId>,
    /// The `data` member.
    pub data: Value,
}

impl fmt::Debug for Envelope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Envelope")
            .field("id", &self.id)
            .field("type_code", &self.type_code)
            .field("occurred_at", &self.occurred_at)
            .finish_non_exhaustive()
    }
}

/// Reads the value of a record.
///
/// The size is checked first; then the value must be UTF-8 and a JSON object that holds each of
/// `id`, `type`, `occurredAt` and `data` once and no member name twice (other members are ignored,
/// except the optional `userId` and `projectId`); then `id` must be a hyphenated UUID, `type` a type
/// code, `occurredAt` a UTC time, and `userId` and `projectId`, when present, ids of 1 to 128
/// characters of `A-Za-z0-9._:-`. A valid envelope without `userId` is for no single owner.
///
/// # Errors
///
/// Returns [`SkipReason::TooLarge`] for a value over `max_bytes`, [`SkipReason::Invalid`] for a
/// missing value or any other rule broken, and [`SkipReason::NotScoped`] for a valid envelope
/// without `userId`.
pub fn read_envelope(value: Option<&[u8]>, max_bytes: usize) -> Result<Envelope, SkipReason> {
    let value = value.ok_or(SkipReason::Invalid)?;
    if value.len() > max_bytes {
        return Err(SkipReason::TooLarge);
    }
    let text = str::from_utf8(value).map_err(|_error| SkipReason::Invalid)?;
    let raw = serde_json::from_str::<Raw>(text).map_err(|_error| SkipReason::Invalid)?;
    raw.into_envelope()
}

/// The members as they were read, before their rules are checked.
struct Raw {
    id: String,
    r#type: String,
    occurred_at: String,
    data: Value,
    user_id: Option<Value>,
    project_id: Option<Value>,
}

impl Raw {
    /// Checks the rules of every member; the scope comes last.
    fn into_envelope(self) -> Result<Envelope, SkipReason> {
        let id = NotificationId::parse(&self.id).map_err(|_error| SkipReason::Invalid)?;
        let type_code = TypeCode::new(self.r#type).map_err(|_error| SkipReason::Invalid)?;
        let occurred_at =
            OccurredAt::parse(self.occurred_at).map_err(|_error| SkipReason::Invalid)?;
        let owner = scope_id(self.user_id)?;
        let project = scope_id(self.project_id)?;
        Ok(Envelope {
            id,
            type_code,
            occurred_at,
            owner: owner.ok_or(SkipReason::NotScoped)?,
            project,
            data: self.data,
        })
    }
}

/// The id of an optional scope member: none when it is absent, else a string that follows the
/// grammar of scope ids. Any other JSON value, `null` included, is invalid.
fn scope_id(member: Option<Value>) -> Result<Option<OwnerId>, SkipReason> {
    match member {
        None => Ok(None),
        Some(Value::String(text)) => OwnerId::new(text)
            .map(Some)
            .map_err(|_error| SkipReason::Invalid),
        Some(_other) => Err(SkipReason::Invalid),
    }
}

impl<'de> Deserialize<'de> for Raw {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(RawVisitor)
    }
}

/// Reads the object member by member, so that a member name that occurs twice is refused whether
/// or not it is one of the six.
struct RawVisitor;

impl<'de> Visitor<'de> for RawVisitor {
    type Value = Raw;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an envelope object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Raw, A::Error> {
        let mut members = Members::default();
        let mut names = HashSet::new();
        while let Some(name) = map.next_key::<String>()? {
            members.read(&name, &mut map)?;
            if !names.insert(name) {
                return Err(de::Error::custom("a member name occurs twice"));
            }
        }
        members.into_raw()
    }
}

/// The members met so far.
#[derive(Default)]
struct Members {
    id: Option<String>,
    r#type: Option<String>,
    occurred_at: Option<String>,
    data: Option<Value>,
    user_id: Option<Value>,
    project_id: Option<Value>,
}

impl Members {
    /// Reads the value of the member `name`; the value of any other member is skipped.
    fn read<'de, A: MapAccess<'de>>(&mut self, name: &str, map: &mut A) -> Result<(), A::Error> {
        match name {
            "id" => self.id = Some(map.next_value()?),
            "type" => self.r#type = Some(map.next_value()?),
            "occurredAt" => self.occurred_at = Some(map.next_value()?),
            "data" => self.data = Some(map.next_value()?),
            "userId" => self.user_id = Some(map.next_value()?),
            "projectId" => self.project_id = Some(map.next_value()?),
            _ => {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(())
    }

    /// The raw envelope, once each of the four members was met.
    fn into_raw<E: de::Error>(self) -> Result<Raw, E> {
        Ok(Raw {
            id: self.id.ok_or_else(|| E::missing_field("id"))?,
            r#type: self.r#type.ok_or_else(|| E::missing_field("type"))?,
            occurred_at: self
                .occurred_at
                .ok_or_else(|| E::missing_field("occurredAt"))?,
            data: self.data.ok_or_else(|| E::missing_field("data"))?,
            user_id: self.user_id,
            project_id: self.project_id,
        })
    }
}

#[cfg(test)]
mod tests;
