//! The checks of a record of the IAM topic and its mapping to a closure (D3, D4, D5).
//!
//! An IAM record can only end streams: [`parse_iam_record`] returns a [`Closure`], an ignore or a
//! reject reason, and nothing it reads from a record is ever logged or labelled by this module.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use event_stream_domain::{Closure, ClosureTarget, EventType, PolicyVersion, PrincipalText};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::envelope::{RejectReason, check_members, occurred_at_time};

/// The largest record value of the IAM topic, the bound IAM itself enforces
/// (`MAX_ENCODED_BYTES`), independent of `EVENT_MAX_DATA_BYTES`.
pub const MAX_IAM_RECORD_BYTES: usize = 65_536;

/// The prefix of every IAM event type.
const IAM_PREFIX: &str = "iam.";

/// Why a record of the IAM topic is skipped (D3). The text is fixed and never holds a member
/// value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IamRejectReason {
    /// The record has no value.
    #[error("missing value")]
    Missing,
    /// The value is larger than [`MAX_IAM_RECORD_BYTES`].
    #[error("value too large")]
    TooLarge,
    /// The value is not UTF-8, not a JSON object, or lacks one of `id`, `type`, `occurredAt` and
    /// `data`, or one of them has the wrong JSON type or a valid `occurredAt` is not the text.
    #[error("not a JSON object with the envelope members")]
    Shape,
    /// `id` is not a UUID in the 36-character hyphenated form.
    #[error("invalid id")]
    Id,
    /// `type` breaks the rules of event type names.
    #[error("invalid type")]
    Type,
    /// `type` does not start with `iam.`.
    #[error("not an IAM type")]
    NotIam,
    /// `data` is not an object, or a mapped type lacks a field it needs or holds it malformed.
    #[error("invalid data")]
    Data,
}

impl IamRejectReason {
    /// Every reason, in the order of the enum.
    pub const ALL: [Self; 7] = [
        Self::Missing,
        Self::TooLarge,
        Self::Shape,
        Self::Id,
        Self::Type,
        Self::NotIam,
        Self::Data,
    ];
}

/// What a valid record of the IAM topic asks of this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IamRecord {
    /// End the streams of the closure's target. `effective` is the time `E` of FR-4, before the
    /// Kafka timestamp of the record moves it forward. `event_type` is the record's validated
    /// type, which the entry `iam event applied` names (FR-17).
    Close {
        /// What to end.
        closure: Closure,
        /// The type of the record, an `iam.` name.
        event_type: EventType,
    },
    /// The record is valid and closes nothing: a grant, a role-level or configuration event, a
    /// `service` subject or a type this node does not know.
    Ignored,
}

/// The four members of an envelope that the IAM tail reads.
#[derive(Deserialize)]
struct IamEnvelope {
    id: String,
    r#type: String,
    #[serde(rename = "occurredAt")]
    occurred_at: String,
    data: Value,
}

/// Reads the value of a record of the IAM topic.
///
/// The size is checked first; then the value must be a JSON object with `id`, `type`,
/// `occurredAt` and `data`; `id` and `type` and `occurredAt` follow the rules of the event tail,
/// `type` starts with `iam.` and `data` is an object. A mapped type then reads only its own fields
/// (D4).
///
/// # Errors
///
/// Returns the [`IamRejectReason`] of the first rule the record breaks, in the order above.
pub fn parse_iam_record(value: Option<&[u8]>) -> Result<IamRecord, IamRejectReason> {
    let value = value.ok_or(IamRejectReason::Missing)?;
    if value.len() > MAX_IAM_RECORD_BYTES {
        return Err(IamRejectReason::TooLarge);
    }
    let envelope =
        serde_json::from_slice::<IamEnvelope>(value).map_err(|_error| IamRejectReason::Shape)?;
    let (_id, event_type) = check_members(&envelope.id, envelope.r#type, &envelope.occurred_at)
        .map_err(envelope_reason)?;
    if !event_type.as_str().starts_with(IAM_PREFIX) {
        return Err(IamRejectReason::NotIam);
    }
    let Value::Object(data) = envelope.data else {
        return Err(IamRejectReason::Data);
    };
    let occurred_at = occurred_at_time(&envelope.occurred_at).ok_or(IamRejectReason::Shape)?;
    let closure = map_record(event_type.as_str(), &data, occurred_at)?;
    Ok(
        closure.map_or(IamRecord::Ignored, |closure| IamRecord::Close {
            closure,
            event_type,
        }),
    )
}

/// The reason of a broken envelope member; a bad `occurredAt` is a bad envelope, the IAM list of
/// reasons has none of its own.
const fn envelope_reason(reason: RejectReason) -> IamRejectReason {
    match reason {
        RejectReason::Id => IamRejectReason::Id,
        RejectReason::Type => IamRejectReason::Type,
        RejectReason::Missing
        | RejectReason::TooLarge
        | RejectReason::Shape
        | RejectReason::OccurredAt
        | RejectReason::Scope => IamRejectReason::Shape,
    }
}

/// Dispatches on the type to the function of that type; `None` is a record that closes nothing.
fn map_record(
    event_type: &str,
    data: &Map<String, Value>,
    occurred_at: SystemTime,
) -> Result<Option<Closure>, IamRejectReason> {
    match event_type {
        "iam.session.revoked" => session_revoked(data, occurred_at),
        "iam.user_tokens.cut_off" => user_cut_off(data, occurred_at),
        "iam.global_tokens.cut_off" => global_cut_off(data, occurred_at),
        "iam.user_role.revoked" | "iam.user_role.updated" => user_role_changed(data, occurred_at),
        _other => Ok(None),
    }
}

/// `iam.session.revoked`: the streams of `sessionId`, effective at `occurredAt`.
fn session_revoked(
    data: &Map<String, Value>,
    occurred_at: SystemTime,
) -> Result<Option<Closure>, IamRejectReason> {
    let session = principal(data, "sessionId")?;
    close(ClosureTarget::Session(session), occurred_at, data)
}

/// `iam.user_tokens.cut_off`: the streams of `userId`, effective at the later of
/// `tokensValidAfter` and `occurredAt`.
fn user_cut_off(
    data: &Map<String, Value>,
    occurred_at: SystemTime,
) -> Result<Option<Closure>, IamRejectReason> {
    let user = principal(data, "userId")?;
    let effective = cutoff_effective(data, occurred_at)?;
    close(ClosureTarget::User(user), effective, data)
}

/// `iam.global_tokens.cut_off`: every stream, effective at the later of `tokensValidAfter` and
/// `occurredAt`.
fn global_cut_off(
    data: &Map<String, Value>,
    occurred_at: SystemTime,
) -> Result<Option<Closure>, IamRejectReason> {
    let effective = cutoff_effective(data, occurred_at)?;
    close(ClosureTarget::All, effective, data)
}

/// `iam.user_role.revoked` and `iam.user_role.updated`: the streams of `subject.id` when
/// `subject.kind` is `user`, effective at `occurredAt`; a `service` subject closes nothing.
fn user_role_changed(
    data: &Map<String, Value>,
    occurred_at: SystemTime,
) -> Result<Option<Closure>, IamRejectReason> {
    let subject = data
        .get("subject")
        .and_then(Value::as_object)
        .ok_or(IamRejectReason::Data)?;
    match subject.get("kind").and_then(Value::as_str) {
        Some("user") => {
            let user = principal(subject, "id")?;
            close(ClosureTarget::User(user), occurred_at, data)
        }
        Some("service") => Ok(None),
        _other => Err(IamRejectReason::Data),
    }
}

/// The closure of `target` at `effective` with the `policyVersion` of the record.
fn close(
    target: ClosureTarget,
    effective: SystemTime,
    data: &Map<String, Value>,
) -> Result<Option<Closure>, IamRejectReason> {
    let version = policy_version(data)?;
    Ok(Some(Closure::new(target, effective, Some(version))))
}

/// The text member `key`, as a principal.
fn principal(data: &Map<String, Value>, key: &str) -> Result<PrincipalText, IamRejectReason> {
    data.get(key)
        .and_then(Value::as_str)
        .ok_or(IamRejectReason::Data)
        .and_then(|text| {
            PrincipalText::new(text.to_owned()).map_err(|_error| IamRejectReason::Data)
        })
}

/// `policyVersion`: a non-negative integer.
fn policy_version(data: &Map<String, Value>) -> Result<PolicyVersion, IamRejectReason> {
    data.get("policyVersion")
        .and_then(Value::as_i64)
        .ok_or(IamRejectReason::Data)
        .and_then(|number| PolicyVersion::from_i64(number).map_err(|_error| IamRejectReason::Data))
}

/// The effective time of a cutoff: the later of `tokensValidAfter` and `occurredAt` (D5).
/// `tokensValidAfter` is a non-negative integer that fits `i64`, like the gateway's value and
/// like `policyVersion`.
fn cutoff_effective(
    data: &Map<String, Value>,
    occurred_at: SystemTime,
) -> Result<SystemTime, IamRejectReason> {
    let valid_after = data
        .get("tokensValidAfter")
        .and_then(Value::as_i64)
        .and_then(|micros| u64::try_from(micros).ok())
        .and_then(|micros| UNIX_EPOCH.checked_add(Duration::from_micros(micros)))
        .ok_or(IamRejectReason::Data)?;
    Ok(valid_after.max(occurred_at))
}

#[cfg(test)]
mod tests;
