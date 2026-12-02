//! The body of a notification as the hash `nh:{<owner>}:b` stores it (decision D19).
//!
//! A versioned, length-prefixed text record. Every field is `<byte length>:<bytes>`: the version
//! `1`, the time of the event in Unix milliseconds, the type code, the number of parameters, then
//! for each parameter its name, its kind (`s` text, `n` number, `b` boolean, written `1` or `0`) and
//! its value. The id and the owner are the member and the key, and the read flag is the unread
//! set, so the body holds neither. The empty string is the tombstone and never a valid body.
//!
//! A body is read back only through the domain constructors, so a body that the domain refuses is
//! a [`CodecError`] and never a notification.

use std::collections::BTreeMap;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{
    Notification, OccurredAt, ParameterKind, ParameterValue, Parameters, TypeCode,
};

/// The version this adapter writes and reads.
const VERSION: &str = "1";

/// The most digits of a length prefix: a body is far smaller than 10^8 bytes.
const MAX_LENGTH_DIGITS: usize = 8;

/// A body that does not read back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CodecError {
    /// The body ends before a field does, or has bytes left after the last one.
    #[error("the body is truncated or has trailing bytes")]
    Shape,
    /// The version is not the one this adapter reads.
    #[error("the body has an unknown version")]
    Version,
    /// A field holds a value that the domain refuses.
    #[error("the body holds an invalid value")]
    Value,
}

/// What a body holds: the notification without its id, owner and read flag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Body {
    /// When the event occurred, to the millisecond.
    pub occurred_at: OccurredAt,
    /// The type of the event.
    pub type_code: TypeCode,
    /// The allow-listed scalars of the event.
    pub parameters: Parameters,
}

fn push_field(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(bytes.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(bytes);
}

fn push_parameter(out: &mut Vec<u8>, name: &str, value: &ParameterValue) {
    push_field(out, name.as_bytes());
    match value.kind() {
        ParameterKind::Text(text) => {
            push_field(out, b"s");
            push_field(out, text.as_bytes());
        }
        ParameterKind::Number(text) => {
            push_field(out, b"n");
            push_field(out, text.as_bytes());
        }
        ParameterKind::Flag(flag) => {
            push_field(out, b"b");
            push_field(out, if flag { b"1" } else { b"0" });
        }
    }
}

/// The body of `notification`.
#[must_use]
pub fn encode(notification: &Notification) -> Vec<u8> {
    let mut out = Vec::new();
    push_field(&mut out, VERSION.as_bytes());
    let millis = notification.occurred_at.unix_millis();
    push_field(&mut out, millis.to_string().as_bytes());
    push_field(&mut out, notification.type_code.as_str().as_bytes());
    push_field(
        &mut out,
        notification.parameters.len().to_string().as_bytes(),
    );
    for (name, value) in notification.parameters.members() {
        push_parameter(&mut out, name, value);
    }
    out
}

/// A cursor over the fields of a body.
struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    /// The next field.
    fn field(&mut self) -> Result<&'a str, CodecError> {
        let colon = self
            .rest
            .iter()
            .take(MAX_LENGTH_DIGITS.saturating_add(1))
            .position(|byte| *byte == b':')
            .ok_or(CodecError::Shape)?;
        let (digits, tail) = self.rest.split_at_checked(colon).ok_or(CodecError::Shape)?;
        let digits = std::str::from_utf8(digits).map_err(|_utf8| CodecError::Shape)?;
        if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(CodecError::Shape);
        }
        let length: usize = digits.parse().map_err(|_overflow| CodecError::Shape)?;
        let tail = tail.get(1..).ok_or(CodecError::Shape)?;
        let (bytes, rest) = tail.split_at_checked(length).ok_or(CodecError::Shape)?;
        self.rest = rest;
        std::str::from_utf8(bytes).map_err(|_utf8| CodecError::Value)
    }

    /// The next field as a number.
    fn number(&mut self) -> Result<u64, CodecError> {
        self.field()?.parse().map_err(|_text| CodecError::Value)
    }

    fn parameter(&mut self) -> Result<(String, ParameterValue), CodecError> {
        let name = self.field()?.to_owned();
        let kind = self.field()?;
        let value = self.field()?.to_owned();
        let value = match kind {
            "s" => ParameterValue::text(value),
            "n" => ParameterValue::number(value),
            "b" => match value.as_str() {
                "1" => Ok(ParameterValue::flag(true)),
                "0" => Ok(ParameterValue::flag(false)),
                _ => return Err(CodecError::Value),
            },
            _ => return Err(CodecError::Value),
        };
        Ok((name, value.map_err(|_invalid| CodecError::Value)?))
    }
}

/// Reads a body.
///
/// # Errors
///
/// Returns [`CodecError`] for a body that is empty, truncated, longer than its fields, of another
/// version, or that holds a value the domain refuses.
pub fn decode(bytes: &[u8]) -> Result<Body, CodecError> {
    let mut reader = Reader { rest: bytes };
    if reader.field()? != VERSION {
        return Err(CodecError::Version);
    }
    let millis = reader.number()?;
    let type_code =
        TypeCode::new(reader.field()?.to_owned()).map_err(|_invalid| CodecError::Value)?;
    let count = reader.number()?;
    let mut members = BTreeMap::new();
    for _ in 0..count {
        let (name, value) = reader.parameter()?;
        members.insert(name, value);
    }
    if !reader.rest.is_empty() {
        return Err(CodecError::Shape);
    }
    let parameters = Parameters::new(members).map_err(|_invalid| CodecError::Value)?;
    let instant = UNIX_EPOCH
        .checked_add(Duration::from_millis(millis))
        .unwrap_or(UNIX_EPOCH);
    Ok(Body {
        occurred_at: OccurredAt::from_instant(instant),
        type_code,
        parameters,
    })
}

#[cfg(test)]
mod tests;
