//! The W3C trace context of a record: its `traceparent` header.

use std::fmt;

/// The length of a `traceparent` of version `00`: `00-<32 hex>-<16 hex>-<2 hex>`.
const LENGTH: usize = 55;

/// A valid `traceparent` of version `00` (W3C Trace Context, section 3.2).
///
/// Lower-case hex digits only, a trace id and a parent id that are not all zeros. Anything else is
/// not carried, so a producer cannot put free text into a span.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TraceParent(String);

impl TraceParent {
    /// The header value as a `traceparent`, or `None` when it is not one of version `00`.
    #[must_use]
    pub fn parse(value: &[u8]) -> Option<Self> {
        let text = str::from_utf8(value).ok()?;
        valid(text).then(|| Self(text.to_owned()))
    }

    /// The header value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TraceParent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

fn valid(text: &str) -> bool {
    let mut parts = text.split('-');
    let (Some(version), Some(trace), Some(parent), Some(flags), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return false;
    };
    text.len() == LENGTH
        && version == "00"
        && hex(trace, 32)
        && hex(parent, 16)
        && hex(flags, 2)
        && !all_zero(trace)
        && !all_zero(parent)
}

/// `text` is `length` lower-case hex digits.
fn hex(text: &str, length: usize) -> bool {
    text.len() == length
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn all_zero(text: &str) -> bool {
    text.bytes().all(|byte| byte == b'0')
}

#[cfg(test)]
mod tests;
