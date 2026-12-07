//! Domain errors of the event stream.

/// A value that breaks an invariant of an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidEvent {
    /// The event type has fewer than 1 or more than 128 characters.
    #[error("An event type must contain between 1 and 128 characters.")]
    TypeLength,
    /// The event type does not match the grammar of event type names.
    #[error("An event type must match ^[a-z][a-z0-9]*([._-][a-z0-9]+)*$.")]
    TypePattern,
    /// The sequence is 0; the wire ids of events start at 1.
    #[error("A sequence must be 1 or greater.")]
    SequenceZero,
    /// A user id or a project id has fewer than 1 or more than 128 characters.
    #[error("A user id or a project id must contain between 1 and 128 characters.")]
    ScopeLength,
    /// A user id or a project id has a character outside `A-Z a-z 0-9 . _ : -`.
    #[error("A user id or a project id must match ^[A-Za-z0-9._:-]+$.")]
    ScopePattern,
}

impl InvalidEvent {
    /// The machine-readable violation code: `length`, `pattern` or `range`.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::TypeLength | Self::ScopeLength => "length",
            Self::TypePattern | Self::ScopePattern => "pattern",
            Self::SequenceZero => "range",
        }
    }
}

/// A text that is not a decimal unsigned 64-bit integer, read as a cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("A cursor must be a decimal unsigned 64-bit integer.")]
pub struct InvalidCursor;

/// A text that is no catch-up cursor: not `0` and not `n1.<16 lower-case hex digits>.<1 to 16
/// digits below 2^53>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "A notification cursor must be 0 or n1.<16 hexadecimal digits>.<key>, the key at most 9007199254740991."
)]
pub struct InvalidCatchUpCursor;

/// A principal text (a subject or a session id) that is not 1 to 255 visible ASCII characters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("A principal text must contain between 1 and 255 visible ASCII characters.")]
pub struct InvalidPrincipalText;

/// A text that is not a decimal integer from 0 to 9223372036854775807, read as a policy version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("A policy version must be a decimal integer from 0 to 9223372036854775807.")]
pub struct InvalidPolicyVersion;

#[cfg(test)]
mod tests;
