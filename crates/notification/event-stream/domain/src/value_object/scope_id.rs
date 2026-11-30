//! A user id or a project id of a scope.

use std::fmt;

use crate::error::InvalidEvent;

/// 1 to 128 characters matching `^[A-Za-z0-9._:-]+$`: an opaque id the producer and the gateway
/// agree on (checked by hand, no regex crate). Ids are compared by their bytes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScopeId(String);

impl ScopeId {
    /// The largest number of characters.
    pub const MAX_CHARS: usize = 128;

    /// Validates the id; the length is counted with `chars().count()` and checked first.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidEvent::ScopeLength`] when the value is empty or longer than
    /// [`Self::MAX_CHARS`], and [`InvalidEvent::ScopePattern`] when a character is outside the
    /// grammar.
    pub fn new(value: String) -> Result<Self, InvalidEvent> {
        if !(1..=Self::MAX_CHARS).contains(&value.chars().count()) {
            return Err(InvalidEvent::ScopeLength);
        }
        if !value.bytes().all(is_allowed) {
            return Err(InvalidEvent::ScopePattern);
        }
        Ok(Self(value))
    }

    /// The id as given.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ScopeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

const fn is_allowed(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-')
}

#[cfg(test)]
mod tests;
