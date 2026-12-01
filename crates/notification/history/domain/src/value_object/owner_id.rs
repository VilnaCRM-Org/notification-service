//! The owner of a notification.

use std::fmt;

use crate::error::InvalidValue;

/// The owner of a notification: 1 to 128 characters matching `^[A-Za-z0-9._:-]+$`.
///
/// The `userId` of the envelope, the same grammar as a scope id of the event stream. The id is never printed by `Debug`, because an owner
/// id must not reach a log line.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OwnerId(String);

impl OwnerId {
    /// The largest number of characters.
    pub const MAX_CHARS: usize = 128;

    /// Validates the id; the length is counted with `chars().count()` and checked first.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::OwnerLength`] when the value is empty or longer than
    /// [`Self::MAX_CHARS`], and [`InvalidValue::OwnerPattern`] when a character is outside the
    /// grammar.
    pub fn new(value: String) -> Result<Self, InvalidValue> {
        if !(1..=Self::MAX_CHARS).contains(&value.chars().count()) {
            return Err(InvalidValue::OwnerLength);
        }
        if !value.bytes().all(is_allowed) {
            return Err(InvalidValue::OwnerPattern);
        }
        Ok(Self(value))
    }

    /// The id as given.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for OwnerId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("OwnerId(..)")
    }
}

const fn is_allowed(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-')
}

#[cfg(test)]
mod tests;
