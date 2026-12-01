//! The type code of a notification.

use std::fmt;

use crate::error::InvalidValue;

/// 1 to 128 characters matching `^[a-z][a-z0-9]*([._-][a-z0-9]+)*$`: the `type` of the envelope,
/// the stable code that the client turns into a sentence. Checked by hand, no regex crate.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TypeCode(String);

impl TypeCode {
    /// The largest number of characters.
    pub const MAX_CHARS: usize = 128;

    /// Validates the code; the length is counted with `chars().count()` and checked first.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::TypeLength`] when the value is empty or longer than
    /// [`Self::MAX_CHARS`], and [`InvalidValue::TypePattern`] when it does not match the grammar.
    pub fn new(value: String) -> Result<Self, InvalidValue> {
        if !(1..=Self::MAX_CHARS).contains(&value.chars().count()) {
            return Err(InvalidValue::TypeLength);
        }
        if !matches_grammar(&value) {
            return Err(InvalidValue::TypePattern);
        }
        Ok(Self(value))
    }

    /// The code as given.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TypeCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// A lower-case letter first, then runs of lower-case letters and digits joined by single
/// separators `.`, `_` or `-`, never ending with a separator.
fn matches_grammar(value: &str) -> bool {
    let mut bytes = value.bytes();
    if !bytes.next().is_some_and(|first| first.is_ascii_lowercase()) {
        return false;
    }
    let mut after_separator = false;
    for byte in bytes {
        if byte.is_ascii_lowercase() || byte.is_ascii_digit() {
            after_separator = false;
        } else if is_separator(byte) && !after_separator {
            after_separator = true;
        } else {
            return false;
        }
    }
    !after_separator
}

const fn is_separator(byte: u8) -> bool {
    matches!(byte, b'.' | b'_' | b'-')
}

#[cfg(test)]
mod tests;
