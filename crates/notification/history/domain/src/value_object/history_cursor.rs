//! The position of a page of the history.

use std::fmt;

use crate::error::InvalidValue;

/// The position a page of the history ends at.
///
/// The insertion sequence of a notification: a page of the history holds the notifications whose sequence is below the cursor. Written as ASCII digits, in the
/// range of a PostgreSQL `BIGINT` that the sequence is stored in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HistoryCursor(i64);

impl HistoryCursor {
    /// The cursor `value`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::Cursor`] for a negative number.
    pub const fn new(value: i64) -> Result<Self, InvalidValue> {
        if value < 0 {
            return Err(InvalidValue::Cursor);
        }
        Ok(Self(value))
    }

    /// Reads ASCII digits only (no sign, no blank, not empty) as a number up to `i64::MAX`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::Cursor`] when the text holds anything but digits, is empty, or is
    /// above `i64::MAX`.
    pub fn parse(text: &str) -> Result<Self, InvalidValue> {
        if !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(InvalidValue::Cursor);
        }
        text.parse().ok().map(Self).ok_or(InvalidValue::Cursor)
    }

    /// The number.
    #[must_use]
    pub const fn value(self) -> i64 {
        self.0
    }
}

impl fmt::Display for HistoryCursor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests;
