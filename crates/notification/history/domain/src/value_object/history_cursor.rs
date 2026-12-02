//! The position of a page of the history.

use std::fmt;

use crate::error::InvalidValue;

/// The position a page of the history ends at.
///
/// The score of a notification in the history of its owner (decision D9): the time of the event in
/// Unix milliseconds times 2048 plus a tie-break of 0 to 2047, so that notifications of the same
/// millisecond keep their arrival order. A page of the history holds the notifications whose score
/// is below the cursor. Written as ASCII digits, below 2^53, so that a score is exact in the double
/// that a sorted set stores (until the year 2109).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HistoryCursor(i64);

/// The number of scores one millisecond holds.
pub const SCORES_PER_MILLISECOND: u64 = 2048;

/// The largest tie-break of one millisecond.
pub const MAX_TIE_BREAK: u16 = 2047;

/// The first number that is no score: 2^53.
const SCORE_LIMIT: i64 = 1 << 53;

impl HistoryCursor {
    /// The cursor `value`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::Cursor`] for a negative number or one from 2^53 on.
    pub const fn new(value: i64) -> Result<Self, InvalidValue> {
        if value < 0 || value >= SCORE_LIMIT {
            return Err(InvalidValue::Cursor);
        }
        Ok(Self(value))
    }

    /// The score of an event at `unix_millis` with `tie_break`: `unix_millis * 2048 + tie_break`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::Cursor`] for a tie-break above 2047 or a score from 2^53 on.
    pub fn from_score(unix_millis: u64, tie_break: u16) -> Result<Self, InvalidValue> {
        if tie_break > MAX_TIE_BREAK {
            return Err(InvalidValue::Cursor);
        }
        unix_millis
            .checked_mul(SCORES_PER_MILLISECOND)
            .and_then(|base| base.checked_add(u64::from(tie_break)))
            .and_then(|score| i64::try_from(score).ok())
            .ok_or(InvalidValue::Cursor)
            .and_then(Self::new)
    }

    /// Reads ASCII digits only (no sign, no blank, not empty) as a number below 2^53.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::Cursor`] when the text holds anything but digits, is empty, or is
    /// 2^53 or more.
    pub fn parse(text: &str) -> Result<Self, InvalidValue> {
        if !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(InvalidValue::Cursor);
        }
        text.parse()
            .map_err(|_overflow| InvalidValue::Cursor)
            .and_then(Self::new)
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
