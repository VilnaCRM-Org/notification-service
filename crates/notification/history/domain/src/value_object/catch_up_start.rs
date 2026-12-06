//! Where a catch-up starts.

use std::fmt;

use crate::error::InvalidValue;
use crate::value_object::sync_cursor::SyncCursor;

/// The start of a catch-up: the origin, or after a cursor (decision D4).
///
/// The text `0` is the origin: every notification with a key that the store keeps, oldest first.
/// The grammar is `^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CatchUpStart {
    /// Every notification with a key, from the oldest.
    Origin,
    /// The notifications with a key above the cursor.
    After(SyncCursor),
}

impl CatchUpStart {
    /// Reads `0` as the origin and `n1.<epoch>.<key>` as a cursor.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::AfterCursor`] for any other text, the empty one included.
    pub fn parse(text: &str) -> Result<Self, InvalidValue> {
        if text == "0" {
            return Ok(Self::Origin);
        }
        SyncCursor::parse(text).map(Self::After)
    }
}

impl fmt::Display for CatchUpStart {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Origin => formatter.write_str("0"),
            Self::After(cursor) => cursor.fmt(formatter),
        }
    }
}

#[cfg(test)]
mod tests;
