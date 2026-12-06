//! The opaque cursor of a notification catch-up and the epoch it carries.

use std::fmt;

use crate::error::InvalidCatchUpCursor;

/// The largest key a cursor carries: 2^53 - 1.
pub const MAX_CATCH_UP_KEY: u64 = (1 << 53) - 1;

const PREFIX: &str = "n1.";
const EPOCH_DIGITS: usize = 16;
const KEY_DIGITS: usize = 16;

/// The epoch of an owner's notification index: 16 lower-case hexadecimal digits that the store
/// returned. The event stream never interprets it; it only puts it into the cursors it builds.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct CatchUpEpoch(String);

impl CatchUpEpoch {
    /// Validates the 16 lower-case hexadecimal digits.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidCatchUpCursor`] for any other text.
    pub fn new(text: String) -> Result<Self, InvalidCatchUpCursor> {
        if text.len() == EPOCH_DIGITS && text.bytes().all(is_lower_hex) {
            Ok(Self(text))
        } else {
            Err(InvalidCatchUpCursor)
        }
    }

    /// The 16 digits.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// An epoch is never printed by `Debug`: it must not reach a log line.
impl fmt::Debug for CatchUpEpoch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatchUpEpoch(..)")
    }
}

/// A cursor of the notification catch-up as the event stream sees it: opaque text of the grammar
/// `^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$` with a key below 2^53 (decisions D4 and D16).
///
/// The stream has no owner logic: it never compares an epoch, it hands the text to the store and
/// builds the cursor of a live frame from the epoch the store returned and the id of the frame.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct CatchUpCursor(String);

impl CatchUpCursor {
    /// The origin: every notification with a key.
    #[must_use]
    pub fn origin() -> Self {
        Self("0".to_owned())
    }

    /// Reads the grammar.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidCatchUpCursor`] for anything but `0` or `n1.<epoch>.<key>`.
    pub fn parse(text: &str) -> Result<Self, InvalidCatchUpCursor> {
        if text == "0" {
            return Ok(Self::origin());
        }
        let rest = text.strip_prefix(PREFIX).ok_or(InvalidCatchUpCursor)?;
        let (epoch, key) = rest.split_once('.').ok_or(InvalidCatchUpCursor)?;
        if epoch.len() != EPOCH_DIGITS || !epoch.bytes().all(is_lower_hex) {
            return Err(InvalidCatchUpCursor);
        }
        if key.is_empty()
            || key.len() > KEY_DIGITS
            || !key.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(InvalidCatchUpCursor);
        }
        match key.parse::<u64>() {
            Ok(value) if value <= MAX_CATCH_UP_KEY => Ok(Self(text.to_owned())),
            _ => Err(InvalidCatchUpCursor),
        }
    }

    /// The cursor of `key` in the index of `epoch`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidCatchUpCursor`] for a key of 2^53 or more.
    pub fn at(epoch: &CatchUpEpoch, key: u64) -> Result<Self, InvalidCatchUpCursor> {
        if key > MAX_CATCH_UP_KEY {
            return Err(InvalidCatchUpCursor);
        }
        Ok(Self(format!("{PREFIX}{}.{key}", epoch.as_str())))
    }

    /// True for the origin `0`.
    #[must_use]
    pub fn is_origin(&self) -> bool {
        self.0 == "0"
    }

    /// The text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A cursor is never printed by `Debug`: it must not reach a log line.
impl fmt::Debug for CatchUpCursor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatchUpCursor(..)")
    }
}

impl fmt::Display for CatchUpCursor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

const fn is_lower_hex(byte: u8) -> bool {
    byte.is_ascii_digit() || matches!(byte, b'a'..=b'f')
}

#[cfg(test)]
mod tests;
