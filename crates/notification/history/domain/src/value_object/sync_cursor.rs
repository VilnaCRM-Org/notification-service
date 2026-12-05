//! The cursor of a catch-up: a position in the arrival order of one owner's notifications.

use std::fmt;

use crate::error::InvalidValue;
use crate::value_object::catch_up_start::CatchUpStart;
use crate::value_object::epoch::Epoch;

/// The largest arrival key a cursor carries: 2^53 - 1, exact in the double of a sorted set score.
pub const MAX_SYNC_KEY: u64 = (1 << 53) - 1;

/// The version tag of the text.
const PREFIX: &str = "n1.";

/// The digits of the epoch.
const EPOCH_DIGITS: usize = 16;

/// The most digits of a key.
const KEY_DIGITS: usize = 16;

/// A position in the arrival order of one owner: the epoch of the owner's index and the arrival key
/// (the Kafka id, `offset + 1`) of a notification (decisions D2 and D4).
///
/// Written `n1.<epoch as 16 lower-case hexadecimal digits>.<key in decimal>`. A client treats the
/// text as opaque; the store compares the epoch with the one of the owner.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SyncCursor {
    epoch: Epoch,
    key: u64,
}

impl SyncCursor {
    /// The cursor of `key` in the index of `epoch`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::AfterCursor`] for a key of 2^53 or more.
    pub const fn new(epoch: Epoch, key: u64) -> Result<Self, InvalidValue> {
        if key > MAX_SYNC_KEY {
            return Err(InvalidValue::AfterCursor);
        }
        Ok(Self { epoch, key })
    }

    /// Reads the text `n1.<epoch>.<key>` only; [`CatchUpStart::parse`] also reads the origin `0`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::AfterCursor`] for anything but 16 lower-case hexadecimal digits of
    /// epoch and 1 to 16 decimal digits of key below 2^53.
    pub fn parse(text: &str) -> Result<Self, InvalidValue> {
        let rest = text.strip_prefix(PREFIX).ok_or(InvalidValue::AfterCursor)?;
        let (epoch, key) = rest.split_once('.').ok_or(InvalidValue::AfterCursor)?;
        if epoch.len() != EPOCH_DIGITS
            || !epoch
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        {
            return Err(InvalidValue::AfterCursor);
        }
        if key.is_empty()
            || key.len() > KEY_DIGITS
            || !key.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(InvalidValue::AfterCursor);
        }
        let epoch = u64::from_str_radix(epoch, 16).map_err(|_invalid| InvalidValue::AfterCursor)?;
        let key = key.parse().map_err(|_invalid| InvalidValue::AfterCursor)?;
        Self::new(Epoch::new(epoch), key)
    }

    /// The epoch of the owner's index that the cursor belongs to.
    #[must_use]
    pub const fn epoch(self) -> Epoch {
        self.epoch
    }

    /// The arrival key.
    #[must_use]
    pub const fn key(self) -> u64 {
        self.key
    }
}

/// An epoch or a cursor is never printed by `Debug`: it must not reach a log line.
impl fmt::Debug for SyncCursor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SyncCursor(..)")
    }
}

impl fmt::Display for SyncCursor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{PREFIX}{}.{}", self.epoch, self.key)
    }
}

impl From<SyncCursor> for CatchUpStart {
    fn from(cursor: SyncCursor) -> Self {
        Self::After(cursor)
    }
}

#[cfg(test)]
mod tests;
