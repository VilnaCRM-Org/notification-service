//! The wire id of an event.

use std::fmt;

use crate::error::InvalidEvent;
use crate::value_object::cursor::Cursor;

/// The wire id of an event, 1 or greater: the Kafka offset of its record plus 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Sequence(u64);

impl Sequence {
    /// The id of a frame that is a signal and no event: 0, below every event id.
    pub const SIGNAL: Self = Self(0);

    /// Accepts any value of 1 or greater.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidEvent::SequenceZero`] when the value is 0.
    pub const fn new(value: u64) -> Result<Self, InvalidEvent> {
        if value == 0 {
            Err(InvalidEvent::SequenceZero)
        } else {
            Ok(Self(value))
        }
    }

    /// The sequence that follows `value`, saturating at `u64::MAX`; never 0.
    pub(crate) const fn following(value: u64) -> Self {
        Self(value.saturating_add(1))
    }

    /// The number.
    #[must_use]
    pub const fn value(self) -> u64 {
        self.0
    }
}

impl From<Cursor> for Sequence {
    /// The wire id of a frame that is no event of the event topic: it repeats the position of the
    /// stream, so that a client that resumes from it misses nothing; 0 at the start of the topic.
    fn from(position: Cursor) -> Self {
        Self(position.value())
    }
}

impl fmt::Display for Sequence {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests;
