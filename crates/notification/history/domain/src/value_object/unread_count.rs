//! The number of unread notifications of an owner.

use std::fmt;

/// A count that is never negative.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnreadCount(u64);

impl UnreadCount {
    /// No unread notification.
    pub const ZERO: Self = Self(0);

    /// The count `value`.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The count of a database answer: a negative number, which a `COUNT` never gives, reads as
    /// zero.
    #[must_use]
    pub fn from_signed(value: i64) -> Self {
        Self(u64::try_from(value).unwrap_or(0))
    }

    /// The number.
    #[must_use]
    pub const fn value(self) -> u64 {
        self.0
    }
}

impl fmt::Display for UnreadCount {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests;
