//! The size of a page of the history.

use std::fmt;

use crate::error::InvalidValue;

/// 1 to 100 notifications, 30 when the request names none: the bounds of the shared page request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PageSize(u32);

impl PageSize {
    /// The smallest page.
    pub const MIN: u32 = 1;
    /// The largest page.
    pub const MAX: u32 = 100;
    /// The page of a request without `limit`.
    pub const DEFAULT: Self = Self(30);

    /// Validates the size.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::PageSize`] outside 1 to 100.
    pub fn new(value: u32) -> Result<Self, InvalidValue> {
        if !(Self::MIN..=Self::MAX).contains(&value) {
            return Err(InvalidValue::PageSize);
        }
        Ok(Self(value))
    }

    /// The number of notifications.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl Default for PageSize {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl fmt::Display for PageSize {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests;
