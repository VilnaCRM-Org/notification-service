//! The policy version of IAM that a stream was decided on or an event recorded.

use crate::error::InvalidPolicyVersion;

/// A decimal integer from 0 to `i64::MAX`, the gateway's policy version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PolicyVersion(i64);

impl PolicyVersion {
    /// Reads a decimal text: digits only, no sign, no space.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidPolicyVersion`] for an empty text, a character that is not a decimal
    /// digit (a sign included) and a value above `i64::MAX`.
    pub fn new(text: &str) -> Result<Self, InvalidPolicyVersion> {
        if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(InvalidPolicyVersion);
        }
        text.parse::<i64>()
            .map(Self)
            .map_err(|_overflow| InvalidPolicyVersion)
    }

    /// The version `value`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidPolicyVersion`] for a negative value.
    pub const fn from_i64(value: i64) -> Result<Self, InvalidPolicyVersion> {
        if value < 0 {
            return Err(InvalidPolicyVersion);
        }
        Ok(Self(value))
    }

    /// The number.
    #[must_use]
    pub const fn value(self) -> i64 {
        self.0
    }
}

#[cfg(test)]
mod tests;
