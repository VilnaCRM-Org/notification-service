//! The settings of the use cases and their bounds.

use std::time::Duration;

/// A setting outside its bounds. It names the variable and never holds a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{variable} is outside its bounds")]
pub struct InvalidSetting {
    /// The name of the environment variable.
    pub variable: &'static str,
}

/// `HISTORY_RETENTION_DAYS`: how long a notification is kept, 1 to 3650 days, 90 by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionDays(u32);

const SECONDS_PER_DAY: u64 = 86_400;

impl RetentionDays {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "HISTORY_RETENTION_DAYS";
    /// The shortest period.
    pub const MIN: u32 = 1;
    /// The longest period.
    pub const MAX: u32 = 3650;
    /// The default period.
    pub const DEFAULT: Self = Self(90);

    /// Validates the number of days.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] outside 1 to 3650.
    pub fn new(days: u32) -> Result<Self, InvalidSetting> {
        if !(Self::MIN..=Self::MAX).contains(&days) {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(days))
    }

    /// The number of days.
    #[must_use]
    pub const fn days(self) -> u32 {
        self.0
    }

    /// The period as a duration.
    #[must_use]
    pub fn period(self) -> Duration {
        Duration::from_secs(u64::from(self.0).saturating_mul(SECONDS_PER_DAY))
    }
}

impl Default for RetentionDays {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests;
