//! The settings of the use cases and their bounds.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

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

    /// The oldest time that is kept at `now`: an event that occurred before it is expired. A `now`
    /// so early that the period reaches back beyond what a time can say gives the epoch.
    #[must_use]
    pub fn cutoff(self, now: SystemTime) -> SystemTime {
        now.checked_sub(self.period()).unwrap_or(UNIX_EPOCH)
    }
}

impl Default for RetentionDays {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// `HISTORY_SWEEP_INTERVAL`: the time between two sweeps, 1 minute to 24 hours, 1 hour by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweepInterval(Duration);

impl SweepInterval {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "HISTORY_SWEEP_INTERVAL";
    /// The shortest interval.
    pub const MIN: Duration = Duration::from_mins(1);
    /// The longest interval.
    pub const MAX: Duration = Duration::from_hours(24);
    /// The default interval.
    pub const DEFAULT: Self = Self(Duration::from_hours(1));

    /// Validates the interval.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] outside 1 minute to 24 hours.
    pub fn new(interval: Duration) -> Result<Self, InvalidSetting> {
        if !(Self::MIN..=Self::MAX).contains(&interval) {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(interval))
    }

    /// The interval.
    #[must_use]
    pub const fn get(self) -> Duration {
        self.0
    }
}

impl Default for SweepInterval {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// `HISTORY_SWEEP_BATCH`: the most rows one delete statement of the sweep removes, 1 to 100000,
/// 1000 by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweepBatch(u32);

impl SweepBatch {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "HISTORY_SWEEP_BATCH";
    /// The smallest batch.
    pub const MIN: u32 = 1;
    /// The largest batch.
    pub const MAX: u32 = 100_000;
    /// The default batch.
    pub const DEFAULT: Self = Self(1000);

    /// Validates the batch size.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] outside 1 to 100000.
    pub fn new(rows: u32) -> Result<Self, InvalidSetting> {
        if !(Self::MIN..=Self::MAX).contains(&rows) {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(rows))
    }

    /// The number of rows.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl Default for SweepBatch {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests;
