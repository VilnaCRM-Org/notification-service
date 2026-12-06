//! The settings of the use cases and their bounds.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A setting outside its bounds. It names the variable and never holds a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{variable} is outside its bounds")]
pub struct InvalidSetting {
    /// The name of the environment variable.
    pub variable: &'static str,
}

/// `HISTORY_TTL`: how long a notification lives, 1 minute to 7 days, 24 hours by default. The
/// store never shows a notification whose event is older, and an event that is older is not stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryTtl(Duration);

impl HistoryTtl {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "HISTORY_TTL";
    /// The shortest period.
    pub const MIN: Duration = Duration::from_mins(1);
    /// The longest period.
    pub const MAX: Duration = Duration::from_hours(168);
    /// The default period.
    pub const DEFAULT: Self = Self(Duration::from_hours(24));

    /// Validates the period.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] outside 1 minute to 7 days.
    pub fn new(period: Duration) -> Result<Self, InvalidSetting> {
        if !(Self::MIN..=Self::MAX).contains(&period) {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(period))
    }

    /// The period.
    #[must_use]
    pub const fn get(self) -> Duration {
        self.0
    }

    /// The oldest time that lives at `now`: an event that occurred before it is expired. A `now`
    /// so early that the period reaches back beyond what a time can say gives the epoch.
    #[must_use]
    pub fn cutoff(self, now: SystemTime) -> SystemTime {
        now.checked_sub(self.0).unwrap_or(UNIX_EPOCH)
    }
}

impl Default for HistoryTtl {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// `HISTORY_PROGRESS_REFRESH`: how often the consumer rewrites an unchanged progress mark.
///
/// 100 ms to 10 s, 1 s by default (decisions D9 and D13). The mark expires after three times this
/// period, so a stopped consumer is a missing mark within a few seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProgressRefresh(Duration);

impl ProgressRefresh {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "HISTORY_PROGRESS_REFRESH";
    /// The shortest period.
    pub const MIN: Duration = Duration::from_millis(100);
    /// The longest period.
    pub const MAX: Duration = Duration::from_secs(10);
    /// The default period.
    pub const DEFAULT: Self = Self(Duration::from_secs(1));

    /// Validates the period.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] outside 100 ms to 10 s.
    pub fn new(period: Duration) -> Result<Self, InvalidSetting> {
        if !(Self::MIN..=Self::MAX).contains(&period) {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(period))
    }

    /// The period.
    #[must_use]
    pub const fn get(self) -> Duration {
        self.0
    }
}

impl Default for ProgressRefresh {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// `HISTORY_CAP`: the most notifications an owner keeps, tombstones included, 10 to 100, 100 by
/// default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryCap(u32);

impl HistoryCap {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "HISTORY_CAP";
    /// The smallest cap.
    pub const MIN: u32 = 10;
    /// The largest cap.
    pub const MAX: u32 = 100;
    /// The default cap.
    pub const DEFAULT: Self = Self(100);

    /// Validates the cap.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] outside 10 to 100.
    pub fn new(notifications: u32) -> Result<Self, InvalidSetting> {
        if !(Self::MIN..=Self::MAX).contains(&notifications) {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(notifications))
    }

    /// The number of notifications.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl Default for HistoryCap {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests;
