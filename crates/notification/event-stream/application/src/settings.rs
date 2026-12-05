//! The settings of the stream catch-up and their bounds.

use std::time::Duration;

/// A setting outside its bounds. It names the variable and never holds a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{variable} is outside its bounds")]
pub struct InvalidSetting {
    /// The name of the environment variable.
    pub variable: &'static str,
}

/// `CATCH_UP_STORE_WAIT`: how long a catch-up stream waits for the notification store to reach the
/// hub position before it replays, 100 ms to 30 s, 3 s by default (decisions D8 and D13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreWait(Duration);

impl StoreWait {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "CATCH_UP_STORE_WAIT";
    /// The shortest wait.
    pub const MIN: Duration = Duration::from_millis(100);
    /// The longest wait.
    pub const MAX: Duration = Duration::from_secs(30);
    /// The default wait.
    pub const DEFAULT: Self = Self(Duration::from_secs(3));

    /// Validates the wait.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] outside 100 ms to 30 s.
    pub fn new(wait: Duration) -> Result<Self, InvalidSetting> {
        if !(Self::MIN..=Self::MAX).contains(&wait) {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(wait))
    }

    /// The wait.
    #[must_use]
    pub const fn get(self) -> Duration {
        self.0
    }
}

impl Default for StoreWait {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests;
