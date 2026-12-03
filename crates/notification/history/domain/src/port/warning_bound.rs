//! The port that bounds how often a failure is logged.
//!
//! While a store or a broker is down every call fails, hundreds at a time. A caller asks the bound
//! before it writes a warning: the first failure of an operation and reason is logged at once, the
//! next ones are only counted, and a later one is logged with the number that were left out. The
//! trait is dyn-compatible and used as `Arc<dyn WarningBound>`.

use std::fmt::Debug;

/// The bound of the warnings of failed calls, by operation and reason.
pub trait WarningBound: Debug + Send + Sync {
    /// Whether this failure of `operation` for `reason` is to be logged: `Some(n)` with the `n`
    /// failures that were left out since the last line, or `None` when it is left out and counted.
    fn admit(&self, operation: &'static str, reason: &'static str) -> Option<u64>;
}

#[cfg(test)]
mod tests;
