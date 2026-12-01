//! Domain errors of the notification history.

/// A failure of an operation of the notification history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HistoryError {
    /// The store cannot be reached or did not answer in time.
    #[error("The notification history is unavailable.")]
    Unavailable,
    /// No notification of this owner has this id: it does not exist, belongs to another owner or was
    /// deleted, and the three cases are not told apart.
    #[error("The notification was not found.")]
    NotFound,
    /// An argument breaks a rule of the history.
    #[error("The notification history input is invalid.")]
    InvalidInput,
}

#[cfg(test)]
mod tests;
