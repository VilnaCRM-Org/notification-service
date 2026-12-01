//! The failure of a history operation and its conversion to a problem document.

use axum::http::StatusCode;
use history_domain::{HistoryError, InvalidValue};
use shared_application::http::{Problem, Violation};

/// A [`HistoryError`] on its way to an answer. The type exists because a conversion into the
/// shared [`Problem`] needs a type of this crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(transparent)]
pub struct HistoryFailure(pub HistoryError);

impl From<HistoryError> for HistoryFailure {
    fn from(error: HistoryError) -> Self {
        Self(error)
    }
}

impl From<InvalidValue> for HistoryFailure {
    fn from(invalid: InvalidValue) -> Self {
        Self(HistoryError::InvalidInput(invalid))
    }
}

impl From<HistoryFailure> for Problem {
    /// `NotFound` is the 404 problem, `Unavailable` the 503 problem and an invalid input the 422
    /// problem with one violation on `userId`, `cursor`, `limit` or `id`. The details are fixed
    /// texts: no value of the request, no owner id and no parameter is in a problem.
    fn from(failure: HistoryFailure) -> Self {
        match failure.0 {
            HistoryError::NotFound => {
                Self::new(StatusCode::NOT_FOUND).with_detail(HistoryError::NotFound.to_string())
            }
            HistoryError::Unavailable => Self::new(StatusCode::SERVICE_UNAVAILABLE)
                .with_detail(HistoryError::Unavailable.to_string()),
            HistoryError::InvalidInput(invalid) => Self::validation_failed(vec![Violation {
                property_path: invalid.field().to_owned(),
                message: invalid.to_string(),
                code: invalid.code().to_owned(),
            }]),
        }
    }
}

#[cfg(test)]
mod tests;
