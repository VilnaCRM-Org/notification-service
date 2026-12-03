//! Runs a bounded number of jobs at once: the fan-out of the ingests of one batch (decision D12).

use std::future::Future;

use history_domain::HistoryError;
use tokio::task::{JoinError, JoinSet};

use super::link::Failure;

/// A job that panicked or was cancelled is a failed call, like any other.
fn lost(_cause: JoinError) -> HistoryError {
    let reason = Failure::Server.reason();
    tracing::warn!(operation = "store", reason, "history database job was lost");
    HistoryError::Unavailable
}

/// Runs `jobs` as tasks, at most `limit` at a time, and answers their results as they finish.
///
/// The first failure ends the run and cancels the jobs that are still running: nothing that follows
/// may rely on a batch that did not complete.
///
/// # Errors
///
/// Returns the error of the first job that failed, or [`HistoryError::Unavailable`] for a job that
/// panicked.
pub async fn run<T, F>(limit: usize, jobs: Vec<F>) -> Result<Vec<T>, HistoryError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, HistoryError>> + Send + 'static,
{
    let mut waiting = jobs.into_iter();
    let mut running = JoinSet::new();
    let mut done = Vec::new();
    loop {
        while running.len() < limit {
            let Some(job) = waiting.next() else {
                break;
            };
            running.spawn(job);
        }
        let Some(joined) = running.join_next().await else {
            return Ok(done);
        };
        done.push(joined.map_err(lost)??);
    }
}

#[cfg(test)]
mod tests;
