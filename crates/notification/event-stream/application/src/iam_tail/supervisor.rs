//! The supervisor of the IAM task (D9): a panic is logged, counted and answered by a new task
//! after the retry delay, from the position the last one reached.

use std::sync::Arc;
use std::time::Duration;

use event_stream_domain::IamMetrics;
use tokio::sync::watch;
use tokio::task::JoinSet;

use super::{IamShared, TailIamEvents, until_stopped};

/// Builds a tail on the ports of a new start: a reader of its own, the shared state of the node.
pub type MakeTail = Arc<dyn Fn() -> TailIamEvents + Send + Sync>;

/// Runs the IAM task until `stop` is set. A task that ends in a panic is counted in `metrics`,
/// shown as `down` with the reason `the IAM tail task died` and started again after `retry_delay`.
///
/// The task is aborted when this future is dropped, and the panic of the IAM task never reaches
/// the node.
pub async fn supervise_iam(
    shared: Arc<IamShared>,
    metrics: Arc<dyn IamMetrics>,
    retry_delay: Duration,
    make: MakeTail,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        let mut task = JoinSet::new();
        let (start, stopping) = (Arc::clone(&make), stop.clone());
        task.spawn(async move { start().run(retry_delay, stopping).await });
        if matches!(task.join_next().await, Some(Ok(()))) {
            return;
        }
        log_died();
        shared.died();
        metrics.iam_restarted();
        metrics.iam_tail_up(false);
        if until_stopped(&mut stop, tokio::time::sleep(retry_delay))
            .await
            .is_none()
        {
            return;
        }
    }
}

fn log_died() {
    tracing::error!("IAM tail task died, restarting");
}

#[cfg(test)]
mod tests;
