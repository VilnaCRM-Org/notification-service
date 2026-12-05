//! The supervised loops of the history: the consumer and the probe of the store.
//!
//! The loop runs in a task of its own, under a supervisor that restarts it, so that a failure of
//! the history never reaches the tail or stops the node. A loop that fails a round (Valkey or
//! the broker is down) is logged, counted and retried after `KAFKA_RETRY_DELAY`; a loop that
//! panics is logged, counted and started again after the same pause. Every wait and every round
//! ends at once when the stop flag of the node is set.

use std::sync::Arc;
use std::time::Duration;

use history_application::{ConsumeHistory, StoreNotifications};
use history_domain::{HistoryProgress, WarningBound as _};
use history_infrastructure::ValkeyNotificationRepository;
use history_infrastructure::warning::Bound;
use tokio::task::{JoinHandle, JoinSet};

use super::{HistoryHealth, SourceFactory};
use crate::background::{Stop, until_stopped};

/// The name of the consumer task in the log.
const CONSUMER: &str = "history-consumer";

/// How often the probe sends a `PING` to the cluster.
pub const PROBE_INTERVAL: Duration = Duration::from_secs(5);

/// What the history runs besides the owner operations: the consumer and the probe.
#[derive(Debug)]
pub struct HistoryBackground {
    /// Starts the readers of the consumer group.
    pub source: SourceFactory,
    /// Stores the records of a batch.
    pub store: StoreNotifications,
    /// The most records one round reads (`HISTORY_BATCH_MAX_RECORDS`).
    pub batch_max: usize,
    /// The progress mark the consumer publishes its position to after every round.
    pub progress: Arc<dyn HistoryProgress>,
    /// How often an unchanged position is rewritten (`HISTORY_PROGRESS_REFRESH`).
    pub progress_refresh: Duration,
    /// The pause after a failed round or a dead loop (`KAFKA_RETRY_DELAY`).
    pub retry_delay: Duration,
    /// The readiness the status route reports.
    pub health: Arc<HistoryHealth>,
    /// The store that is pinged every [`PROBE_INTERVAL`], so that the readiness follows the
    /// cluster while no batch arrives; `None` runs no probe.
    pub probe: Option<Arc<ValkeyNotificationRepository>>,
}

/// How a supervisor restarts its loop.
#[derive(Debug, Clone)]
struct Restart {
    health: Arc<HistoryHealth>,
    retry_delay: Duration,
    /// The rate bound of the warning of a failed round, kept across the restarts of the loop.
    warnings: Arc<Bound>,
}

impl HistoryBackground {
    /// Spawns the supervisor of the consumer; it ends when `stop` is set.
    #[must_use]
    pub fn spawn(self, stop: &Stop) -> JoinSet<()> {
        let restart = Restart {
            health: Arc::clone(&self.health),
            retry_delay: self.retry_delay,
            warnings: Arc::new(Bound::default()),
        };
        let mut tasks = JoinSet::new();
        if let Some(store) = self.probe {
            tasks.spawn(probe(store, stop.clone()));
        }
        let consumer = Arc::new(ConsumerParts {
            source: self.source,
            store: self.store,
            batch_max: self.batch_max,
            progress: self.progress,
            progress_refresh: self.progress_refresh,
            restart: restart.clone(),
        });
        tasks.spawn(supervise(CONSUMER, restart, stop.clone(), {
            let stop = stop.clone();
            move || tokio::spawn(consume(Arc::clone(&consumer), stop.clone()))
        }));
        tasks
    }
}

/// The probe: a `PING` now and then every [`PROBE_INTERVAL`] until stopped. The store records
/// each outcome in the gauge and so in the readiness; the answer itself is of no use here.
async fn probe(store: Arc<ValkeyNotificationRepository>, mut stop: Stop) {
    let cycle = async {
        loop {
            let _answer = store.probe().await;
            tokio::time::sleep(PROBE_INTERVAL).await;
        }
    };
    until_stopped(&mut stop, cycle).await;
}

/// What a start of the consumer needs.
#[derive(Debug)]
struct ConsumerParts {
    source: SourceFactory,
    store: StoreNotifications,
    batch_max: usize,
    progress: Arc<dyn HistoryProgress>,
    progress_refresh: Duration,
    restart: Restart,
}

/// Runs the loop that `start` spawns until it ends in peace (the stop flag was set); a loop that
/// ended in a panic is logged, counted and started again after the retry delay.
async fn supervise<S>(task: &'static str, restart: Restart, mut stop: Stop, start: S)
where
    S: Fn() -> JoinHandle<()> + Send,
{
    loop {
        if start().await.is_ok() {
            return;
        }
        log_died(task);
        restart.health.restarted();
        restart.health.consumer_running(false);
        if until_stopped(&mut stop, tokio::time::sleep(restart.retry_delay))
            .await
            .is_none()
        {
            return;
        }
    }
}

/// The consumer: a round, then the pause a failed one calls for, until stopped. The source is made
/// here, inside the task, and dropped here, inside the runtime, so that its group is left cleanly.
async fn consume(parts: Arc<ConsumerParts>, mut stop: Stop) {
    let health = &parts.restart.health;
    let mut consumer =
        ConsumeHistory::new(parts.source.make(), parts.store.clone(), parts.batch_max)
            .with_progress(
                Arc::clone(&parts.progress),
                parts.progress_refresh,
                Arc::<Bound>::clone(&parts.restart.warnings),
            );
    // Not running until a round has succeeded: a consumer that fails every round (or dies at every
    // start) must hold the gauge at 0, or the alert on it would never get past its `for` window.
    loop {
        let Some(outcome) = until_stopped(&mut stop, consumer.round()).await else {
            break;
        };
        if outcome.is_ok() {
            health.consumer_running(true);
            continue;
        }
        health.consumer_running(false);
        health.restarted();
        log_round_failed(&parts.restart.warnings, CONSUMER);
        if until_stopped(&mut stop, tokio::time::sleep(parts.restart.retry_delay))
            .await
            .is_none()
        {
            break;
        }
    }
    health.consumer_running(false);
    drop(consumer);
}

fn log_died(task: &str) {
    tracing::error!(task, "history task died, restarting");
}

/// Logs a failed round of `task`: the first line at once, then at most one per
/// [`INTERVAL`](history_infrastructure::warning::INTERVAL) with the number of the rounds left out,
/// because a broker that is down fails a round every retry delay.
fn log_round_failed(warnings: &Bound, task: &'static str) {
    if let Some(suppressed) = warnings.admit(task, "round") {
        warn_round_failed(task, suppressed);
    }
}

fn warn_round_failed(task: &str, suppressed: u64) {
    tracing::warn!(task, suppressed, "history round failed, retrying");
}

#[cfg(test)]
mod tests;
