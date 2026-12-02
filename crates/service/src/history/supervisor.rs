//! The supervised loops of the history: the consumer and the sweep.
//!
//! Each loop runs in a task of its own, under a supervisor that restarts it, so that a failure of
//! the history never reaches the tail or stops the node. A loop that fails a round (the database or
//! the broker is down) is logged, counted and retried after `KAFKA_RETRY_DELAY`; a loop that
//! panics is logged, counted and started again after the same pause. Every wait and every round
//! ends at once when the stop flag of the node is set.

use std::sync::Arc;
use std::time::Duration;

use history_application::{ConsumeHistory, StoreNotifications, SweepExpired};
use tokio::task::{JoinHandle, JoinSet};

use super::{HistoryHealth, SourceFactory};
use crate::background::{Stop, until_stopped};

/// The name of the consumer task in the log.
const CONSUMER: &str = "history-consumer";

/// The name of the sweep task in the log.
const SWEEP: &str = "history-sweep";

/// What the history runs besides the owner operations: the consumer and the sweep.
#[derive(Debug)]
pub struct HistoryBackground {
    /// Starts the readers of the consumer group.
    pub source: SourceFactory,
    /// Stores the records of a batch.
    pub store: StoreNotifications,
    /// The most records one round reads (`HISTORY_BATCH_MAX_RECORDS`).
    pub batch_max: usize,
    /// Removes the expired notifications.
    pub sweep: SweepExpired,
    /// The time between two sweeps (`HISTORY_SWEEP_INTERVAL`).
    pub sweep_interval: Duration,
    /// The pause after a failed round or a dead loop (`KAFKA_RETRY_DELAY`).
    pub retry_delay: Duration,
    /// The readiness the status route reports.
    pub health: Arc<HistoryHealth>,
}

/// How a supervisor restarts its loop.
#[derive(Debug, Clone)]
struct Restart {
    health: Arc<HistoryHealth>,
    retry_delay: Duration,
}

impl HistoryBackground {
    /// Spawns the supervisors of the consumer and the sweep; both end when `stop` is set.
    #[must_use]
    pub fn spawn(self, stop: &Stop) -> JoinSet<()> {
        let restart = Restart {
            health: Arc::clone(&self.health),
            retry_delay: self.retry_delay,
        };
        let mut tasks = JoinSet::new();
        let consumer = Arc::new(ConsumerParts {
            source: self.source,
            store: self.store,
            batch_max: self.batch_max,
            restart: restart.clone(),
        });
        tasks.spawn(supervise(CONSUMER, restart.clone(), stop.clone(), {
            let stop = stop.clone();
            move || tokio::spawn(consume(Arc::clone(&consumer), stop.clone()))
        }));
        tasks.spawn(supervise(SWEEP, restart.clone(), stop.clone(), {
            let (sweep, interval, stop) = (self.sweep, self.sweep_interval, stop.clone());
            move || {
                tokio::spawn(sweep_loop(
                    sweep.clone(),
                    interval,
                    restart.clone(),
                    stop.clone(),
                ))
            }
        }));
        tasks
    }
}

/// What a start of the consumer needs.
#[derive(Debug)]
struct ConsumerParts {
    source: SourceFactory,
    store: StoreNotifications,
    batch_max: usize,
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
        ConsumeHistory::new(parts.source.make(), parts.store.clone(), parts.batch_max);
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
        log_round_failed(CONSUMER);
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

/// The sweep: a sweep, then the wait of the interval (the retry delay after a failed one), until
/// stopped. A stop cuts a sweep at once, also inside a statement: the statement is dropped, and
/// the database rolls its delete back.
async fn sweep_loop(sweep: SweepExpired, interval: Duration, restart: Restart, mut stop: Stop) {
    let mut sweeping = stop.clone();
    loop {
        let Some(swept) = until_stopped(&mut stop, sweep.run(&mut sweeping)).await else {
            return;
        };
        let wait = match swept {
            Ok(_removed) => interval,
            Err(_unavailable) => {
                restart.health.restarted();
                log_round_failed(SWEEP);
                restart.retry_delay
            }
        };
        if until_stopped(&mut stop, tokio::time::sleep(wait))
            .await
            .is_none()
        {
            return;
        }
    }
}

fn log_died(task: &str) {
    tracing::error!(task, "history task died, restarting");
}

fn log_round_failed(task: &str) {
    tracing::warn!(task, "history round failed, retrying");
}

#[cfg(test)]
mod tests;
