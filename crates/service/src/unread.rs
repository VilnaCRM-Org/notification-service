//! The tail of the unread counts of a node (ADR 0035): its adapters and its supervised background
//! work.
//!
//! With `UNREAD_COUNT_TOPIC` the history writes the counts to a topic that this service owns, and
//! every node reads that topic with a second [`TailEvents`] into a window of its own and hands the
//! counts to the hub. The task runs under a supervisor that restarts it, so that its failure never
//! reaches the event topic, readiness or the HTTP server: without it a stream carries no new count.

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use event_stream_application::tail::TailEvents;
use event_stream_application::{
    EventPublisher, Hub, TailPorts, TailSettings, TailState, UnreadCounts, Window,
};
use event_stream_domain::TopicProbe;
use event_stream_infrastructure::{KafkaSettings, KafkaTopic};
use shared_domain::Clock;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::Instrument as _;

use crate::background::{Stop, tail, until_stopped};
use crate::config::{Config, StreamConfig};
use crate::iam::TailSource;

/// The most counts that the window holds, which is also how far below the end of the topic a node
/// starts to read: the owners of these counts get their latest one when a stream resumes.
pub const WINDOW_EVENTS: usize = 10_000;

/// The most bytes that the window holds.
pub const WINDOW_BYTES: usize = 8 * 1_048_576;

/// The driven ports of the tail of the unread counts.
#[derive(Debug, Clone)]
pub struct UnreadAdapters {
    /// The name of the topic, for the log.
    pub topic: Arc<str>,
    /// Reader of the metadata and the watermarks of the topic.
    pub probe: Arc<dyn TopicProbe>,
    /// Starts the readers of the tail of the topic.
    pub tails: Arc<dyn TailSource>,
}

impl UnreadAdapters {
    /// The production adapters on the brokers and with the credentials of the event tail, or
    /// `None` while `UNREAD_COUNT_TOPIC` is unset. Nothing connects until a reader is first called.
    #[must_use]
    pub fn kafka(config: &Config) -> Option<Self> {
        let name = config.unread_count_topic.as_ref()?;
        let topic = KafkaTopic::new(KafkaSettings {
            topic: name.clone(),
            ..config.kafka.clone()
        });
        Some(Self {
            topic: Arc::from(name.as_str()),
            probe: Arc::new(topic.probe()),
            tails: Arc::new(topic),
        })
    }
}

/// Whether the node reads the unread counts now, for the metrics route.
#[derive(Debug, Default)]
pub struct UnreadHealth(Mutex<Option<watch::Receiver<TailState>>>);

impl UnreadHealth {
    /// True while the running task has caught up once and its last read of the broker succeeded.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(|state| {
                let state = state.borrow();
                state.started && state.broker_reachable
            })
    }

    /// Follows the state of the task that starts now, or of none.
    fn follow(&self, state: Option<watch::Receiver<TailState>>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = state;
    }
}

/// What the composition root takes from the tail of the unread counts.
#[derive(Debug)]
pub struct Unread {
    /// The window of the latest counts, for the streams that resume.
    pub window: Arc<Window>,
    /// The gauge of the metrics route.
    pub health: Arc<UnreadHealth>,
    /// The supervised task.
    pub background: UnreadBackground,
}

/// Makes the tail and the receiver of its state each time the task starts.
type MakeTail = Box<dyn Fn() -> (TailEvents, watch::Receiver<TailState>) + Send + Sync>;

/// Wires the tail that feeds `hub`.
#[must_use]
pub fn wire(
    adapters: UnreadAdapters,
    streams: &StreamConfig,
    hub: &Arc<Hub>,
    clock: &Arc<dyn Clock>,
) -> Unread {
    let window = Arc::new(Window::new(WINDOW_EVENTS, WINDOW_BYTES));
    let health = Arc::new(UnreadHealth::default());
    let publisher: Arc<dyn EventPublisher> = Arc::new(UnreadCounts::new(Arc::clone(hub)));
    let settings = TailSettings {
        max_data_bytes: streams.max_data_bytes,
        start_events: u64::try_from(WINDOW_EVENTS).unwrap_or(u64::MAX),
    };
    let topic = Arc::clone(&adapters.topic);
    let make: MakeTail = {
        let (window, clock) = (Arc::clone(&window), Arc::clone(clock));
        Box::new(move || {
            let ports = TailPorts {
                topic: Arc::clone(&adapters.topic),
                probe: Arc::clone(&adapters.probe),
                tail: adapters.tails.new_tail(),
                clock: Arc::clone(&clock),
            };
            TailEvents::new(ports, Arc::clone(&window), Arc::clone(&publisher), settings)
        })
    };
    Unread {
        window,
        health: Arc::clone(&health),
        background: UnreadBackground {
            topic,
            health,
            retry_delay: streams.retry_delay,
            make,
        },
    }
}

/// The supervised task of the tail of the unread counts.
pub struct UnreadBackground {
    topic: Arc<str>,
    health: Arc<UnreadHealth>,
    retry_delay: Duration,
    make: MakeTail,
}

impl fmt::Debug for UnreadBackground {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UnreadBackground")
            .finish_non_exhaustive()
    }
}

impl UnreadBackground {
    /// Spawns the supervisor; it ends when `stop` is set.
    #[must_use]
    pub fn spawn(self, stop: &Stop) -> JoinSet<()> {
        let mut tasks = JoinSet::new();
        tasks.spawn(self.supervise(stop.clone()));
        tasks
    }

    /// Runs the tail until `stop` is set; a task that panicked is replaced after the retry delay.
    async fn supervise(self, mut stop: Stop) {
        loop {
            let (events, state) = (self.make)();
            self.health.follow(Some(state));
            let task = tail(events, self.retry_delay, stop.clone()).instrument(self.span());
            if tokio::spawn(task).await.is_ok() {
                return;
            }
            self.health.follow(None);
            log_restarted(&self.topic);
            let pause = tokio::time::sleep(self.retry_delay);
            if until_stopped(&mut stop, pause).await.is_none() {
                return;
            }
        }
    }

    /// The span that names the topic in the log entries of the tail, which are those of the event
    /// tail. Its level keeps it at every `LOG_LEVEL`; its target is none that the trace export takes.
    fn span(&self) -> tracing::Span {
        tracing::error_span!(target: "unread_counts", "unread_counts", topic = %self.topic)
    }
}

fn log_restarted(topic: &str) {
    tracing::error!(topic, "unread count tail failed, restarting");
}

#[cfg(test)]
mod tests;
