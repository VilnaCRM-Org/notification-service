//! The IAM tail of a node: its adapters, its supervised background work and its readiness
//! (D1, D2, D9).
//!
//! The IAM tail reads the topic `IAM_EVENTS_TOPIC` of the same cluster with the same credentials
//! as the event tail, through a second [`KafkaTopic`] whose topic is replaced. It runs in a task
//! of its own under a supervisor that restarts it, so that its failure never reaches delivery,
//! the history or the HTTP server (NFR-2).

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use event_stream_application::{
    Hub, IamPorts, IamShared, IamTailState, MakeTail, StreamCloser, TailIamEvents, supervise_iam,
};
use event_stream_domain::{IamMetrics, TopicProbe, TopicTail};
use event_stream_infrastructure::{KafkaSettings, KafkaTopic};
use shared_domain::Clock;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::background::Stop;
use crate::config::{Config, IamEventsConfig};
use crate::iam_events_probe::IamEventsProbe;

/// Makes the reader of the IAM topic each time the IAM task starts, so that a task that died is
/// replaced by one with a reader of its own.
pub trait TailSource: fmt::Debug + Send + Sync {
    /// A new reader of the tail of the IAM topic.
    fn new_tail(&self) -> Box<dyn TopicTail>;
}

impl TailSource for KafkaTopic {
    fn new_tail(&self) -> Box<dyn TopicTail> {
        Box::new(self.tail())
    }
}

/// The driven ports of the IAM tail.
#[derive(Debug, Clone)]
pub struct IamAdapters {
    /// Reader of the metadata and the watermarks of the IAM topic.
    pub probe: Arc<dyn TopicProbe>,
    /// Starts the readers of the tail of the IAM topic.
    pub tails: Arc<dyn TailSource>,
}

impl IamAdapters {
    /// The production adapters: a second [`KafkaTopic`] on the brokers and with the credentials
    /// of the event tail and the topic `IAM_EVENTS_TOPIC`. Nothing connects until a reader is
    /// first called.
    #[must_use]
    pub fn kafka(config: &Config) -> Self {
        let topic = KafkaTopic::new(KafkaSettings {
            topic: config.iam.topic.clone(),
            ..config.kafka.clone()
        });
        Self {
            probe: Arc::new(topic.probe()),
            tails: Arc::new(topic),
        }
    }
}

/// What the wiring of the IAM tail needs from the node.
#[derive(Debug)]
pub struct IamInputs {
    /// The ports of the IAM topic.
    pub adapters: IamAdapters,
    /// The hub, which ends the streams.
    pub hub: Arc<Hub>,
    /// Where the tail records its counts.
    pub metrics: Arc<dyn IamMetrics>,
    /// The clock of the adapters: the boot instant `B` is read from it once.
    pub clock: Arc<dyn Clock>,
    /// `KAFKA_RETRY_DELAY`.
    pub retry_delay: Duration,
    /// `EVENT_TAIL_STALE_AFTER`, the bound of the optional probe.
    pub stale_after: Duration,
}

/// What the composition root takes from the IAM tail: its published state, its background work
/// and its optional probe; all of them are absent while the feature is off.
#[derive(Debug, Default)]
pub struct Iam {
    /// The state the tail publishes, for the status route.
    pub state: Option<watch::Receiver<IamTailState>>,
    /// The supervised task.
    pub background: Option<IamBackground>,
    /// The readiness probe, present with `IAM_EVENTS_REQUIRED=true`.
    pub probe: Option<IamEventsProbe>,
}

/// Wires the IAM tail of a node, or nothing while `IAM_EVENTS_ENABLED` is `false`.
///
/// The boot instant `B` is the time of the clock at this call, taken once: every start of the
/// task, a restart after a panic included, looks up `B - IAM_EVENTS_LOOKBACK`, never a later
/// instant (D6).
#[must_use]
pub fn wire(config: &IamEventsConfig, inputs: IamInputs) -> Iam {
    if !config.enabled {
        return Iam::default();
    }
    let IamInputs {
        adapters,
        hub,
        metrics,
        clock,
        retry_delay,
        stale_after,
    } = inputs;
    let (shared, state) = IamShared::new(clock.now());
    let probe = config
        .required
        .then(|| IamEventsProbe::new(state.clone(), Arc::clone(&clock), stale_after));
    let topic: Arc<str> = Arc::from(config.topic.as_str());
    let closer: Arc<dyn StreamCloser> = hub;
    let settings = config.settings;
    let make: MakeTail = {
        let (shared, metrics) = (Arc::clone(&shared), Arc::clone(&metrics));
        Arc::new(move || {
            let ports = IamPorts {
                topic: Arc::clone(&topic),
                probe: Arc::clone(&adapters.probe),
                tail: adapters.tails.new_tail(),
                clock: Arc::clone(&clock),
                closer: Arc::clone(&closer),
            };
            TailIamEvents::new(ports, Arc::clone(&shared), settings)
                .with_metrics(Arc::clone(&metrics))
        })
    };
    Iam {
        state: Some(state),
        background: Some(IamBackground {
            shared,
            metrics,
            retry_delay,
            make,
        }),
        probe,
    }
}

/// The supervised task of the IAM tail.
pub struct IamBackground {
    shared: Arc<IamShared>,
    metrics: Arc<dyn IamMetrics>,
    retry_delay: Duration,
    make: MakeTail,
}

impl fmt::Debug for IamBackground {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IamBackground")
            .finish_non_exhaustive()
    }
}

impl IamBackground {
    /// Spawns the supervisor of the IAM task; it ends when `stop` is set. A panic of the task is
    /// answered by a new task and never reaches the node.
    #[must_use]
    pub fn spawn(self, stop: &Stop) -> JoinSet<()> {
        let mut tasks = JoinSet::new();
        tasks.spawn(supervise_iam(
            self.shared,
            self.metrics,
            self.retry_delay,
            self.make,
            stop.clone(),
        ));
        tasks
    }
}

#[cfg(test)]
mod tests;
