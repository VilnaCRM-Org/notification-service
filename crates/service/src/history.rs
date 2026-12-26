//! The notification history of a node: its adapters, its readiness and the supervised background
//! work of its consumer (ADR 0030).
//!
//! The history never reaches delivery. With `VALKEY_URLS` unset there are no adapters, no
//! background work and the owner operations answer the 503 problem; with it set, the cluster
//! client connects on first use, so a node starts while Valkey is down, and the loops here are
//! supervised apart from the tail: the death of one is logged and restarted, never a stop of the
//! node.

pub mod health;
pub mod supervisor;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use event_stream_infrastructure::{
    KafkaSecurity as StreamSecurity, KafkaSettings as StreamSettings,
    SaslCredentials as StreamSasl, SaslMechanism as StreamMechanism,
};
use history_application::{
    HistoryApi, HistoryOperations, StoreNotifications, StorePorts, StoreSettings, UnreadNotifier,
};
use history_domain::{
    EventSource, HistoryMetrics, HistoryProgress, HistoryStatusSource as _, NotificationRepository,
    UnreadPublisher,
};
use history_infrastructure::kafka::{KafkaSecurity, KafkaSettings, SaslCredentials, SaslMechanism};
use history_infrastructure::warning::Bound;
use history_infrastructure::{
    GroupSource, PrometheusHistoryMetrics, UnreadProducer, ValkeyLink,
    ValkeyNotificationRepository, ValkeyProgress,
};
use shared_domain::Clock;
use shared_infrastructure::clock::SystemClock;
use shared_infrastructure::id::UuidV7Generator;

use crate::bootstrap::BootstrapError;
use crate::catch_up::{self, CatchUp};
use crate::config::{Config, ValkeySettings};
pub use health::{HistoryHealth, StatusMetrics};
pub use supervisor::HistoryBackground;

/// Makes a source of the consumer group each time the consumer starts, so that a consumer that
/// died is replaced by a fresh one.
#[derive(Clone)]
pub struct SourceFactory(Arc<dyn Fn() -> Box<dyn EventSource> + Send + Sync>);

impl SourceFactory {
    /// A factory that calls `make`.
    pub fn new<F>(make: F) -> Self
    where
        F: Fn() -> Box<dyn EventSource> + Send + Sync + 'static,
    {
        Self(Arc::new(make))
    }

    /// A new source.
    #[must_use]
    pub fn make(&self) -> Box<dyn EventSource> {
        (self.0)()
    }
}

impl fmt::Debug for SourceFactory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SourceFactory")
            .finish_non_exhaustive()
    }
}

/// The driven ports of the history, present while `VALKEY_URLS` is set.
#[derive(Debug, Clone)]
pub struct HistoryAdapters {
    /// The store of the notifications.
    pub repository: Arc<dyn NotificationRepository>,
    /// Writes the unread count to the topic.
    pub publisher: Arc<dyn UnreadPublisher>,
    /// Starts the readers of the consumer group.
    pub source: SourceFactory,
    /// The progress mark of the consumer group, which the consumer writes after every round.
    pub progress: Arc<dyn HistoryProgress>,
    /// The metrics of the history; the adapters report to them, and [`StatusMetrics`] keeps
    /// `health` up to date from them.
    pub metrics: Arc<dyn HistoryMetrics>,
    /// The registry behind `metrics`, rendered by the metrics route.
    pub registry: Arc<PrometheusHistoryMetrics>,
    /// The readiness the status route reports.
    pub health: Arc<HistoryHealth>,
    /// The longest the store step of a batch may take: one command timeout for each owner a
    /// batch can hold.
    pub store_timeout: Duration,
    /// The store that the status probe sends a `PING` through; `None` for an adapter set without
    /// a cluster.
    pub probe: Option<Arc<ValkeyNotificationRepository>>,
}

/// What the composition root takes from the history: the state of its routes and its background
/// work, which is absent while the history is disabled.
#[derive(Debug)]
pub struct History {
    /// The state of the history routes.
    pub api: HistoryApi,
    /// The consumer; `None` while the history is disabled.
    pub background: Option<HistoryBackground>,
    /// What the metrics route renders for the history; `None` while it is disabled, so a
    /// delivery-only node exports no history series and no alert can fire for it.
    pub exposition: Option<Arc<HistoryExposition>>,
    /// What a catch-up stream reads; `None` while the history is disabled, the state in which a
    /// request that names a notification cursor is refused as unavailable.
    pub catch_up: Option<CatchUp>,
}

/// The history series of the metrics route: the registry of the metrics port and the two gauges
/// that only the health knows, whether the consumer runs and how often a loop was restarted.
#[derive(Debug)]
pub struct HistoryExposition {
    registry: Arc<PrometheusHistoryMetrics>,
    health: Arc<HistoryHealth>,
}

impl HistoryExposition {
    /// The exposition of `registry` and `health`.
    #[must_use]
    pub const fn new(registry: Arc<PrometheusHistoryMetrics>, health: Arc<HistoryHealth>) -> Self {
        Self { registry, health }
    }

    /// The text exposition of the history now.
    #[must_use]
    pub fn render(&self) -> String {
        let status = self.health.status();
        let own = format!(
            "# HELP notification_history_consumer_running 1 while the history consumer runs.\n\
             # TYPE notification_history_consumer_running gauge\n\
             notification_history_consumer_running {}\n\
             # HELP notification_history_restarts_total Restarts of the history consumer after a failure.\n\
             # TYPE notification_history_restarts_total counter\n\
             notification_history_restarts_total {}\n",
            u8::from(status.consumer_running),
            self.health.restarts(),
        );
        [self.registry.render(), own].concat()
    }
}

/// The production adapters of the history, on the `KAFKA_*` and `VALKEY_*` settings of the node.
///
/// They are the cluster client behind the store, the producer of the unread count and a factory
/// of consumer-group sources. Nothing here touches the network: the clients connect when first
/// used, so a node starts while Valkey or the broker is down.
///
/// # Errors
///
/// Returns [`BootstrapError::Valkey`] when the seeds cannot be used.
pub fn connect(
    config: &Config,
    valkey: &ValkeySettings,
) -> Result<HistoryAdapters, BootstrapError> {
    let link = link(valkey)?;
    let health = Arc::new(HistoryHealth::enabled());
    let registry = Arc::new(PrometheusHistoryMetrics::new());
    let metrics: Arc<dyn HistoryMetrics> = Arc::new(StatusMetrics::new(
        Arc::clone(&health),
        Arc::<PrometheusHistoryMetrics>::clone(&registry),
    ));
    let kafka = kafka_settings(&config.kafka);
    let publisher = UnreadProducer::new(
        KafkaSettings {
            topic: (config.unread_count_topic.clone()).unwrap_or_else(|| kafka.topic.clone()),
            ..kafka.clone()
        },
        Arc::new(SystemClock),
        Arc::new(UuidV7Generator),
    );
    let (group, batch_max, session_timeout) = (
        config.history.consumer_group.clone(),
        config.history.batch_max,
        config.history.session_timeout,
    );
    let source_metrics = Arc::clone(&metrics);
    let repository = Arc::new(ValkeyNotificationRepository::new(
        link,
        config.history.ttl.get(),
        config.history.cap.get(),
        Arc::new(SystemClock),
        Arc::clone(&metrics),
    ));
    Ok(HistoryAdapters {
        repository: Arc::<ValkeyNotificationRepository>::clone(&repository),
        publisher: Arc::new(publisher),
        progress: progress_mark(config, valkey)?,
        source: SourceFactory::new(move || {
            Box::new(
                GroupSource::new(
                    kafka.clone(),
                    group.clone(),
                    batch_max,
                    Arc::clone(&source_metrics),
                )
                .with_session_timeout(session_timeout),
            )
        }),
        metrics,
        registry,
        health,
        store_timeout: valkey.command_timeout.saturating_mul(batch_max.get()),
        probe: Some(repository),
    })
}

/// A link to the cluster of `valkey`.
fn link(valkey: &ValkeySettings) -> Result<ValkeyLink, BootstrapError> {
    let link = ValkeyLink::new(&valkey.urls, valkey.connect_timeout, valkey.command_timeout)?;
    Ok(match &valkey.tls_ca_file {
        Some(path) => link.with_ca_file(std::path::Path::new(path)),
        None => link,
    })
}

/// The progress mark of the consumer group, over a link of its own so that a slow store call never
/// holds up the mark.
fn progress_mark(
    config: &Config,
    valkey: &ValkeySettings,
) -> Result<Arc<dyn HistoryProgress>, BootstrapError> {
    Ok(Arc::new(ValkeyProgress::new(
        link(valkey)?,
        &config.history.consumer_group,
        config.history.progress_refresh.get(),
        config.kafka.fetch_wait,
    )))
}

/// The `KAFKA_*` settings of the node as the settings of the history adapters, which keep a copy
/// of the type because a context never imports another one.
#[must_use]
pub fn kafka_settings(settings: &StreamSettings) -> KafkaSettings {
    KafkaSettings {
        bootstrap_servers: settings.bootstrap_servers.clone(),
        topic: settings.topic.clone(),
        client_id: settings.client_id.clone(),
        security: security(&settings.security),
        tls_ca_file: settings.tls_ca_file.clone(),
        request_timeout: settings.request_timeout,
        connect_timeout: settings.connect_timeout,
        fetch_wait: settings.fetch_wait,
    }
}

fn security(security: &StreamSecurity) -> KafkaSecurity {
    match security {
        StreamSecurity::Plaintext => KafkaSecurity::Plaintext,
        StreamSecurity::Ssl => KafkaSecurity::Ssl,
        StreamSecurity::SaslPlaintext(credentials) => {
            KafkaSecurity::SaslPlaintext(credentials_of(credentials))
        }
        StreamSecurity::SaslSsl(credentials) => KafkaSecurity::SaslSsl(credentials_of(credentials)),
    }
}

fn credentials_of(credentials: &StreamSasl) -> SaslCredentials {
    SaslCredentials {
        mechanism: match credentials.mechanism {
            StreamMechanism::Plain => SaslMechanism::Plain,
            StreamMechanism::ScramSha256 => SaslMechanism::ScramSha256,
            StreamMechanism::ScramSha512 => SaslMechanism::ScramSha512,
        },
        username: credentials.username.clone(),
        password: credentials.password.clone(),
    }
}

impl History {
    /// The disabled history: the owner operations answer the 503 problem, the status is
    /// `degraded` and nothing runs.
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            api: HistoryApi {
                operations: None,
                status: Arc::new(HistoryHealth::disabled()),
            },
            background: None,
            exposition: None,
            catch_up: None,
        }
    }
}

/// The store use case over the repository, metrics and notifier of `adapters`.
fn store_use_case(
    adapters: &HistoryAdapters,
    config: &Config,
    clock: &Arc<dyn Clock>,
    notifier: UnreadNotifier,
) -> StoreNotifications {
    let settings = &config.history;
    StoreNotifications::new(
        StorePorts {
            repository: Arc::clone(&adapters.repository),
            notifier,
            metrics: Arc::clone(&adapters.metrics),
            clock: Arc::clone(clock),
        },
        settings.types.clone(),
        StoreSettings {
            max_record_bytes: config.streams.max_data_bytes,
            ttl: settings.ttl,
            store_timeout: adapters.store_timeout,
        },
    )
}

/// Wires the use cases over `adapters`, or the disabled history without them. `clock` dates the
/// time to live; the settings come from `config`.
#[must_use]
pub fn wire(adapters: Option<HistoryAdapters>, config: &Config, clock: &Arc<dyn Clock>) -> History {
    let Some(adapters) = adapters else {
        return History::disabled();
    };
    let settings = &config.history;
    let catch_up = catch_up::wire(&adapters, config);
    let notifier = UnreadNotifier::new(
        Arc::clone(&adapters.repository),
        Arc::clone(&adapters.publisher),
        Arc::clone(&adapters.metrics),
        Arc::new(Bound::default()),
    );
    let operations = HistoryOperations::new(&adapters.repository, &notifier, &adapters.metrics);
    let store = store_use_case(&adapters, config, clock, notifier);
    History {
        catch_up: Some(catch_up),
        exposition: Some(Arc::new(HistoryExposition::new(
            adapters.registry,
            Arc::clone(&adapters.health),
        ))),
        api: HistoryApi {
            operations: Some(operations),
            status: Arc::<HistoryHealth>::clone(&adapters.health),
        },
        background: Some(HistoryBackground {
            source: adapters.source,
            store,
            batch_max: usize::try_from(settings.batch_max.get()).unwrap_or(usize::MAX),
            progress: adapters.progress,
            progress_refresh: settings.progress_refresh.get(),
            retry_delay: config.streams.retry_delay,
            health: adapters.health,
            probe: adapters.probe,
        }),
    }
}

#[cfg(test)]
mod tests;
