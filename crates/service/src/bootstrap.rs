//! The composition root: the only place where adapters meet use cases (AD-04).
//!
//! [`Adapters`] holds every driven port; [`application`] registers the handlers and builds the
//! router and the background work of the event stream from it, so a test replaces any port by
//! assigning a field or calling [`Adapters::with_probe`].

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use event_stream_application::http::EventStreamState;
use event_stream_application::http::catch_up::CatchUpState;
use event_stream_application::tail::TailEvents;
use event_stream_application::{
    EventCatalog, EventPublisher, Hub, HubSettings, IamTailState, ListEventTypesHandler,
    NoTraceLink, RejectReason, ReplaySettings, StatusSource, StreamSettings, Subscriptions,
    TailPorts, TailSettings, TailState, TraceLink, Window,
};
use event_stream_domain::{
    EventType, IamMetrics, StreamMetrics, TopicProbe, TopicReplay, TopicTail,
};
use event_stream_infrastructure::{KafkaTopic, PrometheusMetrics};
use health_check_application::HealthCheckState;
use health_check_application::HealthService;
use health_check_domain::HealthProbe;
use health_check_infrastructure::CacheProbe;
use history_application::HistoryApi;
use shared_domain::{Clock, EventBus, QueryBus, UuidGenerator};
use shared_infrastructure::bus::{DuplicateHandler, InMemoryEventBus, InMemoryQueryBus};
use shared_infrastructure::cache::MokaCache;
use shared_infrastructure::clock::SystemClock;
use shared_infrastructure::id::UuidV7Generator;
use tokio::sync::watch;

use crate::background::Background;
use crate::catch_up::CatchUp;
use crate::config::{Config, IamEventsConfig, StreamConfig};
use crate::event_stream_probe::EventStreamProbe;
use crate::graphql::handler::ExplorerPage;
use crate::graphql::{QueryStringLimit, schema};
use crate::history::{self, HistoryAdapters};
use crate::http::AppState;
use crate::http::metrics::{MetricsPorts, MetricsSource, MetricsState};
use crate::http::router::assemble;
use crate::iam::{self, Iam, IamAdapters, IamInputs};
use crate::iam_events_probe::IamEventsProbe;
use crate::otel::OtelTraceLink;
use crate::unread::{self, Unread, UnreadAdapters, UnreadBackground, UnreadHealth};

/// Every driven port of the application.
#[derive(Debug)]
pub struct Adapters {
    /// Health probes, the cache first; [`application`] appends the probe of the event stream.
    pub probes: Vec<Arc<dyn HealthProbe>>,
    /// Bus of the domain events, built by [`event_bus`]; no handler publishes to it yet, so it
    /// waits for the first context that registers one.
    pub event_bus: Arc<dyn EventBus>,
    /// Source of the current time.
    pub clock: Arc<dyn Clock>,
    /// Source of identifiers.
    pub uuid_generator: Arc<dyn UuidGenerator>,
    /// Reader of the metadata and the watermarks of the event topic.
    pub topic_probe: Arc<dyn TopicProbe>,
    /// Reader of the tail of the event topic.
    pub topic_tail: Box<dyn TopicTail>,
    /// Reader of pages of older records of the event topic, shared by the replays.
    pub topic_replay: Arc<dyn TopicReplay>,
    /// The ports of the IAM topic, used while `IAM_EVENTS_ENABLED` is `true`.
    pub iam: IamAdapters,
    /// The ports of the topic of the unread counts; `None` while `UNREAD_COUNT_TOPIC` is unset.
    pub unread: Option<UnreadAdapters>,
    /// The ports of the notification history; `None` while `VALKEY_URLS` is unset, which
    /// disables the history without touching delivery.
    pub history: Option<HistoryAdapters>,
}

/// The application could not be wired.
#[derive(Debug, thiserror::Error)]
pub enum BootstrapError {
    /// A message has two handlers.
    #[error(transparent)]
    DuplicateHandler(#[from] DuplicateHandler),
    /// The Valkey seeds of the history cannot be used.
    #[error("the Valkey settings of the notification history are invalid")]
    Valkey(#[from] history_infrastructure::LinkError),
}

impl Adapters {
    /// The production wiring: an in-process cache behind the cache probe, the in-process event
    /// bus, the three readers of the event topic, the readers of the IAM topic and, with
    /// `VALKEY_URLS`, the adapters of the notification history.
    ///
    /// Nothing here touches the network, so the future is ready at once; each reader of the topic
    /// connects when it is first called and the cluster client of the history is lazy. The start-up path
    /// awaits it, so an adapter that must connect first needs no caller change.
    ///
    /// # Errors
    ///
    /// Returns [`BootstrapError::Valkey`] when the seeds cannot be used, which a
    /// validated configuration never holds.
    pub fn connect(config: &Config) -> impl Future<Output = Result<Self, BootstrapError>> + use<> {
        std::future::ready(Self::wired(config))
    }

    fn wired(config: &Config) -> Result<Self, BootstrapError> {
        let cache = Arc::new(MokaCache::new());
        let topic = KafkaTopic::new(config.kafka.clone());
        let history = (config.valkey.as_ref())
            .map(|valkey| history::connect(config, valkey))
            .transpose()?;
        Ok(Self {
            probes: vec![Arc::new(CacheProbe::new(cache))],
            event_bus: event_bus(),
            clock: Arc::new(SystemClock),
            uuid_generator: Arc::new(UuidV7Generator),
            topic_probe: Arc::new(topic.probe()),
            topic_tail: Box::new(topic.tail()),
            topic_replay: Arc::new(topic.replay()),
            iam: IamAdapters::kafka(config),
            unread: UnreadAdapters::kafka(config),
            history,
        })
    }

    /// Replaces the probe of the same dependency; the order and the other probes are kept.
    #[must_use]
    pub fn with_probe(mut self, probe: Arc<dyn HealthProbe>) -> Self {
        let dependency = probe.dependency();
        let position = self
            .probes
            .iter()
            .position(|slot| slot.dependency() == dependency);
        if let Some(slot) = position.and_then(|index| self.probes.get_mut(index)) {
            *slot = probe;
        }
        self
    }
}

/// The in-process event bus with every subscriber registered; no context subscribes yet.
#[must_use]
pub fn event_bus() -> Arc<dyn EventBus> {
    Arc::new(InMemoryEventBus::new())
}

/// Registers the query handlers of the event stream.
fn register_queries(
    bus: InMemoryQueryBus,
    catalog: &EventCatalog,
) -> Result<InMemoryQueryBus, BootstrapError> {
    let event_types = ListEventTypesHandler::new(Arc::new(catalog.clone()));
    Ok(bus.register(event_types)?)
}

/// The event stream of a node: the state of its routes, the receiver of its tail state and the
/// background work that feeds them.
struct EventStream {
    state: EventStreamState,
    tail_state: watch::Receiver<TailState>,
    background: Background,
    iam_probe: Option<IamEventsProbe>,
    unread: Option<Arc<UnreadHealth>>,
}

/// What the event stream reports about itself: the registry of its metrics, the link of its
/// delivery spans to the trace of the producer, and the two tails beside its own.
struct Observability {
    metrics: Arc<PrometheusMetrics>,
    trace_link: Arc<dyn TraceLink>,
    iam: IamWiring,
    unread: Option<UnreadAdapters>,
}

/// The IAM tail of the node: its ports, its settings and the bound of its optional probe.
struct IamWiring {
    adapters: IamAdapters,
    config: IamEventsConfig,
    stale_after: Duration,
}

/// The registry of the node: a series for each event type of the catalog and for each reason a
/// record is rejected, and none for any value a client chooses.
fn metrics_registry(catalog: &EventCatalog) -> Arc<PrometheusMetrics> {
    let types: Vec<EventType> = catalog.iter().cloned().collect();
    let reasons = RejectReason::ALL.map(RejectReason::label);
    Arc::new(PrometheusMetrics::new(&types, &reasons))
}

/// The link of the delivery spans to the producer's trace: the OpenTelemetry one with a trace
/// export, none without it.
fn trace_link(config: &Config) -> Arc<dyn TraceLink> {
    if config.tracing.is_some() {
        Arc::new(OtelTraceLink)
    } else {
        Arc::new(NoTraceLink)
    }
}

/// The tail on `ports`, which feeds `window` and `hub`, and the receiver of its state.
fn tail_events(
    streams: &StreamConfig,
    ports: TailPorts,
    window: &Arc<Window>,
    hub: &Arc<Hub>,
) -> (TailEvents, watch::Receiver<TailState>) {
    let publisher: Arc<dyn EventPublisher> = Arc::<Hub>::clone(hub);
    let settings = TailSettings {
        max_data_bytes: streams.max_data_bytes,
        start_events: streams.start_events,
    };
    TailEvents::new(ports, Arc::clone(window), publisher, settings)
}

/// The hub of this node's subscribers, which records to `recorder` and reads the clock of `ports`.
fn hub(streams: &StreamConfig, recorder: &Arc<dyn StreamMetrics>, ports: &TailPorts) -> Arc<Hub> {
    Hub::with_metrics(
        HubSettings {
            max_subscribers: streams.max_subscribers,
            buffer: streams.buffer,
        },
        Arc::clone(recorder),
        Arc::clone(&ports.clock),
    )
}

/// The subscriptions of the streaming routes; their replays read `replay`.
fn subscriptions(
    streams: &StreamConfig,
    hub: &Arc<Hub>,
    window: &Arc<Window>,
    replay: Arc<dyn TopicReplay>,
    tail_state: &watch::Receiver<TailState>,
) -> Subscriptions {
    let settings = ReplaySettings {
        max_events: streams.replay_max_events,
        max_data_bytes: streams.max_data_bytes,
        permits: streams.replay_permits,
    };
    Subscriptions::new(
        Arc::<Hub>::clone(hub),
        Arc::clone(window),
        replay,
        tail_state.clone(),
        settings,
    )
}

/// The IAM tail that ends the streams of `hub`, or nothing while the feature is off. The boot
/// instant is read from the clock of `ports` here, once.
fn wire_iam(
    iam: IamWiring,
    hub: &Arc<Hub>,
    metrics: &Arc<dyn IamMetrics>,
    ports: &TailPorts,
    streams: &StreamConfig,
) -> Iam {
    iam::wire(
        &iam.config,
        IamInputs {
            adapters: iam.adapters,
            hub: Arc::clone(hub),
            metrics: Arc::clone(metrics),
            clock: Arc::clone(&ports.clock),
            retry_delay: streams.retry_delay,
            stale_after: iam.stale_after,
        },
    )
}

/// The status of the node: the tail, the window and the hub, and the IAM tail when it runs.
fn status_source(
    tail_state: &watch::Receiver<TailState>,
    window: Arc<Window>,
    hub: &Arc<Hub>,
    iam: Option<watch::Receiver<IamTailState>>,
) -> Arc<StatusSource> {
    let status = StatusSource::new(tail_state.clone(), window, Arc::<Hub>::clone(hub));
    Arc::new(match iam {
        Some(state) => status.with_iam(state),
        None => status,
    })
}

/// The subscriptions with the window of the tail of the unread counts, and the gauge and the task of
/// that tail; without it the subscriptions as they are.
fn with_counts(
    subscriptions: Subscriptions,
    unread: Option<Unread>,
) -> (
    Subscriptions,
    Option<Arc<UnreadHealth>>,
    Option<UnreadBackground>,
) {
    match unread {
        Some(unread) => (
            subscriptions.with_counts(unread.window),
            Some(unread.health),
            Some(unread.background),
        ),
        None => (subscriptions, None, None),
    }
}

/// Wires the window, the hub, the tail on `ports`, the subscriptions on `replay`, the IAM tail
/// that ends the streams of the hub, the status and the background work of the event stream.
fn event_stream(
    query_bus: Arc<dyn QueryBus>,
    streams: &StreamConfig,
    ports: TailPorts,
    replay: Arc<dyn TopicReplay>,
    observability: Observability,
) -> EventStream {
    let Observability {
        metrics,
        trace_link,
        iam,
        unread,
    } = observability;
    let iam_metrics: Arc<dyn IamMetrics> = Arc::<PrometheusMetrics>::clone(&metrics);
    let recorder: Arc<dyn StreamMetrics> = metrics;
    let window = Arc::new(Window::new(
        streams.window_max_events,
        streams.window_max_bytes,
    ));
    let hub = hub(streams, &recorder, &ports);
    let iam = wire_iam(iam, &hub, &iam_metrics, &ports, streams);
    let unread =
        unread.map(|adapters| unread::wire(adapters, streams, &hub, &ports.clock, &recorder));
    let (tail, tail_state) = tail_events(streams, ports, &window, &hub);
    let tail = tail
        .with_metrics(Arc::clone(&recorder))
        .with_trace_link(trace_link);
    let subscriptions =
        subscriptions(streams, &hub, &window, replay, &tail_state).with_metrics(recorder);
    let (subscriptions, unread_health, unread) = with_counts(subscriptions, unread);
    let subscriptions = Arc::new(subscriptions);
    let status = status_source(&tail_state, window, &hub, iam.state);
    let state = EventStreamState {
        query_bus,
        subscriptions,
        status,
        hub: Arc::clone(&hub),
        catch_up: None,
        settings: StreamSettings {
            keep_alive: streams.keep_alive,
        },
        iam_metrics,
    };
    EventStream {
        state,
        tail_state,
        background: Background {
            tail,
            hub,
            retry_delay: streams.retry_delay,
            history: None,
            iam: iam.background,
            unread,
        },
        iam_probe: iam.probe,
        unread: unread_health,
    }
}

/// The router of a node and the background work that serves its event stream.
#[derive(Debug)]
pub struct Application {
    /// Every route with its middleware.
    pub router: Router,
    /// The tail loop and the hub; nothing runs until [`Background::spawn`].
    pub background: Background,
}

/// Builds the router and the background work of the event stream and the history from `adapters`.
///
/// It registers every handler, builds the query bus, the event stream, the history, the state, the
/// `GraphQL` schema and the router with its middleware. Nothing here touches the network. The
/// health probes are those of `adapters` followed by the probe of the event stream; the history
/// has no probe, so a Valkey outage never fails the health answer.
///
/// # Errors
///
/// Returns [`BootstrapError::DuplicateHandler`] when a message has two handlers.
pub fn application(adapters: Adapters, config: &Config) -> Result<Application, BootstrapError> {
    let query_bus = register_queries(InMemoryQueryBus::new(), &config.streams.catalog)?;
    let queries: Arc<dyn QueryBus> = Arc::new(query_bus);
    let ports = TailPorts {
        topic: Arc::from(config.kafka.topic.as_str()),
        probe: adapters.topic_probe,
        tail: adapters.topic_tail,
        clock: Arc::clone(&adapters.clock),
    };
    let history = history::wire(adapters.history, config, &adapters.clock);
    let registry = metrics_registry(&config.streams.catalog);
    let stream = event_stream(
        queries,
        &config.streams,
        ports,
        adapters.topic_replay,
        Observability {
            metrics: Arc::clone(&registry),
            trace_link: trace_link(config),
            iam: IamWiring {
                adapters: adapters.iam,
                config: config.iam.clone(),
                stale_after: config.streams.stale_after,
            },
            unread: adapters.unread,
        },
    );
    let probe = || stream_probe(&stream.tail_state, &adapters.clock, config);
    let metrics = MetricsState {
        source: Arc::new(MetricsSource::new(
            MetricsPorts {
                registry,
                history: history.exposition,
                unread: stream.unread.clone(),
                status: Arc::clone(&stream.state.status),
                tail: stream.tail_state.clone(),
                clock: Arc::clone(&adapters.clock),
                readiness: probe(),
            },
            config.streams.max_subscribers,
        )),
    };
    let states = States::assemble(stream.state, history.catch_up, history.api, metrics);
    let readiness = readiness_probes(probe(), stream.iam_probe);
    let router = assemble_router(states, adapters.probes, readiness, config);
    let mut background = stream.background;
    background.history = history.background;
    Ok(Application { router, background })
}

/// The readiness probe of the event stream whose tail publishes `tail`, aged by `clock`.
fn stream_probe(
    tail: &watch::Receiver<TailState>,
    clock: &Arc<dyn Clock>,
    config: &Config,
) -> EventStreamProbe {
    EventStreamProbe::new(tail.clone(), Arc::clone(clock), config.streams.stale_after)
}

/// The probes that follow the probes of the adapters in the health answer: the event stream and,
/// with `IAM_EVENTS_REQUIRED`, the IAM tail.
fn readiness_probes(
    stream: EventStreamProbe,
    iam: Option<IamEventsProbe>,
) -> Vec<Arc<dyn HealthProbe>> {
    let mut probes: Vec<Arc<dyn HealthProbe>> = vec![Arc::new(stream)];
    if let Some(iam) = iam {
        probes.push(Arc::new(iam));
    }
    probes
}

/// The state of the routes of the contexts and of the metrics route.
struct States {
    event_stream: EventStreamState,
    history: HistoryApi,
    metrics: MetricsState,
}

impl States {
    /// The states of the routes; the event stream gets the catch-up of the history, which is
    /// absent while the history is disabled.
    fn assemble(
        event_stream: EventStreamState,
        catch_up: Option<CatchUp>,
        history: HistoryApi,
        metrics: MetricsState,
    ) -> Self {
        Self {
            event_stream: EventStreamState {
                catch_up: catch_up.map(CatchUpState::from),
                ..event_stream
            },
            history,
            metrics,
        }
    }
}

/// The health service over `probes` followed by the probes of `readiness` (the event stream and,
/// with `IAM_EVENTS_REQUIRED`, the IAM tail), the `GraphQL` schema and
/// the router with its middleware. The schema data holds the state of the event stream and of the
/// history, the bound
/// of a GET query string, `HTTP_MAX_BODY_BYTES` (FR-4), which applies below the 65 521 bytes the
/// HTTP server lets through on an HTTP/1.1 connection (decision M6), and whether a GET that does
/// not negotiate the event stream gets the explorer page, in `dev` only (FR-5).
fn assemble_router(
    states: States,
    mut probes: Vec<Arc<dyn HealthProbe>>,
    readiness: Vec<Arc<dyn HealthProbe>>,
    config: &Config,
) -> Router {
    let States {
        event_stream,
        history,
        metrics,
    } = states;
    probes.extend(readiness);
    let service = HealthService::new(probes, config.health_probe_timeout);
    let health_check = HealthCheckState {
        service: Arc::new(service),
    };
    let schema = schema::builder()
        .data(event_stream.clone())
        .data(history.clone())
        .data(QueryStringLimit {
            max_bytes: config.max_body_bytes,
        })
        .data(ExplorerPage::of(config.app_env))
        .finish();
    let state = AppState {
        health_check,
        event_stream,
        history,
        metrics,
    };
    assemble(state, schema, config)
}

/// The router of [`application`] without its background work.
///
/// The tail of such a router never runs, so its streaming routes answer the 503 problem `the node
/// is starting` and the probe `event_stream` fails, while every other route works.
///
/// # Errors
///
/// Returns [`BootstrapError::DuplicateHandler`] when a message has two handlers.
pub fn router(adapters: Adapters, config: &Config) -> Result<Router, BootstrapError> {
    application(adapters, config).map(|application| application.router)
}

#[cfg(test)]
pub(crate) mod tests;
