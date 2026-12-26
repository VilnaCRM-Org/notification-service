use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use event_stream_infrastructure::{
    KafkaSecurity as StreamSecurity, KafkaSettings as StreamSettings,
    SaslCredentials as StreamSasl, SaslMechanism as StreamMechanism,
};
use history_domain::{HistoryError, HistoryState, HistoryStatusSource as _, OwnerId, SourceRecord};
use history_infrastructure::PrometheusHistoryMetrics;
use history_infrastructure::kafka::{KafkaSecurity, SaslMechanism};
use rstest::rstest;
use shared_domain::Clock;
use test_support::clock::FixedClock;
use test_support::history::{
    FakeNotificationRepository, RecordingHistoryMetrics, RecordingUnreadPublisher,
    ScriptedEventSource,
};

use super::{
    History, HistoryAdapters, HistoryHealth, SourceFactory, StatusMetrics, connect, kafka_settings,
    wire,
};
use crate::cli::{HistoryArgs, KafkaArgs, ServeArgs};
use crate::config::{Config, ValkeySettings};

fn config(history: HistoryArgs) -> Config {
    Config::from_args(ServeArgs {
        kafka: KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            retry_delay: Some("3s".to_owned()),
            ..KafkaArgs::default()
        },
        history,
        ..ServeArgs::default()
    })
    .unwrap()
}

fn stream_settings(security: StreamSecurity) -> StreamSettings {
    StreamSettings {
        bootstrap_servers: "a:9092,b:9093".to_owned(),
        topic: "events.v1".to_owned(),
        client_id: "node-a".to_owned(),
        security,
        tls_ca_file: Some("/etc/ca.pem".to_owned()),
        request_timeout: Duration::from_secs(5),
        connect_timeout: Duration::from_secs(4),
        fetch_wait: Duration::from_millis(250),
    }
}

fn sasl(mechanism: StreamMechanism) -> StreamSasl {
    StreamSasl {
        mechanism,
        username: "reader".to_owned(),
        password: "s3cret".to_owned(),
    }
}

#[test]
fn the_kafka_settings_of_the_node_are_copied_field_by_field() {
    let copied = kafka_settings(&stream_settings(StreamSecurity::Ssl));

    assert_eq!(copied.bootstrap_servers, "a:9092,b:9093");
    assert_eq!(copied.topic, "events.v1");
    assert_eq!(copied.client_id, "node-a");
    assert_eq!(copied.security, KafkaSecurity::Ssl);
    assert_eq!(copied.tls_ca_file.as_deref(), Some("/etc/ca.pem"));
    assert_eq!(copied.request_timeout, Duration::from_secs(5));
    assert_eq!(copied.connect_timeout, Duration::from_secs(4));
    assert_eq!(copied.fetch_wait, Duration::from_millis(250));
}

#[test]
fn the_plaintext_protocol_is_copied() {
    let copied = kafka_settings(&stream_settings(StreamSecurity::Plaintext));

    assert_eq!(copied.security, KafkaSecurity::Plaintext);
}

#[rstest]
#[case(StreamMechanism::Plain, SaslMechanism::Plain)]
#[case(StreamMechanism::ScramSha256, SaslMechanism::ScramSha256)]
#[case(StreamMechanism::ScramSha512, SaslMechanism::ScramSha512)]
fn a_sasl_protocol_keeps_its_mechanism_and_credentials(
    #[case] given: StreamMechanism,
    #[case] expected: SaslMechanism,
) {
    let plain = kafka_settings(&stream_settings(StreamSecurity::SaslPlaintext(sasl(given))));
    let tls = kafka_settings(&stream_settings(StreamSecurity::SaslSsl(sasl(given))));

    assert!(matches!(plain.security, KafkaSecurity::SaslPlaintext(_)));
    assert!(matches!(tls.security, KafkaSecurity::SaslSsl(_)));
    for security in [plain.security, tls.security] {
        let credentials = credentials_of(security).unwrap();
        assert_eq!(credentials.mechanism, expected);
        assert_eq!(credentials.username, "reader");
        assert_eq!(credentials.password, "s3cret");
    }
}

/// The credentials of a SASL protocol; `None` for the others.
fn credentials_of(
    security: KafkaSecurity,
) -> Option<history_infrastructure::kafka::SaslCredentials> {
    match security {
        KafkaSecurity::SaslPlaintext(credentials) | KafkaSecurity::SaslSsl(credentials) => {
            Some(credentials)
        }
        KafkaSecurity::Plaintext | KafkaSecurity::Ssl => None,
    }
}

fn adapters() -> HistoryAdapters {
    let health = Arc::new(HistoryHealth::enabled());
    HistoryAdapters {
        repository: Arc::new(FakeNotificationRepository::new()),
        publisher: Arc::new(RecordingUnreadPublisher::new()),
        progress: Arc::new(test_support::history::FakeHistoryProgress::new()),
        source: SourceFactory::new(|| Box::new(ScriptedEventSource::new())),
        metrics: Arc::new(StatusMetrics::new(
            Arc::clone(&health),
            Arc::new(RecordingHistoryMetrics::new()),
        )),
        registry: Arc::new(PrometheusHistoryMetrics::new()),
        health,
        store_timeout: Duration::from_secs(7),
        probe: None,
    }
}

fn clock() -> Arc<dyn Clock> {
    Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH))
}

#[test]
fn a_disabled_history_has_no_operations_no_background_and_a_degraded_status() {
    let history = wire(None, &config(HistoryArgs::default()), &clock());

    assert!(history.api.operations.is_none());
    assert!(history.background.is_none());
    assert!(history.catch_up.is_none());
    let status = history.api.status.status();
    assert_eq!(status.state, HistoryState::Degraded);
    assert!(!status.database_reachable);
    assert!(!status.consumer_running);
}

#[test]
fn the_disabled_history_is_the_one_wire_builds_without_adapters() {
    let disabled = History::disabled();

    assert!(disabled.api.operations.is_none());
    assert!(disabled.background.is_none());
    assert!(disabled.catch_up.is_none());
}

#[test]
fn an_enabled_history_has_operations_and_a_background_that_carry_the_settings() {
    let config = config(HistoryArgs {
        batch_max_records: Some("12".to_owned()),
        progress_refresh: Some("250ms".to_owned()),
        ..HistoryArgs::default()
    });

    let history = wire(Some(adapters()), &config, &clock());

    assert!(history.api.operations.is_some());
    assert!(history.catch_up.is_some());
    let background = history.background.unwrap();
    assert_eq!(background.batch_max, 12);
    assert_eq!(background.progress_refresh, Duration::from_millis(250));
    assert_eq!(background.retry_delay, Duration::from_secs(3));
    assert_eq!(history.api.status.status().state, HistoryState::Starting);
}

fn owner() -> OwnerId {
    OwnerId::new("u1".to_owned()).unwrap()
}

fn paid(number: u32) -> SourceRecord {
    let text = format!(
        r#"{{"id":"00000000-0000-4000-8000-{number:012}","type":"order.paid","occurredAt":"1970-01-01T00:00:00Z","userId":"u1","data":{{"amount":4}}}}"#
    );
    SourceRecord {
        value: Some(text.into_bytes()),
        offset: u64::from(number),
    }
}

#[tokio::test]
async fn the_use_cases_share_the_store_the_settings_and_the_clock_of_the_configuration() {
    // The clock is the Unix epoch, so every record is far newer than the cutoff, and the stored
    // types and the size limit are those of the configuration.
    let repository = FakeNotificationRepository::new();
    let config = config(HistoryArgs {
        types: Some("order.paid:amount".to_owned()),
        ttl: Some("48h".to_owned()),
        ..HistoryArgs::default()
    });
    let mut adapters = adapters();
    adapters.repository = Arc::new(repository.clone());

    let history = wire(Some(adapters), &config, &clock());
    let background = history.background.unwrap();
    let report = background.store.handle(&[paid(1)]).await.unwrap();

    assert_eq!(report.stored, 1);
    let stored = repository.notifications();
    assert_eq!(stored.len(), 1);
    assert_eq!(
        stored[0].parameters.to_json(),
        r#"{"amount":4}"#,
        "the types of HISTORY_EVENT_TYPES"
    );
    let operations = history.api.operations.unwrap();
    assert_eq!(operations.unread.run(&owner()).await.unwrap().value(), 1);
    assert_eq!(
        repository.last_not_before(),
        SystemTime::UNIX_EPOCH.checked_sub(Duration::from_hours(48)),
        "the ttl of the configuration is 48 hours, not the default 24"
    );
}

#[tokio::test]
async fn the_source_factory_makes_a_new_source_each_time() {
    let made = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&made);
    let factory = SourceFactory::new(move || {
        counter.fetch_add(1, Ordering::Relaxed);
        Box::new(ScriptedEventSource::new())
    });

    let first = factory.make();
    let second = factory.clone().make();

    assert_eq!(made.load(Ordering::Relaxed), 2);
    assert!(format!("{factory:?}").starts_with("SourceFactory"));
    drop((first, second));
}

fn valkey(urls: &[&str]) -> ValkeySettings {
    ValkeySettings {
        urls: urls.iter().map(|url| (*url).to_owned()).collect(),
        tls_ca_file: None,
        connect_timeout: Duration::from_millis(200),
        command_timeout: Duration::from_millis(300),
    }
}

#[tokio::test]
async fn the_production_adapters_are_built_without_touching_the_network() {
    let config = config(HistoryArgs::default());
    let valkey = valkey(&["redis://127.0.0.1:1"]);

    let adapters = connect(&config, &valkey).unwrap();

    assert_eq!(adapters.health.status().state, HistoryState::Starting);
    assert!(adapters.probe.is_some());
    let source = adapters.source.make();
    drop(source);
    // The client connects on first use: the first call is what finds the cluster unreachable.
    let failure = adapters.repository.unread_count(&owner()).await;
    assert_eq!(failure, Err(HistoryError::Unavailable));
    assert!(!adapters.health.status().database_reachable);
}

#[tokio::test]
async fn the_store_timeout_allows_one_command_timeout_for_each_record_of_a_batch() {
    let config = config(HistoryArgs::default());

    let adapters = connect(&config, &valkey(&["redis://127.0.0.1:1"])).unwrap();

    assert_eq!(
        adapters.store_timeout,
        Duration::from_millis(300) * config.history.batch_max.get()
    );
}

#[tokio::test]
async fn seeds_that_cannot_be_used_are_a_bootstrap_error() {
    let config = config(HistoryArgs::default());

    let error = connect(&config, &valkey(&["not a url"])).unwrap_err();

    assert!(matches!(error, crate::bootstrap::BootstrapError::Valkey(_)));
    assert_eq!(
        error.to_string(),
        "the Valkey settings of the notification history are invalid"
    );
}

#[tokio::test]
async fn the_store_reads_the_record_limit_of_event_max_data_bytes() {
    let args = ServeArgs {
        kafka: KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            ..KafkaArgs::default()
        },
        streams: crate::cli::StreamArgs {
            max_data_bytes: Some("1024".to_owned()),
            ..crate::cli::StreamArgs::default()
        },
        history: HistoryArgs {
            types: Some("order.paid".to_owned()),
            ..HistoryArgs::default()
        },
        ..ServeArgs::default()
    };
    let config = Config::from_args(args).unwrap();
    let repository = FakeNotificationRepository::new();
    let mut adapters = adapters();
    adapters.repository = Arc::new(repository.clone());
    let large = SourceRecord {
        value: Some(
            format!(
                r#"{{"id":"00000000-0000-4000-8000-000000000001","type":"order.paid","occurredAt":"1970-01-01T00:00:00Z","userId":"u1","data":{{"pad":"{}"}}}}"#,
                "p".repeat(2000)
            )
            .into_bytes(),
        ),
        offset: 0,
    };

    let background = wire(Some(adapters), &config, &clock()).background.unwrap();
    let report = background.store.handle(&[large, paid(2)]).await.unwrap();

    assert_eq!((report.stored, report.skipped), (1, 1));
    assert_eq!(repository.row_count(), 1);
}

#[tokio::test]
async fn a_link_with_a_ca_file_reads_the_file_at_every_connect() {
    let settings = ValkeySettings {
        tls_ca_file: Some("/nonexistent/valkey-ca.pem".to_owned()),
        ..valkey(&["rediss://127.0.0.1:1"])
    };

    let debug = format!("{:?}", super::link(&settings).unwrap());

    assert!(debug.contains("/nonexistent/valkey-ca.pem"), "{debug}");
}
