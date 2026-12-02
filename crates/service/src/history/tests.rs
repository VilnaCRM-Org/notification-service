use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use event_stream_infrastructure::{
    KafkaSecurity as StreamSecurity, KafkaSettings as StreamSettings,
    SaslCredentials as StreamSasl, SaslMechanism as StreamMechanism,
};
use history_domain::{
    HistoryError, HistoryState, HistoryStatusSource as _, Notification, NotificationId, OccurredAt,
    OwnerId, Parameters, SourceRecord, TypeCode,
};
use history_infrastructure::PrometheusHistoryMetrics;
use history_infrastructure::kafka::{KafkaSecurity, SaslMechanism};
use rstest::rstest;
use shared_infrastructure::persistence::PostgresSettings;
use test_support::clock::FixedClock;
use test_support::history::{
    FakeNotificationRepository, RecordingHistoryMetrics, RecordingUnreadPublisher,
    ScriptedEventSource,
};
use tokio::sync::watch;

use super::{
    History, HistoryAdapters, HistoryHealth, SWEEP_PAUSE, SourceFactory, StatusMetrics, connect,
    kafka_settings, wire,
};
use crate::cli::{HistoryArgs, KafkaArgs, ServeArgs};
use crate::config::Config;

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
        source: SourceFactory::new(|| Box::new(ScriptedEventSource::new())),
        metrics: Arc::new(StatusMetrics::new(
            Arc::clone(&health),
            Arc::new(RecordingHistoryMetrics::new()),
        )),
        registry: Arc::new(PrometheusHistoryMetrics::new()),
        health,
        store_timeout: Duration::from_secs(7),
    }
}

fn clock() -> Arc<FixedClock> {
    Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH))
}

#[test]
fn a_disabled_history_has_no_operations_no_background_and_a_degraded_status() {
    let history = wire(None, &config(HistoryArgs::default()), clock());

    assert!(history.api.operations.is_none());
    assert!(history.background.is_none());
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
}

#[test]
fn an_enabled_history_has_operations_and_a_background_that_carry_the_settings() {
    let config = config(HistoryArgs {
        batch_max_records: Some("12".to_owned()),
        sweep_interval: Some("7m".to_owned()),
        ..HistoryArgs::default()
    });

    let history = wire(Some(adapters()), &config, clock());

    assert!(history.api.operations.is_some());
    let background = history.background.unwrap();
    assert_eq!(background.batch_max, 12);
    assert_eq!(background.sweep_interval, Duration::from_mins(7));
    assert_eq!(background.retry_delay, Duration::from_secs(3));
    assert_eq!(history.api.status.status().state, HistoryState::Starting);
}

fn owner() -> OwnerId {
    OwnerId::new("u1".to_owned()).unwrap()
}

fn paid(number: u32) -> SourceRecord {
    let text = format!(
        r#"{{"id":"00000000-0000-4000-8000-{number:012}","type":"order.paid","occurredAt":"2026-11-14T10:00:00Z","userId":"u1","data":{{"amount":4}}}}"#
    );
    SourceRecord {
        value: Some(text.into_bytes()),
    }
}

#[tokio::test]
async fn the_use_cases_share_the_store_the_settings_and_the_clock_of_the_configuration() {
    // The clock is the Unix epoch, so every record is far newer than the cutoff, and the stored
    // types and the size limit are those of the configuration.
    let repository = FakeNotificationRepository::new();
    let config = config(HistoryArgs {
        types: Some("order.paid:amount".to_owned()),
        retention_days: Some("30".to_owned()),
        sweep_batch: Some("7".to_owned()),
        ..HistoryArgs::default()
    });
    let mut adapters = adapters();
    adapters.repository = Arc::new(repository.clone());

    let history = wire(Some(adapters), &config, clock());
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
        SystemTime::UNIX_EPOCH.checked_sub(Duration::from_hours(24 * 30)),
        "the retention of the configuration is 30 days, not the default 90"
    );
}

#[tokio::test]
async fn the_sweep_uses_the_retention_and_the_batch_of_the_configuration() {
    let repository = FakeNotificationRepository::new();
    for number in 0..3_u8 {
        repository.seed(Notification {
            id: NotificationId::parse(&format!("00000000-0000-0000-0000-{number:012}")).unwrap(),
            owner: owner(),
            type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
            occurred_at: OccurredAt::parse("1970-01-02T00:00:00Z".to_owned()).unwrap(),
            parameters: Parameters::default(),
            read: false,
        });
    }
    let config = config(HistoryArgs {
        retention_days: Some("1".to_owned()),
        sweep_batch: Some("2".to_owned()),
        ..HistoryArgs::default()
    });
    let mut adapters = adapters();
    adapters.repository = Arc::new(repository.clone());
    let late = FixedClock::at(
        SystemTime::UNIX_EPOCH
            .checked_add(Duration::from_hours(24 * 10))
            .unwrap(),
    );

    let history = wire(Some(adapters), &config, Arc::new(late));
    let (_keep, mut stopping) = watch::channel(false);
    let removed = history
        .background
        .unwrap()
        .sweep
        .run(&mut stopping)
        .await
        .unwrap();

    assert_eq!(removed, 3, "two rows, a pause, then the last one");
    assert_eq!(SWEEP_PAUSE, Duration::from_millis(100));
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

fn database(url: &str) -> PostgresSettings {
    PostgresSettings {
        url: url.to_owned(),
        max_connections: 2,
        acquire_timeout: Duration::from_millis(200),
        statement_timeout: Duration::from_secs(1),
    }
}

#[tokio::test]
async fn the_production_adapters_are_built_without_touching_the_network() {
    let config = config(HistoryArgs::default());
    let database = database("postgres://app:unused@127.0.0.1:1/app");

    let adapters = connect(&config, &database).unwrap();

    assert_eq!(adapters.health.status().state, HistoryState::Starting);
    let source = adapters.source.make();
    drop(source);
    // The pool is lazy: the first use is what finds the database unreachable.
    let failure = adapters.repository.unread_count(&owner()).await;
    assert_eq!(failure, Err(HistoryError::Unavailable));
    assert!(!adapters.health.status().database_reachable);
}

#[tokio::test]
async fn a_database_url_that_cannot_be_parsed_is_a_bootstrap_error() {
    let config = config(HistoryArgs::default());

    let error = connect(&config, &database("not a url")).unwrap_err();

    assert!(matches!(
        error,
        crate::bootstrap::BootstrapError::Database(_)
    ));
    assert_eq!(
        error.to_string(),
        "the database settings of the notification history are invalid"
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
                r#"{{"id":"00000000-0000-4000-8000-000000000001","type":"order.paid","occurredAt":"2026-11-14T10:00:00Z","userId":"u1","data":{{"pad":"{}"}}}}"#,
                "p".repeat(2000)
            )
            .into_bytes(),
        ),
    };

    let background = wire(Some(adapters), &config, clock()).background.unwrap();
    let report = background.store.handle(&[large, paid(2)]).await.unwrap();

    assert_eq!((report.stored, report.skipped), (1, 1));
    assert_eq!(repository.row_count(), 1);
}
