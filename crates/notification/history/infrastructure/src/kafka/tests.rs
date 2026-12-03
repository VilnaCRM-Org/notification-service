//! The tests of the shared part of the Kafka adapters, against the client's in-memory broker.
//! The two adapters have tests of their own in the sibling modules, which use [`Broker`].

use std::io;
use std::sync::Arc;
use std::time::Duration;

use krafka::auth::{SecurityProtocol, TlsConfig};
use krafka::producer::{Acks, Record};
use krafka::testing::FakeBroker;
use krafka::{Kafka, KrafkaError};
use rstest::rstest;
use test_support::log::LogRecorder;

use super::*;

/// The topic of every broker of these tests.
pub(super) const TOPIC: &str = "notifications";
/// `t`.
pub(super) const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
/// `c`, below `t` so that the two limits differ.
pub(super) const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// The long-poll wait: below `t`, so a poll that finds nothing ends before its limit.
pub(super) const FETCH_WAIT: Duration = Duration::from_millis(1500);
/// The limit of every awaited call of a test.
pub(super) const TEST_LIMIT: Duration = Duration::from_secs(60);
/// The password of the test credentials.
pub(super) const PASSWORD: &str = "not-a-real-pass";

/// The credentials of the test broker that asks for them.
pub(super) fn credentials(mechanism: SaslMechanism) -> SaslCredentials {
    SaslCredentials {
        mechanism,
        username: "reader".to_owned(),
        password: PASSWORD.to_owned(),
    }
}

/// The settings of the adapters of these tests.
pub(super) fn settings(security: KafkaSecurity) -> KafkaSettings {
    KafkaSettings {
        bootstrap_servers: "localhost:9092".to_owned(),
        topic: TOPIC.to_owned(),
        client_id: "notification-service".to_owned(),
        security,
        tls_ca_file: None,
        request_timeout: REQUEST_TIMEOUT,
        connect_timeout: CONNECT_TIMEOUT,
        fetch_wait: FETCH_WAIT,
    }
}

/// Awaits `future` within [`TEST_LIMIT`].
pub(super) async fn bounded_test<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TEST_LIMIT, future)
        .await
        .expect("the call must end on its own")
}

/// An in-memory broker of one node that holds the topic with one partition.
pub(super) struct Broker {
    pub(super) fake: Arc<FakeBroker>,
}

impl Broker {
    pub(super) fn start() -> Self {
        let fake = FakeBroker::start_in_memory(1);
        assert!(fake.create_topic(TOPIC, 1));
        Self {
            fake: Arc::new(fake),
        }
    }

    /// The connector of `settings` on this broker.
    pub(super) fn connector_with(&self, settings: KafkaSettings) -> Connector {
        let fake = Arc::clone(&self.fake);
        Connector::with_builder(settings, move || fake.kafka())
    }

    /// The connector of the plaintext test settings on this broker.
    pub(super) fn connector(&self) -> Connector {
        self.connector_with(settings(KafkaSecurity::Plaintext))
    }

    /// Writes each value as one record of partition 0 with `acks` all.
    pub(super) async fn produce(&self, values: &[&str]) {
        let client = bounded_test(self.fake.kafka().connect()).await.unwrap();
        let build = client
            .producer()
            .acks(Acks::All)
            .linger(Duration::ZERO)
            .build();
        let producer = bounded_test(build).await.unwrap();
        for value in values {
            let record = Record::new(TOPIC, value.as_bytes().to_vec()).partition(0);
            let _delivered = bounded_test(producer.send(record)).await.unwrap();
        }
        drop(producer);
    }

    /// Writes a record with a key and without a value to partition 0.
    pub(super) async fn produce_tombstone(&self) {
        let client = bounded_test(self.fake.kafka().connect()).await.unwrap();
        let producer = bounded_test(client.producer().build()).await.unwrap();
        let record = Record::tombstone(TOPIC, b"key".to_vec()).partition(0);
        let _delivered = bounded_test(producer.send(record)).await.unwrap();
        drop(producer);
    }
}

#[rstest]
#[case::the_default("notification-history")]
#[case::one_character("a")]
#[case::every_kind_of_character("Ab.c_d-9")]
#[case::the_longest(&"g".repeat(255))]
fn a_group_name_of_the_grammar_is_accepted(#[case] name: &str) {
    let group = ConsumerGroup::new(name.to_owned()).unwrap();

    assert_eq!(group.as_str(), name);
}

#[rstest]
#[case::empty("")]
#[case::too_long(&"g".repeat(256))]
#[case::space("a b")]
#[case::slash("a/b")]
#[case::colon("a:b")]
#[case::non_ascii("gröup")]
#[case::new_line("a\nb")]
fn a_group_name_outside_the_grammar_is_refused_naming_the_variable(#[case] name: &str) {
    let error = ConsumerGroup::new(name.to_owned()).unwrap_err();

    assert_eq!(error.variable, "HISTORY_CONSUMER_GROUP");
    assert_eq!(
        error.to_string(),
        "HISTORY_CONSUMER_GROUP is outside its bounds"
    );
}

#[test]
fn the_default_group_is_notification_history() {
    assert_eq!(ConsumerGroup::default().as_str(), "notification-history");
    assert_eq!(ConsumerGroup::DEFAULT, "notification-history");
}

#[rstest]
#[case::the_smallest(1)]
#[case::the_default(500)]
#[case::the_largest(10_000)]
fn a_batch_maximum_from_1_to_10000_is_accepted(#[case] records: u32) {
    assert_eq!(BatchMax::new(records).unwrap().get(), records);
}

#[rstest]
#[case::zero(0)]
#[case::above_the_largest(10_001)]
#[case::far_above(u32::MAX)]
fn a_batch_maximum_outside_the_bounds_is_refused_naming_the_variable(#[case] records: u32) {
    let error = BatchMax::new(records).unwrap_err();

    assert_eq!(error.variable, "HISTORY_BATCH_MAX_RECORDS");
}

#[rstest]
#[case::low(6)]
#[case::default(10)]
#[case::high(300)]
fn a_session_timeout_from_6_seconds_to_5_minutes_is_accepted(#[case] seconds: u64) {
    let timeout = SessionTimeout::new(Duration::from_secs(seconds)).unwrap();

    assert_eq!(timeout.get(), Duration::from_secs(seconds));
}

#[rstest]
#[case::below(Duration::from_millis(5999))]
#[case::above(Duration::from_millis(300_001))]
fn a_session_timeout_outside_the_bounds_is_refused_naming_the_variable(#[case] timeout: Duration) {
    let error = SessionTimeout::new(timeout).unwrap_err();

    assert_eq!(error.variable, "HISTORY_SESSION_TIMEOUT");
}

#[test]
fn the_default_session_timeout_is_10_seconds() {
    assert_eq!(SessionTimeout::default(), SessionTimeout::DEFAULT);
    assert_eq!(SessionTimeout::DEFAULT.get(), Duration::from_secs(10));
}

#[test]
fn the_default_batch_maximum_is_500() {
    assert_eq!(BatchMax::default().get(), 500);
    assert_eq!(BatchMax::DEFAULT, BatchMax::new(500).unwrap());
}

#[test]
fn the_debug_output_of_the_credentials_redacts_the_password() {
    let printed = format!("{:?}", credentials(SaslMechanism::ScramSha512));

    assert_eq!(
        printed,
        r#"SaslCredentials { mechanism: ScramSha512, username: "reader", password: <redacted> }"#
    );
}

#[test]
fn the_debug_output_of_the_settings_never_holds_the_password() {
    for security in [
        KafkaSecurity::SaslPlaintext(credentials(SaslMechanism::Plain)),
        KafkaSecurity::SaslSsl(credentials(SaslMechanism::ScramSha256)),
    ] {
        let printed = format!("{:?}", settings(security));

        assert!(!printed.contains(PASSWORD), "{printed}");
        assert!(printed.contains("password: <redacted>"), "{printed}");
    }
}

#[test]
fn the_connector_prints_the_settings_without_the_password() {
    let security = KafkaSecurity::SaslSsl(credentials(SaslMechanism::Plain));
    let connector = Connector::new(settings(security.clone()));

    assert_eq!(
        format!("{connector:?}"),
        format!("Connector {{ settings: {:?}, .. }}", settings(security))
    );
}

#[rstest]
#[case::tls(
    KrafkaError::auth(
        "could not connect to any of [broker:9093]: TLS handshake failed: UnknownIssuer"
    ),
    Failure::Tls,
    "tls"
)]
#[case::credentials(
    KrafkaError::auth("SASL authentication failed: bad credentials"),
    Failure::Credentials,
    "credentials"
)]
#[case::time_out(KrafkaError::timeout("fetch"), Failure::Timeout, "timeout")]
#[case::network(
    KrafkaError::network(io::Error::from(io::ErrorKind::ConnectionRefused)),
    Failure::Broker,
    "broker"
)]
#[case::configuration(KrafkaError::config("request_timeout"), Failure::Broker, "broker")]
fn a_client_error_is_one_of_four_failures_with_a_fixed_word(
    #[case] error: KrafkaError,
    #[case] failure: Failure,
    #[case] word: &str,
) {
    assert_eq!(Failure::of(&error), failure);
    assert_eq!(failure.word(), word);
}

#[rstest]
#[case::unreadable_file(
    Some("/etc/kafka/ca.crt"),
    KrafkaError::config("Failed to open"),
    Failure::Tls
)]
#[case::no_ca_file(None, KrafkaError::config("Failed to open"), Failure::Broker)]
#[case::network_with_a_file(
    Some("/etc/kafka/ca.crt"),
    KrafkaError::timeout("connect"),
    Failure::Timeout
)]
#[case::handshake_with_a_file(
    Some("/etc/kafka/ca.crt"),
    KrafkaError::auth("TLS handshake failed: UnknownIssuer"),
    Failure::Tls
)]
fn a_failed_connect_is_a_tls_failure_when_the_ca_file_cannot_be_used(
    #[case] ca_file: Option<&str>,
    #[case] error: KrafkaError,
    #[case] expected: Failure,
) {
    let settings = KafkaSettings {
        tls_ca_file: ca_file.map(str::to_owned),
        ..settings(KafkaSecurity::Ssl)
    };

    assert_eq!(connect_failure(&settings, &error), expected);
}

#[test]
fn a_failure_is_logged_with_the_operation_and_the_reason_and_is_unavailable() {
    let (recorder, _guard) = LogRecorder::install();

    let error = Failure::Credentials.log(&Bound::default(), "poll");

    assert_eq!(error, HistoryError::Unavailable);
    let lines = recorder.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].level, tracing::Level::WARN);
    assert_eq!(lines[0].message, "history kafka call failed");
    assert_eq!(lines[0].field("operation"), Some("poll"));
    assert_eq!(lines[0].field("reason"), Some("credentials"));
    assert_eq!(lines[0].field("suppressed"), Some("0"));
}

#[tokio::test(start_paused = true)]
async fn a_failure_that_repeats_is_logged_once_per_interval_with_the_count_left_out() {
    let (recorder, _guard) = LogRecorder::install();
    let warnings = Bound::default();

    for _ in 0..4 {
        assert_eq!(
            Failure::Broker.log(&warnings, "poll"),
            HistoryError::Unavailable
        );
    }
    assert_eq!(recorder.lines().len(), 1);
    tokio::time::advance(crate::warning::INTERVAL).await;
    Failure::Broker.log(&warnings, "poll");
    Failure::Broker.log(&warnings, "commit");

    let lines = recorder.lines();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[1].field("operation"), Some("poll"));
    assert_eq!(lines[1].field("suppressed"), Some("3"));
    assert_eq!(lines[2].field("operation"), Some("commit"));
    assert_eq!(lines[2].field("suppressed"), Some("0"));
}

#[rstest]
#[case::ssl(KafkaSecurity::Ssl)]
#[case::sasl_ssl(KafkaSecurity::SaslSsl(credentials(SaslMechanism::Plain)))]
fn a_tls_protocol_trusts_the_ca_file_alone_and_reads_it_at_connect(
    #[case] security: KafkaSecurity,
) {
    let trusting = auth_config(&security, Some("/etc/kafka/ca.crt"));
    let public = auth_config(&security, None);

    assert_eq!(
        trusting.tls_config().and_then(TlsConfig::ca_cert_path),
        Some("/etc/kafka/ca.crt")
    );
    assert_eq!(public.tls_config().and_then(TlsConfig::ca_cert_path), None);
}

#[rstest]
#[case::plaintext(KafkaSecurity::Plaintext)]
#[case::sasl_plaintext(KafkaSecurity::SaslPlaintext(credentials(SaslMechanism::Plain)))]
fn a_protocol_without_tls_has_no_trust_to_set(#[case] security: KafkaSecurity) {
    let config = auth_config(&security, Some("/etc/kafka/ca.crt"));

    assert!(config.tls_config().is_none());
}

#[rstest]
#[case::plaintext(KafkaSecurity::Plaintext, SecurityProtocol::Plaintext)]
#[case::ssl(KafkaSecurity::Ssl, SecurityProtocol::Ssl)]
#[case::sasl_plaintext(
    KafkaSecurity::SaslPlaintext(credentials(SaslMechanism::Plain)),
    SecurityProtocol::SaslPlaintext
)]
#[case::sasl_ssl(
    KafkaSecurity::SaslSsl(credentials(SaslMechanism::Plain)),
    SecurityProtocol::SaslSsl
)]
fn each_security_protocol_has_its_client_protocol(
    #[case] security: KafkaSecurity,
    #[case] expected: SecurityProtocol,
) {
    let config = auth_config(&security, None);

    assert_eq!(config.security_protocol(), &expected);
    assert_eq!(
        config.tls_config().is_some(),
        matches!(expected, SecurityProtocol::Ssl | SecurityProtocol::SaslSsl)
    );
    assert_eq!(
        config.sasl_mechanism().is_some(),
        matches!(
            expected,
            SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
        )
    );
}

#[rstest]
#[case::plain(SaslMechanism::Plain, krafka::auth::SaslMechanism::Plain)]
#[case::scram_sha_256(SaslMechanism::ScramSha256, krafka::auth::SaslMechanism::ScramSha256)]
#[case::scram_sha_512(SaslMechanism::ScramSha512, krafka::auth::SaslMechanism::ScramSha512)]
fn each_sasl_mechanism_has_its_client_mechanism_over_both_protocols(
    #[case] mechanism: SaslMechanism,
    #[case] expected: krafka::auth::SaslMechanism,
) {
    for security in [
        KafkaSecurity::SaslPlaintext(credentials(mechanism)),
        KafkaSecurity::SaslSsl(credentials(mechanism)),
    ] {
        let config = auth_config(&security, None);

        assert_eq!(config.sasl_mechanism(), Some(&expected));
        assert_eq!(
            config.scram_credentials().is_some(),
            mechanism != SaslMechanism::Plain
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_connector_connects_a_handle_with_the_client_id_of_the_settings() {
    let broker = Broker::start();
    let connector = broker.connector();

    let kafka: Kafka = bounded_test(connector.connect()).await.unwrap();
    drop(kafka);

    let clients: Vec<_> = broker
        .fake
        .requests()
        .into_iter()
        .map(|request| request.client_id)
        .collect();
    assert_ne!(clients.len(), 0);
    assert!(
        clients
            .iter()
            .all(|id| id.as_deref() == Some("notification-service"))
    );
}
