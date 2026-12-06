//! Fixtures of the integration tests.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use history_domain::{
    Notification, NotificationId, OccurredAt, OwnerId, ParameterValue, Parameters, TypeCode,
};
use test_support::history::RecordingHistoryMetrics;
use uuid::Uuid;

/// The limit of every awaited call of a test.
pub(crate) const TEST_LIMIT: Duration = Duration::from_secs(60);

/// A user id.
pub(crate) fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

/// A notification id.
pub(crate) fn id(number: u128) -> NotificationId {
    NotificationId::new(Uuid::from_u128(number))
}

/// A notification of `owner` with the id `number`, of the type `order.paid`, that occurred at
/// `at` and has the parameter `orderNumber`.
pub(crate) fn notification(owner_name: &str, number: u128, at: &str) -> Notification {
    Notification {
        id: id(number),
        owner: owner(owner_name),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse(at.to_owned()).unwrap(),
        parameters: Parameters::new(BTreeMap::from([(
            "orderNumber".to_owned(),
            ParameterValue::number(number.to_string()).unwrap(),
        )]))
        .unwrap(),
        read: false,
        event_id: None,
        project_id: None,
    }
}

// ---- Kafka -------------------------------------------------------------------------------------

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher as _;

use history_infrastructure::kafka::{KafkaSecurity, KafkaSettings, SaslCredentials, SaslMechanism};
use krafka::Kafka;
use krafka::admin::{CreateTopicsOptions, DeleteTopicsOptions, NewTopic};
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::producer::{Acks, Record};

/// The request time-out of the adapters: generous, so a call that must succeed does not depend on
/// the speed of the machine.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// The connect time-out of the adapters.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Bootstrap address that nothing listens on: the "unreachable broker" case.
pub(crate) const DEAD_BOOTSTRAP_SERVERS: &str = "127.0.0.1:1";

/// A broker that accepts every connection and never answers: the listener is bound, so a connect
/// starts and nothing reads. Its time-outs are short, so that the tests that wait for them are
/// quick; the connect time-out is the request time-out, the most the client accepts.
pub(crate) struct BlackHole {
    listener: std::net::TcpListener,
}

impl BlackHole {
    pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
    pub(crate) const FETCH_WAIT: Duration = Duration::from_millis(500);

    #[expect(
        clippy::disallowed_methods,
        reason = "the black hole is a socket of an integration test"
    )]
    pub(crate) fn start() -> Self {
        Self {
            listener: std::net::TcpListener::bind("127.0.0.1:0").unwrap(),
        }
    }

    /// The plaintext settings of a client of the black hole.
    pub(crate) fn settings(&self) -> KafkaSettings {
        KafkaSettings {
            bootstrap_servers: self.listener.local_addr().unwrap().to_string(),
            request_timeout: Self::REQUEST_TIMEOUT,
            connect_timeout: Self::REQUEST_TIMEOUT,
            fetch_wait: Self::FETCH_WAIT,
            ..Cluster::Plain.settings("notifications")
        }
    }
}

/// The SCRAM user of the TLS test broker, created by its health check.
const TLS_USER: &str = "notification-service";

/// The brokers of the test stack: the plaintext one, and the one with a `SASL_SSL` listener whose
/// certificate a private authority signed.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Cluster {
    Plain,
    PrivateCa,
}

#[expect(
    clippy::disallowed_methods,
    reason = "the brokers of the test stack are described by the environment"
)]
fn variable(name: &str) -> String {
    std::env::var(name)
        .unwrap_or_else(|_| panic!("{name} is not set; run the tests through `make`"))
}

/// The password of the SCRAM user of the TLS test broker.
pub(crate) fn tls_password() -> String {
    variable("KAFKA_TLS_TEST_PASSWORD")
}

/// The PEM file of a certificate authority of the TLS test broker: `ca.pem` signed its
/// certificate, `other-ca.pem` did not.
pub(crate) fn certificate(name: &str) -> String {
    let path = std::path::Path::new(&variable("KAFKA_TLS_TEST_DIR")).join(name);
    assert!(
        path.is_file(),
        "{} is missing; run `make ensure-kafka`",
        path.display()
    );
    path.to_str().unwrap().to_owned()
}

/// The SCRAM-SHA-512 credentials of the TLS test broker's user with `password`.
pub(crate) fn credentials(password: &str) -> SaslCredentials {
    SaslCredentials {
        mechanism: SaslMechanism::ScramSha512,
        username: TLS_USER.to_owned(),
        password: password.to_owned(),
    }
}

impl Cluster {
    fn bootstrap_servers(self) -> String {
        match self {
            Self::Plain => variable("KAFKA_BOOTSTRAP_SERVERS"),
            Self::PrivateCa => variable("KAFKA_TLS_TEST_BOOTSTRAP_SERVERS"),
        }
    }

    fn client_security(self) -> AuthConfig {
        match self {
            Self::Plain => AuthConfig::plaintext(),
            Self::PrivateCa => AuthConfig::sasl_scram_sha512(TLS_USER, tls_password())
                .with_tls(TlsConfig::new().with_ca_cert(certificate("ca.pem"))),
        }
    }

    /// The settings of adapters of `topic` on this broker; the private-CA broker is read over
    /// `SASL_SSL` with SCRAM-SHA-512 and trusts `ca.pem` alone.
    pub(crate) fn settings(self, topic: &str) -> KafkaSettings {
        let (security, tls_ca_file) = match self {
            Self::Plain => (KafkaSecurity::Plaintext, None),
            Self::PrivateCa => (
                KafkaSecurity::SaslSsl(credentials(&tls_password())),
                Some(certificate("ca.pem")),
            ),
        };
        KafkaSettings {
            bootstrap_servers: self.bootstrap_servers(),
            topic: topic.to_owned(),
            client_id: "history-integration".to_owned(),
            security,
            tls_ca_file,
            request_timeout: REQUEST_TIMEOUT,
            connect_timeout: CONNECT_TIMEOUT,
            fetch_wait: Duration::from_millis(500),
        }
    }
}

/// Awaits `future` within [`TEST_LIMIT`].
pub(crate) async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TEST_LIMIT, future)
        .await
        .expect("the call must end on its own")
}

/// A name no other test and no earlier run uses: the test's name and a random number of the
/// process (std's hash seed), so parallel and repeated runs never share a topic or a group.
pub(crate) fn unique_name(test: &str) -> String {
    let random = RandomState::new().hash_one(test);
    format!("history-it.{test}.{random:016x}")
}

/// A topic of one test, created on the broker of the test stack; [`TestTopic::delete`] removes it.
pub(crate) struct TestTopic {
    pub(crate) name: String,
    pub(crate) cluster: Cluster,
    kafka: Kafka,
}

impl TestTopic {
    /// Creates a topic of one partition named after `test`.
    pub(crate) async fn create(cluster: Cluster, test: &str) -> Self {
        let name = unique_name(test);
        let kafka = bounded(
            Kafka::builder(cluster.bootstrap_servers())
                .client_id("history-integration-admin")
                .security(cluster.client_security())
                .request_timeout(REQUEST_TIMEOUT)
                .connect(),
        )
        .await
        .unwrap();
        let created = bounded(kafka.admin().create_topics(
            [NewTopic::new(name.as_str(), 1, 1).unwrap()],
            CreateTopicsOptions::default(),
        ))
        .await
        .unwrap();
        created[&name].clone().unwrap();
        Self {
            name,
            cluster,
            kafka,
        }
    }

    /// The settings of the adapters of this topic.
    pub(crate) fn settings(&self) -> KafkaSettings {
        self.cluster.settings(&self.name)
    }

    /// Produces each value as one record of partition 0, `acks` all.
    pub(crate) async fn produce(&self, values: &[String]) {
        let producer = bounded(
            self.kafka
                .producer()
                .acks(Acks::All)
                .linger(Duration::ZERO)
                .build(),
        )
        .await
        .unwrap();
        let mut deliveries = Vec::with_capacity(values.len());
        for value in values {
            let record = Record::new(self.name.as_str(), value.clone().into_bytes()).partition(0);
            deliveries.push(bounded(producer.enqueue(record)).await.unwrap());
        }
        for delivery in deliveries {
            assert_eq!(bounded(delivery).await.unwrap().partition, 0);
        }
        bounded(producer.close()).await.unwrap();
        drop(producer);
    }

    /// Writes `committed` in a transaction that is committed and then `aborted` in one that is
    /// aborted, both to partition 0 through a transactional producer, so that the last offsets of
    /// the topic are a commit marker, an aborted record and an abort marker.
    pub(crate) async fn produce_transactions(&self, committed: &[String], aborted: &[String]) {
        let producer = bounded(
            self.kafka
                .producer()
                .linger(Duration::ZERO)
                .transaction_timeout(Duration::from_secs(60))
                .delivery_timeout(Duration::from_secs(45))
                .build_transactional(self.name.as_str()),
        )
        .await
        .unwrap();
        for (values, commit) in [(committed, true), (aborted, false)] {
            producer.begin().unwrap();
            for value in values {
                let record =
                    Record::new(self.name.as_str(), value.clone().into_bytes()).partition(0);
                assert_eq!(bounded(producer.send(record)).await.unwrap().partition, 0);
            }
            if commit {
                bounded(producer.commit()).await.unwrap();
            } else {
                bounded(producer.abort()).await.unwrap();
            }
        }
        bounded(producer.close()).await.unwrap();
        drop(producer);
    }

    /// The end of partition 0 once no transaction is open: the last stable offset, which is the
    /// next offset after the last marker. A transaction's commit or abort returns before the
    /// broker has written its marker, so the last stable offset is read until it equals the high
    /// watermark; the wait ends at the limit of [`bounded`], never on a sleep that guesses.
    pub(crate) async fn tail(&self) -> u64 {
        loop {
            let stable = self.end_offset(true).await;
            if stable == self.end_offset(false).await {
                return stable;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The end of partition 0 as the broker reports it, to the last stable offset or to the
    /// high watermark.
    async fn end_offset(&self, read_committed: bool) -> u64 {
        let partition = krafka::admin::TopicPartition::new(self.name.as_str(), 0);
        let listed = bounded(self.kafka.admin().list_offsets(
            [(partition.clone(), krafka::admin::OffsetSpec::Latest)],
            krafka::admin::ListOffsetsOptions::default().read_committed(read_committed),
        ))
        .await
        .unwrap();
        u64::try_from(listed[&partition].clone().unwrap().offset).unwrap()
    }

    /// The values of the first `count` records of partition 0, read without a group.
    pub(crate) async fn read(&self, count: usize) -> Vec<String> {
        let consumer = bounded(self.kafka.consumer_without_group().build())
            .await
            .unwrap();
        bounded(consumer.assign(&self.name, vec![0])).await.unwrap();
        bounded(consumer.seek_to_beginning(&self.name, 0))
            .await
            .unwrap();
        let mut values = Vec::new();
        for _ in 0..60 {
            let records = bounded(consumer.poll(Duration::from_millis(500)))
                .await
                .unwrap();
            values.extend(
                records
                    .into_iter()
                    .map(|record| String::from_utf8(record.value.unwrap().to_vec()).unwrap()),
            );
            if values.len() >= count {
                break;
            }
        }
        bounded(consumer.close()).await.unwrap();
        drop(consumer);
        values
    }

    /// Removes the topic.
    pub(crate) async fn delete(&self) {
        bounded(
            self.kafka
                .admin()
                .delete_topics([self.name.as_str()], DeleteTopicsOptions::default()),
        )
        .await
        .unwrap();
    }
}

/// The values `prefix-0` to `prefix-(count - 1)`.
pub(crate) fn numbered(prefix: &str, count: usize) -> Vec<String> {
    (0..count)
        .map(|index| format!("{prefix}-{index}"))
        .collect()
}

// ---- Valkey ------------------------------------------------------------------------------------

use std::sync::atomic::{AtomicU64, Ordering};

use history_infrastructure::{ValkeyLink, ValkeyNotificationRepository};
use test_support::clock::SettableClock;

/// The seeds of the test cluster: `VALKEY_URLS`, as the development stack describes them.
pub(crate) fn valkey_urls() -> Vec<String> {
    variable("VALKEY_URLS")
        .split(',')
        .map(str::to_owned)
        .collect()
}

/// The time of the clock of the Valkey tests: 2026-12-01T12:00:00Z.
pub(crate) fn valkey_now() -> std::time::SystemTime {
    std::time::UNIX_EPOCH
        .checked_add(Duration::from_hours(498_924))
        .unwrap()
}

/// The oldest event a store keeps at [`valkey_now`] with a day to live.
pub(crate) fn valkey_floor() -> std::time::SystemTime {
    valkey_now().checked_sub(Duration::from_hours(24)).unwrap()
}

/// [`valkey_now`] and `hours` later.
pub(crate) fn valkey_later(hours: u64) -> std::time::SystemTime {
    valkey_now()
        .checked_add(Duration::from_hours(hours))
        .unwrap()
}

/// A name that no other test and no earlier run of the suite uses: the tests never flush the cluster,
/// they only use fresh owners.
pub(crate) fn fresh(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let salt = RandomState::new().hash_one(NEXT.fetch_add(1, Ordering::Relaxed));
    format!("{prefix}-{salt:016x}")
}

/// A store over the cluster, seeded by `urls`, with the clock at [`valkey_now`] and the policy
/// `ttl` and `cap`.
pub(crate) fn valkey_repository(
    urls: &[String],
    ttl: Duration,
    cap: u32,
) -> (
    ValkeyNotificationRepository,
    RecordingHistoryMetrics,
    SettableClock,
) {
    let link = ValkeyLink::new(urls, Duration::from_secs(5), Duration::from_secs(5)).unwrap();
    let metrics = RecordingHistoryMetrics::new();
    let clock = SettableClock::at(valkey_now());
    let repository = ValkeyNotificationRepository::new(
        link,
        ttl,
        cap,
        Arc::new(clock.clone()),
        Arc::new(metrics.clone()),
    );
    (repository, metrics, clock)
}

/// [`valkey_repository`] whose epoch candidate is always `epoch`.
pub(crate) fn valkey_repository_with_epoch(
    urls: &[String],
    ttl: Duration,
    cap: u32,
    epoch: history_domain::Epoch,
) -> (ValkeyNotificationRepository, SettableClock) {
    let link = ValkeyLink::new(urls, Duration::from_secs(5), Duration::from_secs(5)).unwrap();
    let clock = SettableClock::at(valkey_now());
    let repository = ValkeyNotificationRepository::new(
        link,
        ttl,
        cap,
        Arc::new(clock.clone()),
        Arc::new(RecordingHistoryMetrics::new()),
    )
    .with_epochs(Arc::new(move || epoch));
    (repository, clock)
}

/// [`notification`] that arrived under the Kafka id `key` and, when `project` is given, belongs to
/// that project.
pub(crate) fn keyed(
    owner_name: &str,
    number: u128,
    at: &str,
    key: u64,
    project: Option<&str>,
) -> Notification {
    Notification {
        event_id: Some(key),
        project_id: project.map(owner),
        ..notification(owner_name, number, at)
    }
}
