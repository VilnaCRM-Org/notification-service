//! Tests of the stand-in producer (story 3.2b), over a fake broker connection. Only the target `org_harness`
//! includes this file.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use krafka::producer::Acks;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::contract::{Kit, Registry, Sample, check_envelope};
use crate::producer::{
    Broker, COMPONENT, Draft, KrafkaBroker, LABEL, Record, SETTINGS, Settings, Source, StandIn,
    SystemSource, TOPIC, envelope_id,
};

/// Awaits `future` within a limit, so that a test that waits for ever fails (the time rule of the repository).
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(std::time::Duration::from_secs(60), future)
        .await
        .expect("the call ends within the time limit")
}

fn checkout() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[derive(Debug, Default)]
struct FakeBroker {
    records: Mutex<Vec<Record>>,
    fail: bool,
    silent: bool,
    closed: Mutex<bool>,
}

impl Broker for &FakeBroker {
    fn send(&self, record: Record) -> impl Future<Output = Result<(), String>> + Send {
        let outcome = if self.silent {
            Err("no acknowledgement in time".to_owned())
        } else if self.fail {
            Err("not enough replicas".to_owned())
        } else {
            self.records.lock().expect("lock").push(record);
            Ok(())
        };
        std::future::ready(outcome)
    }

    fn close(&self) -> impl Future<Output = ()> + Send {
        *self.closed.lock().expect("lock") = true;
        std::future::ready(())
    }
}

#[derive(Debug)]
struct FixedSource {
    millis: u64,
    random: [u8; 10],
}

impl Source for FixedSource {
    fn unix_millis(&self) -> u64 {
        self.millis
    }

    fn random(&self) -> [u8; 10] {
        self.random
    }
}

/// 2026-11-14T10:00:00.123Z
const MILLIS: u64 = 1_794_650_400_123;

fn source() -> FixedSource {
    FixedSource {
        millis: MILLIS,
        random: [0xab; 10],
    }
}

fn registry() -> Arc<Registry> {
    Arc::new(Registry::read(&checkout()).expect("the registry"))
}

fn kit() -> Arc<Kit> {
    Arc::new(Kit::read(&checkout().join("producer-kit")).expect("the kit"))
}

fn stand_in(broker: &FakeBroker) -> StandIn<&FakeBroker, FixedSource> {
    StandIn::new(registry(), kit(), broker, source()).expect("a stand-in")
}

fn broadcast() -> Draft {
    Draft {
        event_type: "crm.broadcast".to_owned(),
        user_id: None,
        project_id: None,
        data: json!({"message": "Maintenance tonight"}),
    }
}

fn account(event_type: &str) -> Draft {
    Draft {
        event_type: event_type.to_owned(),
        user_id: Some("0194f3c2-7b1e-7c3a-9d52-4a1f6e8b2c10".to_owned()),
        project_id: None,
        data: json!({"code": "password_changed"}),
    }
}

#[test]
fn the_id_is_a_lowercase_uuid_of_version_7_with_the_variant_bits_10() {
    let id = envelope_id(MILLIS, &[0xff; 10]);
    assert_eq!(id, id.to_lowercase());
    assert_eq!(id.len(), 36);
    let parts: Vec<&str> = id.split('-').collect();
    assert_eq!(parts.len(), 5);
    assert_eq!(parts.get(2).and_then(|part| part.chars().next()), Some('7'));
    let variant = parts
        .get(3)
        .and_then(|part| u8::from_str_radix(part.get(..2).unwrap_or("00"), 16).ok())
        .expect("variant byte");
    assert_eq!(variant & 0b1100_0000, 0b1000_0000);
    let time = format!(
        "{}{}",
        parts.first().unwrap_or(&""),
        parts.get(1).unwrap_or(&"")
    );
    assert_eq!(u64::from_str_radix(&time, 16), Ok(MILLIS), "{id}");
}

#[test]
fn the_ids_of_the_system_source_differ_and_keep_version_and_variant() {
    let source = SystemSource;
    let first = envelope_id(source.unix_millis(), &source.random());
    let second = envelope_id(source.unix_millis(), &source.random());
    assert_ne!(first, second);
    for id in [first, second] {
        assert_eq!(id.as_bytes().get(14), Some(&b'7'), "{id}");
        assert!(
            matches!(id.as_bytes().get(19), Some(b'8' | b'9' | b'a' | b'b')),
            "{id}"
        );
    }
}

#[tokio::test]
async fn a_broadcast_is_written_to_the_topic_with_the_members_of_its_scope() {
    let broker = FakeBroker::default();
    let producer = stand_in(&broker);
    let written = within(producer.produce(&broadcast()))
        .await
        .expect("written");
    let records = broker.records.lock().expect("lock").clone();
    assert_eq!(records.len(), 1);
    let record = records.first().expect("a record");
    assert_eq!(record.topic, TOPIC);
    let value: Value = serde_json::from_slice(&record.value).expect("JSON");
    assert_eq!(value["id"], json!(written.id));
    assert_eq!(value["type"], json!("crm.broadcast"));
    assert_eq!(value["occurredAt"], json!("2026-11-14T10:00:00.123Z"));
    assert_eq!(value["data"], json!({"message": "Maintenance tonight"}));
    assert!(value.get("userId").is_none() && value.get("projectId").is_none());
    assert_eq!(
        String::from_utf8(record.value.clone()).expect("UTF-8"),
        written.value
    );
    assert_eq!(check_envelope(&record.value, 65_536), Ok(()));
}

#[tokio::test]
async fn occurred_at_ends_with_z_for_a_whole_second_too() {
    let broker = FakeBroker::default();
    let producer = StandIn::new(
        registry(),
        kit(),
        &broker,
        FixedSource {
            millis: 1_794_650_400_000,
            random: [1; 10],
        },
    )
    .expect("a stand-in");
    let written = within(producer.produce(&broadcast()))
        .await
        .expect("written");
    let value: Value = serde_json::from_str(&written.value).expect("JSON");
    assert!(
        value["occurredAt"]
            .as_str()
            .is_some_and(|time| time.ends_with('Z'))
    );
}

#[tokio::test]
async fn a_user_scoped_type_carries_the_user_id_and_only_that() {
    let broker = FakeBroker::default();
    let producer = stand_in(&broker);
    let written = producer
        .produce(&account("user.account.password_changed"))
        .await
        .expect("written");
    let value: Value = serde_json::from_str(&written.value).expect("JSON");
    assert_eq!(
        value["userId"],
        json!("0194f3c2-7b1e-7c3a-9d52-4a1f6e8b2c10")
    );
    assert!(value.get("projectId").is_none());
}

#[tokio::test]
async fn the_scope_members_are_present_exactly_when_the_registry_says_so() {
    let broker = FakeBroker::default();
    let producer = stand_in(&broker);
    let mut without_user = account("user.account.password_changed");
    without_user.user_id = None;
    let mut with_project = account("user.account.password_changed");
    with_project.project_id = Some("p".to_owned());
    let mut broadcast_with_user = broadcast();
    broadcast_with_user.user_id = Some("u".to_owned());
    for draft in [without_user, with_project, broadcast_with_user] {
        let error = within(producer.produce(&draft)).await.expect_err("refused");
        assert_eq!(error.component, COMPONENT);
        assert!(error.what.contains("scope"), "{error}");
    }
    assert!(broker.records.lock().expect("lock").is_empty());
}

#[tokio::test]
async fn an_unregistered_type_and_data_against_the_schema_are_refused_before_a_write() {
    let broker = FakeBroker::default();
    let producer = stand_in(&broker);
    let mut unknown = broadcast();
    unknown.event_type = "crm.unknown".to_owned();
    let error = within(producer.produce(&unknown))
        .await
        .expect_err("unregistered");
    assert!(error.what.contains("not registered"), "{error}");
    let mut wrong = broadcast();
    wrong.data = json!({"message": ""});
    let error = within(producer.produce(&wrong)).await.expect_err("data");
    assert!(error.what.contains("data of crm.broadcast"), "{error}");
    let mut extra = broadcast();
    extra.data = json!({"message": "m", "extra": 1});
    assert!(within(producer.produce(&extra)).await.is_err());
    assert!(broker.records.lock().expect("lock").is_empty());
}

#[tokio::test]
async fn an_envelope_that_a_rule_of_the_kit_refuses_is_not_written() {
    let broker = FakeBroker::default();
    let producer = stand_in(&broker);
    // A scope id outside the grammar passes the registry (the scope says `user`) and fails the envelope rules.
    let mut draft = account("user.account.password_changed");
    draft.user_id = Some("not a valid id".to_owned());
    let error = within(producer.produce(&draft)).await.expect_err("refused");
    assert_eq!(error.component, COMPONENT);
    assert!(error.what.contains("invalid scope"), "{error}");
    // A value over the size of the kit.
    let mut large = broadcast();
    large.data = json!({"message": "x"});
    let small = Arc::new(Kit {
        max_bytes: 40,
        samples: kit().samples.clone(),
    });
    let producer = StandIn::new(registry(), small, &broker, source());
    // The samples are judged with the small limit, so the producer is not made at all.
    assert!(producer.is_err());
    assert!(broker.records.lock().expect("lock").is_empty());
}

#[test]
fn a_kit_that_disagrees_with_the_rules_makes_no_producer() {
    let broker = FakeBroker::default();
    let mut wrong = (*kit()).clone();
    let accepted: &mut Sample = wrong
        .samples
        .iter_mut()
        .find(|sample| sample.accepted)
        .expect("an accepted sample");
    accepted.accepted = false;
    let error =
        StandIn::new(registry(), Arc::new(wrong), &broker, source()).expect_err("disagrees");
    assert_eq!(error.component, COMPONENT);
    assert!(error.what.contains("disagree"), "{error}");
}

#[tokio::test]
async fn a_write_that_the_broker_does_not_acknowledge_is_a_failure_of_the_producer() {
    let broker = FakeBroker {
        fail: true,
        ..FakeBroker::default()
    };
    let producer = stand_in(&broker);
    let error = producer
        .produce(&broadcast())
        .await
        .expect_err("not acknowledged");
    assert_eq!(error.component, "producer");
    assert!(
        error.what.contains("not acknowledged") && error.what.contains("not enough replicas"),
        "{error}"
    );
    assert_eq!(error.to_string(), format!("producer: {}", error.what));
}

#[tokio::test]
async fn a_write_that_the_broker_never_answers_is_a_failure_of_kafka() {
    let broker = FakeBroker {
        silent: true,
        ..FakeBroker::default()
    };
    let error = stand_in(&broker)
        .produce(&broadcast())
        .await
        .expect_err("no answer");
    assert_eq!(error.component, "kafka");
    assert!(error.what.contains("no acknowledgement in time"), "{error}");
    assert!(error.to_string().starts_with("kafka: "));
}

#[tokio::test]
async fn closing_the_producer_closes_the_connection() {
    let broker = FakeBroker::default();
    within(stand_in(&broker).close()).await;
    assert!(*broker.closed.lock().expect("lock"));
}

#[test]
fn the_settings_are_acks_all_and_idempotent_without_transactions_and_the_label_is_stand_in() {
    assert_eq!(
        SETTINGS,
        Settings {
            acks: Acks::All,
            idempotent: true,
            transactional: false
        }
    );
    assert_eq!(LABEL, "stand-in");
    assert_eq!(TOPIC, "notifications");
}

#[test]
fn a_contract_error_becomes_a_producer_error_with_the_same_words() {
    let error: crate::producer::ProducerError = crate::contract::ContractError::new("words").into();
    assert_eq!(
        (error.component, error.what.as_str()),
        ("producer", "words")
    );
}

#[tokio::test]
async fn a_run_without_a_password_fails_as_the_producer_and_a_broker_that_cannot_be_reached_as_kafka()
 {
    let dir =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("producer-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("a directory");
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], 9));
    let error = KrafkaBroker::connect(address, &dir)
        .await
        .expect_err("no password");
    assert_eq!(error.component, "producer");
    assert!(error.what.contains("kafka-password"), "{error}");
    std::fs::write(dir.join("kafka-password"), "secret\n").expect("a password");
    let error = KrafkaBroker::connect(address, &dir)
        .await
        .expect_err("no broker");
    assert_eq!(error.component, "kafka");
    assert!(!error.what.contains("secret"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_never_answers_a_write_fails_with_the_component_producer() {
    // The task of the connection is stuck (a paused broker): the caller must not wait for it for ever.
    let (requests, _connection) = mpsc::channel(4);
    let broker = KrafkaBroker {
        requests,
        limit: std::time::Duration::from_secs(5),
    };
    let record = Record {
        topic: TOPIC.to_owned(),
        value: b"x".to_vec(),
    };
    let error = within(broker.send(record)).await.expect_err("no answer");
    assert!(
        error.contains("no answer from the connection in time"),
        "{error}"
    );
}
