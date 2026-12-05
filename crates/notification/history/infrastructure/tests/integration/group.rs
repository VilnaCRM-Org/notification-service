//! The consumer group against the brokers of the test stack: the plaintext one, and the one with a
//! `SASL_SSL` listener whose certificate a private authority signed.

use std::sync::Arc;
use std::time::Duration;

use history_domain::{EventSource as _, HistoryError, SourceRecord};
use history_infrastructure::GroupSource;
use history_infrastructure::kafka::{BatchMax, ConsumerGroup, KafkaSecurity, KafkaSettings};
use test_support::history::{HistoryMetricCall, RecordingHistoryMetrics};
use test_support::log::{LogLine, LogRecorder};
use tokio::time::Instant;

use crate::support::{
    BlackHole, Cluster, DEAD_BOOTSTRAP_SERVERS, REQUEST_TIMEOUT, TestTopic, bounded, certificate,
    credentials, numbered, unique_name,
};

fn group_of(test: &str) -> ConsumerGroup {
    ConsumerGroup::new(unique_name(test)).unwrap()
}

fn source(
    settings: KafkaSettings,
    group: ConsumerGroup,
    batch_max: u32,
) -> (GroupSource, RecordingHistoryMetrics) {
    let metrics = RecordingHistoryMetrics::new();
    let source = GroupSource::new(
        settings,
        group,
        BatchMax::new(batch_max).unwrap(),
        Arc::new(metrics.clone()),
    );
    (source, metrics)
}

fn values(records: &[SourceRecord]) -> Vec<String> {
    records
        .iter()
        .map(|record| String::from_utf8(record.value.clone().unwrap()).unwrap())
        .collect()
}

/// Polls until a poll returns records: the first polls only join the group.
async fn poll_some(source: &mut GroupSource, max: usize) -> Vec<String> {
    for _ in 0..120 {
        let records = bounded(source.poll(max)).await.unwrap();
        if !records.is_empty() {
            return values(&records);
        }
    }
    panic!("the group read nothing");
}

/// The warnings of the adapter; the client logs too.
fn failures(recorder: &LogRecorder) -> Vec<LogLine> {
    recorder
        .lines()
        .into_iter()
        .filter(|line| line.target.starts_with("history_infrastructure"))
        .collect()
}

#[tokio::test]
async fn a_new_group_reads_from_the_earliest_offset_in_batches_and_resumes_after_the_commit() {
    let topic = TestTopic::create(Cluster::Plain, "group-resume").await;
    topic.produce(&numbered("record", 5)).await;
    let group = group_of("group-resume");
    let (mut first, metrics) = source(topic.settings(), group.clone(), 2);

    let one = poll_some(&mut first, 10).await;
    let lag_after_the_first_poll = metrics.calls().last().copied();
    bounded(first.commit()).await.unwrap();
    let two = poll_some(&mut first, 10).await;
    drop(first);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (mut second, _) = source(topic.settings(), group.clone(), 2);
    let again = poll_some(&mut second, 10).await;
    bounded(second.commit()).await.unwrap();
    let last = poll_some(&mut second, 10).await;
    bounded(second.commit()).await.unwrap();
    drop(second);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (mut third, _) = source(topic.settings(), group, 2);
    let nothing = bounded(third.poll(10)).await.unwrap();

    assert_eq!(one, numbered("record", 2));
    assert_eq!(
        lag_after_the_first_poll,
        Some(HistoryMetricCall::ConsumerLag(5))
    );
    assert_eq!(two, ["record-2", "record-3"]);
    assert_eq!(again, two, "the uncommitted batch comes again");
    assert_eq!(last, ["record-4"]);
    assert_eq!(nothing, Vec::new());
    drop(third);
    topic.delete().await;
    drop(topic);
}

/// Polls until the position of the source reaches `target`, or panics.
async fn position_reaches(source: &mut GroupSource, target: u64) -> u64 {
    for _ in 0..120 {
        assert_eq!(bounded(source.poll(10)).await.unwrap(), Vec::new());
        if source.position() == Some(target) {
            return target;
        }
    }
    panic!("the position stayed at {:?}", source.position());
}

#[tokio::test]
async fn the_position_of_an_idle_consumer_passes_the_markers_and_an_aborted_record_to_the_tail() {
    let topic = TestTopic::create(Cluster::Plain, "group-markers").await;
    topic
        .produce_transactions(&numbered("kept", 1), &numbered("aborted", 1))
        .await;
    let tail = bounded(topic.tail()).await;
    let (mut source, _) = source(topic.settings(), group_of("group-markers"), 10);

    let seen = poll_some(&mut source, 10).await;
    bounded(source.commit()).await.unwrap();
    let committed = source.position();
    let reached = position_reaches(&mut source, tail).await;

    assert_eq!(seen, ["kept-0"]);
    assert_eq!(
        tail, 4,
        "a record, its marker, an aborted record, its marker"
    );
    assert_eq!(
        committed,
        Some(1),
        "a commit is the offset after the record"
    );
    assert_eq!(reached, tail);
    drop(source);
    topic.delete().await;
    drop(topic);
}

#[tokio::test]
async fn a_broker_that_nothing_listens_on_is_unavailable_within_the_request_timeout() {
    let (recorder, _guard) = LogRecorder::install();
    let settings = KafkaSettings {
        bootstrap_servers: DEAD_BOOTSTRAP_SERVERS.to_owned(),
        ..Cluster::Plain.settings("notifications")
    };
    let (mut source, _) = source(settings, group_of("group-dead"), 500);
    let started = Instant::now();

    let result = bounded(source.poll(10)).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert!(
        started.elapsed() < REQUEST_TIMEOUT,
        "{:?}",
        started.elapsed()
    );
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("operation"), Some("poll"));
    assert!(matches!(
        lines[0].field("reason"),
        Some("broker" | "timeout")
    ));
}

#[tokio::test]
async fn a_topic_is_read_over_sasl_ssl_with_scram_and_a_private_ca() {
    let topic = TestTopic::create(Cluster::PrivateCa, "group-private-ca").await;
    topic.produce(&numbered("record", 3)).await;
    let (mut source, _) = source(topic.settings(), group_of("group-private-ca"), 500);

    let seen = poll_some(&mut source, 10).await;
    bounded(source.commit()).await.unwrap();

    assert_eq!(seen, numbered("record", 3));
    drop(source);
    topic.delete().await;
    drop(topic);
}

/// The reason that the one warning of a poll names, with the test's secrets absent from the log.
async fn refusal_of(settings: KafkaSettings, test: &str) -> String {
    let (recorder, _guard) = LogRecorder::install();
    let (mut source, _) = source(settings, group_of(test), 500);

    let result = bounded(source.poll(10)).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    let printed = format!("{lines:?} {source:?}");
    assert!(
        !printed.contains(&crate::support::tls_password()),
        "{printed}"
    );
    lines[0].field("reason").unwrap().to_owned()
}

fn trusting(ca_file: &str) -> KafkaSettings {
    KafkaSettings {
        tls_ca_file: Some(ca_file.to_owned()),
        ..Cluster::PrivateCa.settings("notifications")
    }
}

#[tokio::test]
async fn a_ca_file_that_did_not_sign_the_broker_is_a_tls_refusal() {
    let reason = refusal_of(trusting(&certificate("other-ca.pem")), "group-other-ca").await;

    assert_eq!(reason, "tls");
}

#[tokio::test]
async fn the_public_roots_do_not_trust_the_private_authority() {
    let settings = KafkaSettings {
        tls_ca_file: None,
        ..Cluster::PrivateCa.settings("notifications")
    };

    assert_eq!(refusal_of(settings, "group-public-roots").await, "tls");
}

#[tokio::test]
async fn a_missing_ca_file_is_a_tls_refusal() {
    let missing = std::env::temp_dir().join(format!("{}.pem", unique_name("group-missing-ca")));

    let reason = refusal_of(trusting(missing.to_str().unwrap()), "group-missing-ca").await;

    assert_eq!(reason, "tls");
}

#[tokio::test]
async fn wrong_credentials_are_a_credentials_refusal_and_never_a_tls_one() {
    let mut wrong_password = Cluster::PrivateCa.settings("notifications");
    // A password derived from the real one, so that no credential is written in the source.
    let wrong = format!("{}-wrong", crate::support::tls_password());
    wrong_password.security = KafkaSecurity::SaslSsl(credentials(&wrong));
    let mut unknown_user = Cluster::PrivateCa.settings("notifications");
    let mut login = credentials(&crate::support::tls_password());
    "no-such-user".clone_into(&mut login.username);
    unknown_user.security = KafkaSecurity::SaslSsl(login);

    assert_eq!(
        refusal_of(wrong_password, "group-wrong-password").await,
        "credentials"
    );
    assert_eq!(
        refusal_of(unknown_user, "group-unknown-user").await,
        "credentials"
    );
}

#[tokio::test]
async fn a_broker_that_accepts_and_never_answers_fails_the_first_poll_within_the_limits() {
    let hole = BlackHole::start();
    let (mut source, _) = source(hole.settings(), group_of("group-black-hole"), 500);
    let started = Instant::now();

    let result = bounded(source.poll(10)).await;

    let limit = BlackHole::REQUEST_TIMEOUT.saturating_add(BlackHole::FETCH_WAIT);
    assert_eq!(result, Err(HistoryError::Unavailable));
    assert!(
        started.elapsed() < limit.saturating_add(Duration::from_secs(1)),
        "{:?}",
        started.elapsed()
    );
    drop(source);
    drop(hole);
}

#[tokio::test]
async fn an_idle_topic_is_an_empty_round_for_longer_than_twice_the_request_timeout() {
    let topic = TestTopic::create(Cluster::Plain, "group-idle").await;
    let settings = KafkaSettings {
        request_timeout: Duration::from_secs(3),
        connect_timeout: Duration::from_secs(3),
        ..topic.settings()
    };
    let idle_for = settings.request_timeout.saturating_mul(3);
    let (recorder, _guard) = LogRecorder::install();
    let (mut source, _) = source(settings, group_of("group-idle"), 500);
    let started = Instant::now();

    let mut rounds = Vec::new();
    while started.elapsed() < idle_for {
        rounds.push(bounded(source.poll(10)).await);
    }

    assert!(rounds.len() >= 4, "{}", rounds.len());
    assert!(rounds.iter().all(|round| *round == Ok(Vec::new())));
    assert_eq!(failures(&recorder), Vec::new());
    drop(source);
    topic.delete().await;
    drop(topic);
}
