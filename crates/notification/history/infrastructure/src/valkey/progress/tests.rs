use std::time::Duration;

use history_domain::{HistoryError, HistoryProgress as _};
use redis::Value;
use test_support::log::LogRecorder;

use super::ValkeyProgress;
use crate::kafka::ConsumerGroup;
use crate::valkey::link::{Failure, ValkeyLink};

const LIMIT: Duration = Duration::from_millis(300);

fn group() -> ConsumerGroup {
    ConsumerGroup::new("notification-history".to_owned()).unwrap()
}

fn on(link: ValkeyLink, refresh: Duration) -> ValkeyProgress {
    ValkeyProgress::new(link, &group(), refresh, Duration::ZERO)
}

fn unreachable_link() -> ValkeyLink {
    ValkeyLink::new(&["redis://127.0.0.1:1".to_owned()], LIMIT, LIMIT).unwrap()
}

fn answering(answers: impl IntoIterator<Item = Result<Value, Failure>>) -> ValkeyProgress {
    on(
        unreachable_link().answering(answers),
        Duration::from_secs(1),
    )
}

fn bulk(text: &str) -> Value {
    Value::BulkString(text.as_bytes().to_vec())
}

#[test]
fn the_mark_lives_three_refresh_periods_under_the_key_of_its_group() {
    let progress = on(unreachable_link(), Duration::from_millis(250));

    assert_eq!(progress.ttl_ms, 750);
    assert_eq!(progress.key, "nh:{progress:notification-history}");
}

#[test]
fn the_mark_lives_one_idle_round_and_a_refresh_when_that_is_longer_than_three_refreshes() {
    let long_wait = ValkeyProgress::new(
        unreachable_link(),
        &group(),
        Duration::from_millis(250),
        Duration::from_secs(2),
    );
    let short_wait = ValkeyProgress::new(
        unreachable_link(),
        &group(),
        Duration::from_millis(250),
        Duration::from_millis(500),
    );
    let at_the_edge = ValkeyProgress::new(
        unreachable_link(),
        &group(),
        Duration::from_millis(250),
        Duration::from_millis(500) - Duration::from_millis(1),
    );

    assert_eq!(long_wait.ttl_ms, 2250);
    assert_eq!(short_wait.ttl_ms, 750);
    assert_eq!(at_the_edge.ttl_ms, 750);
}

#[test]
fn a_wait_that_overflows_the_milliseconds_saturates() {
    let progress = ValkeyProgress::new(
        unreachable_link(),
        &group(),
        Duration::from_secs(1),
        Duration::MAX,
    );

    assert_eq!(progress.ttl_ms, u64::MAX);
}

#[test]
fn a_refresh_that_overflows_the_milliseconds_saturates() {
    let progress = on(unreachable_link(), Duration::MAX);

    assert_eq!(progress.ttl_ms, u64::MAX);
}

#[test]
fn the_requests_name_one_key_and_no_other() {
    let progress = on(unreachable_link(), Duration::from_secs(1));
    let record = super::script::progress_record(&progress.key, 7, 3000);
    let read = super::script::progress_read(&progress.key);

    let super::super::link::Request::Eval(eval) = record else {
        panic!("a script was expected");
    };
    let args: Vec<Vec<u8>> = eval
        .by_hash()
        .args_iter()
        .filter_map(|arg| match arg {
            redis::Arg::Simple(bytes) => Some(bytes.to_vec()),
            redis::Arg::Cursor => None,
            _other => None,
        })
        .collect();
    assert_eq!(args.len(), 6, "EVALSHA, hash, 1, key, position, ttl");
    assert_eq!(args[2], b"1");
    assert_eq!(args[3], progress.key.as_bytes());
    assert_eq!(args[4], b"7");
    assert_eq!(args[5], b"3000");
    assert_eq!(format!("{read:?}"), "Request::Command");
}

#[tokio::test]
async fn an_unreachable_cluster_makes_both_calls_unavailable_within_the_limit() {
    let progress = on(unreachable_link(), Duration::from_secs(1));

    let recorded = tokio::time::timeout(Duration::from_secs(5), progress.record(3))
        .await
        .unwrap();
    let read = tokio::time::timeout(Duration::from_secs(5), progress.processed())
        .await
        .unwrap();

    assert_eq!(recorded, Err(HistoryError::Unavailable));
    assert_eq!(read, Err(HistoryError::Unavailable));
}

#[tokio::test]
async fn a_failed_call_is_logged_with_its_operation_and_reason_and_no_key() {
    let (recorder, _guard) = LogRecorder::install();
    let progress = answering([Err(Failure::Timeout), Err(Failure::Connection)]);

    assert!(progress.record(3).await.is_err());
    assert!(progress.processed().await.is_err());

    let lines: Vec<_> = recorder
        .lines()
        .into_iter()
        .filter(|line| line.target.starts_with("history_infrastructure"))
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].message, "history database call failed");
    assert_eq!(lines[0].field("operation"), Some("progress_record"));
    assert_eq!(lines[0].field("reason"), Some("timeout"));
    assert_eq!(lines[1].field("operation"), Some("progress_read"));
    assert_eq!(lines[1].field("reason"), Some("connection"));
    assert!(
        lines
            .iter()
            .all(|line| !format!("{line:?}").contains("notification-history"))
    );
}

#[tokio::test]
async fn the_answers_of_the_cluster_are_read() {
    let progress = answering([Ok(bulk("12")), Ok(Value::Nil), Ok(bulk("41"))]);

    assert_eq!(progress.record(12).await, Ok(()));
    assert_eq!(progress.processed().await, Ok(None));
    assert_eq!(progress.processed().await, Ok(Some(41)));
}

#[tokio::test]
async fn an_answer_that_is_not_shaped_as_the_script_writes_it_is_unavailable() {
    let progress = answering([
        Ok(Value::Int(1)),
        Ok(Value::Nil),
        Ok(bulk("soon")),
        Ok(Value::Int(1)),
    ]);

    assert_eq!(progress.record(1).await, Err(HistoryError::Unavailable));
    assert_eq!(progress.record(1).await, Err(HistoryError::Unavailable));
    assert_eq!(progress.processed().await, Err(HistoryError::Unavailable));
    assert_eq!(progress.processed().await, Err(HistoryError::Unavailable));
}

#[test]
fn the_debug_text_shows_nothing_of_the_link_or_the_group() {
    let progress = on(unreachable_link(), Duration::from_secs(1));

    assert_eq!(format!("{progress:?}"), "ValkeyProgress { .. }");
}
