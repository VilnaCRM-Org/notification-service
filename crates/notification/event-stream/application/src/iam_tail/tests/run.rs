//! The loop around the rounds of the IAM tail.

use super::*;

async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_loop_pauses_after_a_failed_round_and_not_after_a_successful_one() {
    let h = harness();
    let retry = Duration::from_secs(5);
    h.probe.push_partition_count(Err(unavailable("down")));
    h.script_start(0, 20, Some(10));
    h.reader.push_fetch(Ok(batch(vec![], 10)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    let probe = h.probe.clone();
    let (_stop, stopping) = watch::channel(false);
    let task = tokio::spawn(h.tail.run(retry, stopping));

    tokio::task::yield_now().await;
    assert_eq!(probe.calls(), vec![ProbeCall::PartitionCount]);
    advance(retry.checked_sub(Duration::from_millis(1)).unwrap()).await;
    tokio::task::yield_now().await;
    assert_eq!(probe.calls(), vec![ProbeCall::PartitionCount]);
    advance(Duration::from_millis(1)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    assert_eq!(
        probe.calls(),
        vec![
            ProbeCall::PartitionCount,
            ProbeCall::PartitionCount,
            ProbeCall::Watermarks,
            ProbeCall::OffsetAt(time(0).checked_sub(LOOKBACK).unwrap()),
            ProbeCall::Watermarks,
        ]
    );
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn the_stop_flag_ends_a_round_that_waits_for_the_broker() {
    let h = harness();
    h.script_start(0, 20, Some(10));
    let (stop, stopping) = watch::channel(false);
    let task = tokio::spawn(h.tail.run(Duration::from_secs(5), stopping));
    settle().await;
    assert!(!task.is_finished());

    stop.send_replace(true);
    settle().await;

    assert!(task.is_finished());
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_stop_flag_ends_the_pause_after_a_failed_round() {
    let h = harness();
    h.probe.push_partition_count(Err(unavailable("down")));
    let (stop, stopping) = watch::channel(false);
    let task = tokio::spawn(h.tail.run(Duration::from_secs(5), stopping));
    settle().await;
    assert!(!task.is_finished());

    stop.send_replace(true);
    settle().await;

    assert!(task.is_finished());
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_flag_that_was_set_before_the_start_ends_the_task_without_a_round() {
    let h = harness();
    let (_stop, stopping) = watch::channel(true);
    let probe = h.probe.clone();

    h.tail.run(Duration::from_secs(5), stopping).await;

    assert_eq!(probe.calls(), vec![]);
}
