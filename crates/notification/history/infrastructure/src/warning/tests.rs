use std::time::Duration;

use history_domain::WarningBound as _;

use super::{Bound, INTERVAL};

#[tokio::test(start_paused = true)]
async fn the_first_failure_is_logged_with_nothing_left_out() {
    let bound = Bound::default();

    assert_eq!(bound.admit("list", "timeout"), Some(0));
}

#[tokio::test(start_paused = true)]
async fn the_failures_within_the_interval_are_left_out_and_counted() {
    let bound = Bound::default();
    bound.admit("list", "timeout");

    assert_eq!(bound.admit("list", "timeout"), None);
    tokio::time::advance(INTERVAL.checked_sub(Duration::from_millis(1)).unwrap()).await;
    assert_eq!(bound.admit("list", "timeout"), None);
}

#[tokio::test(start_paused = true)]
async fn the_first_failure_after_the_interval_is_logged_with_the_count_left_out() {
    let bound = Bound::default();
    bound.admit("list", "timeout");
    for _ in 0..3 {
        bound.admit("list", "timeout");
    }

    tokio::time::advance(INTERVAL).await;

    assert_eq!(bound.admit("list", "timeout"), Some(3));
    assert_eq!(bound.admit("list", "timeout"), None);
    tokio::time::advance(INTERVAL).await;
    assert_eq!(bound.admit("list", "timeout"), Some(1));
}

#[tokio::test(start_paused = true)]
async fn every_operation_and_reason_has_its_own_bound() {
    let bound = Bound::default();
    bound.admit("list", "timeout");

    assert_eq!(bound.admit("store", "timeout"), Some(0));
    assert_eq!(bound.admit("list", "connection"), Some(0));
    assert_eq!(bound.admit("list", "timeout"), None);
}
