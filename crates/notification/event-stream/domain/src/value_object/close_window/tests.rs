use std::time::{Duration, SystemTime};

use super::{CloseWindow, MAX_EFFECTIVE_AHEAD};

#[test]
fn holds_the_grace_and_the_lookback() {
    let window = CloseWindow::new(Duration::from_secs(30), Duration::from_mins(15));
    assert_eq!(window.grace, Duration::from_secs(30));
    assert_eq!(window.lookback, Duration::from_mins(15));
}

fn window_of(lookback: Duration) -> CloseWindow {
    CloseWindow::new(Duration::from_secs(30), lookback)
}

fn at(seconds: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .unwrap()
}

#[test]
fn the_horizon_is_the_lookback_after_the_apply_time_when_it_exceeds_the_future_bound() {
    let horizon = window_of(Duration::from_mins(15)).effective_horizon(at(1_000));

    assert_eq!(horizon, at(1_000 + 900));
}

#[test]
fn the_horizon_is_the_future_bound_after_the_apply_time_when_the_lookback_is_shorter() {
    let horizon = window_of(Duration::from_secs(30)).effective_horizon(at(1_000));

    assert_eq!(MAX_EFFECTIVE_AHEAD, Duration::from_secs(360));
    assert_eq!(horizon, at(1_000 + 360));
}

#[test]
fn the_horizon_of_an_apply_time_at_the_end_of_time_is_the_apply_time() {
    let end = SystemTime::UNIX_EPOCH
        .checked_add(Duration::new(i64::MAX.cast_unsigned(), 0))
        .unwrap_or(SystemTime::UNIX_EPOCH);

    assert_eq!(window_of(Duration::MAX).effective_horizon(end), end);
}
