use std::time::{Duration, UNIX_EPOCH};

use rstest::rstest;

use super::{HistoryCap, HistoryTtl, InvalidSetting, ProgressRefresh};

#[rstest]
#[case(Duration::from_secs(60))]
#[case(Duration::from_hours(24))]
#[case(Duration::from_hours(168))]
fn accepts_a_ttl_of_1_minute_to_7_days(#[case] period: Duration) {
    assert_eq!(HistoryTtl::new(period).map(HistoryTtl::get), Ok(period));
}

#[rstest]
#[case(Duration::ZERO)]
#[case(Duration::from_millis(59_999))]
#[case(Duration::from_millis(604_800_001))]
#[case(Duration::from_secs(604_801))]
fn refuses_other_ttls_naming_the_variable(#[case] period: Duration) {
    let error = HistoryTtl::new(period).unwrap_err();

    assert_eq!(
        error,
        InvalidSetting {
            variable: "HISTORY_TTL"
        }
    );
    assert_eq!(error.to_string(), "HISTORY_TTL is outside its bounds");
}

#[test]
fn the_default_ttl_is_one_day() {
    assert_eq!(HistoryTtl::default(), HistoryTtl::DEFAULT);
    assert_eq!(HistoryTtl::DEFAULT.get(), Duration::from_hours(24));
}

fn at(seconds: u64) -> std::time::SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .unwrap()
}

#[test]
fn the_cutoff_is_the_ttl_before_now() {
    let ttl = HistoryTtl::new(Duration::from_secs(600)).unwrap();

    assert_eq!(ttl.cutoff(at(10_000_000)), at(10_000_000 - 600));
}

#[test]
fn a_clock_at_the_edge_of_time_cuts_off_at_the_epoch() {
    let edge = UNIX_EPOCH
        .checked_sub(Duration::from_secs(u64::try_from(i64::MAX).unwrap()))
        .unwrap();

    assert_eq!(HistoryTtl::DEFAULT.cutoff(edge), UNIX_EPOCH);
}

#[rstest]
#[case(10)]
#[case(100)]
fn accepts_a_cap_of_10_to_100(#[case] notifications: u32) {
    assert_eq!(
        HistoryCap::new(notifications).map(HistoryCap::get),
        Ok(notifications)
    );
}

#[rstest]
#[case(0)]
#[case(9)]
#[case(101)]
#[case(u32::MAX)]
fn refuses_other_caps_naming_the_variable(#[case] notifications: u32) {
    let error = HistoryCap::new(notifications).unwrap_err();

    assert_eq!(
        error,
        InvalidSetting {
            variable: "HISTORY_CAP"
        }
    );
    assert_eq!(error.to_string(), "HISTORY_CAP is outside its bounds");
}

#[test]
fn the_default_cap_is_100() {
    assert_eq!(HistoryCap::default(), HistoryCap::DEFAULT);
    assert_eq!(HistoryCap::DEFAULT.get(), 100);
}

#[rstest]
#[case(Duration::from_millis(100))]
#[case(Duration::from_secs(1))]
#[case(Duration::from_secs(10))]
fn accepts_a_progress_refresh_of_100_milliseconds_to_10_seconds(#[case] period: Duration) {
    assert_eq!(
        ProgressRefresh::new(period).map(ProgressRefresh::get),
        Ok(period)
    );
}

#[rstest]
#[case(Duration::ZERO)]
#[case(Duration::from_millis(99))]
#[case(Duration::from_millis(10_001))]
fn refuses_other_progress_refreshes_naming_the_variable(#[case] period: Duration) {
    let error = ProgressRefresh::new(period).unwrap_err();

    assert_eq!(
        error,
        InvalidSetting {
            variable: "HISTORY_PROGRESS_REFRESH"
        }
    );
    assert_eq!(
        error.to_string(),
        "HISTORY_PROGRESS_REFRESH is outside its bounds"
    );
}

#[test]
fn the_default_progress_refresh_is_one_second() {
    assert_eq!(ProgressRefresh::default(), ProgressRefresh::DEFAULT);
    assert_eq!(ProgressRefresh::DEFAULT.get(), Duration::from_secs(1));
}
