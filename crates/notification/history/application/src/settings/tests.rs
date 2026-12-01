use std::time::{Duration, UNIX_EPOCH};

use rstest::rstest;

use super::{InvalidSetting, RetentionDays, SweepBatch, SweepInterval};

#[rstest]
#[case(1)]
#[case(90)]
#[case(3650)]
fn accepts_1_to_3650_days(#[case] days: u32) {
    assert_eq!(RetentionDays::new(days).map(RetentionDays::days), Ok(days));
}

#[rstest]
#[case(0)]
#[case(3651)]
#[case(u32::MAX)]
fn refuses_other_numbers_naming_the_variable(#[case] days: u32) {
    let error = RetentionDays::new(days).unwrap_err();

    assert_eq!(
        error,
        InvalidSetting {
            variable: "HISTORY_RETENTION_DAYS"
        }
    );
    assert_eq!(
        error.to_string(),
        "HISTORY_RETENTION_DAYS is outside its bounds"
    );
}

#[test]
fn the_default_is_90_days() {
    assert_eq!(RetentionDays::default(), RetentionDays::DEFAULT);
    assert_eq!(RetentionDays::DEFAULT.days(), 90);
}

#[rstest]
#[case(1, 86_400)]
#[case(90, 7_776_000)]
#[case(3650, 315_360_000)]
fn the_period_is_the_days_in_seconds(#[case] days: u32, #[case] seconds: u64) {
    assert_eq!(
        RetentionDays::new(days).unwrap().period(),
        Duration::from_secs(seconds)
    );
}

fn at(seconds: u64) -> std::time::SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .unwrap()
}

#[test]
fn the_cutoff_is_the_period_before_now() {
    let retention = RetentionDays::new(30).unwrap();

    assert_eq!(
        retention.cutoff(at(10_000_000)),
        at(10_000_000 - 30 * 86_400)
    );
}

#[test]
fn a_clock_at_the_edge_of_time_cuts_off_at_the_epoch() {
    let edge = UNIX_EPOCH
        .checked_sub(Duration::from_secs(u64::try_from(i64::MAX).unwrap()))
        .unwrap();

    assert_eq!(RetentionDays::DEFAULT.cutoff(edge), UNIX_EPOCH);
}

#[rstest]
#[case(60)]
#[case(3600)]
#[case(86_400)]
fn accepts_an_interval_of_1_minute_to_24_hours(#[case] seconds: u64) {
    assert_eq!(
        SweepInterval::new(Duration::from_secs(seconds)).map(SweepInterval::get),
        Ok(Duration::from_secs(seconds))
    );
}

#[rstest]
#[case(Duration::ZERO)]
#[case(Duration::from_secs(59))]
#[case(Duration::from_millis(59_999))]
#[case(Duration::from_millis(86_400_001))]
#[case(Duration::from_secs(86_401))]
fn refuses_other_intervals_naming_the_variable(#[case] interval: Duration) {
    assert_eq!(
        SweepInterval::new(interval),
        Err(InvalidSetting {
            variable: "HISTORY_SWEEP_INTERVAL"
        })
    );
}

#[test]
fn the_default_interval_is_one_hour() {
    assert_eq!(SweepInterval::default(), SweepInterval::DEFAULT);
    assert_eq!(SweepInterval::DEFAULT.get(), Duration::from_secs(3600));
}

#[rstest]
#[case(1)]
#[case(1000)]
#[case(100_000)]
fn accepts_a_batch_of_1_to_100000(#[case] rows: u32) {
    assert_eq!(SweepBatch::new(rows).map(SweepBatch::get), Ok(rows));
}

#[rstest]
#[case(0)]
#[case(100_001)]
#[case(u32::MAX)]
fn refuses_other_batches_naming_the_variable(#[case] rows: u32) {
    let error = SweepBatch::new(rows).unwrap_err();

    assert_eq!(
        error,
        InvalidSetting {
            variable: "HISTORY_SWEEP_BATCH"
        }
    );
    assert_eq!(
        error.to_string(),
        "HISTORY_SWEEP_BATCH is outside its bounds"
    );
}

#[test]
fn the_default_batch_is_1000() {
    assert_eq!(SweepBatch::default(), SweepBatch::DEFAULT);
    assert_eq!(SweepBatch::DEFAULT.get(), 1000);
}
