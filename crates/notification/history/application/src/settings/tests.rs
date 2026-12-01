use std::time::Duration;

use rstest::rstest;

use super::{InvalidSetting, RetentionDays};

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
