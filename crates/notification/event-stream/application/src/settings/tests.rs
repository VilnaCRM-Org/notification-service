use std::time::Duration;

use rstest::rstest;

use super::{InvalidSetting, StoreWait};

#[rstest]
#[case(Duration::from_millis(100))]
#[case(Duration::from_secs(3))]
#[case(Duration::from_secs(30))]
fn accepts_a_wait_of_100_milliseconds_to_30_seconds(#[case] wait: Duration) {
    assert_eq!(StoreWait::new(wait).map(StoreWait::get), Ok(wait));
}

#[rstest]
#[case(Duration::ZERO)]
#[case(Duration::from_millis(99))]
#[case(Duration::from_nanos(99_999_999))]
#[case(Duration::from_millis(30_001))]
#[case(Duration::from_nanos(30_000_000_001))]
fn refuses_other_waits_naming_the_variable_and_no_value(#[case] wait: Duration) {
    let error = StoreWait::new(wait).unwrap_err();

    assert_eq!(
        error,
        InvalidSetting {
            variable: "CATCH_UP_STORE_WAIT"
        }
    );
    assert_eq!(
        error.to_string(),
        "CATCH_UP_STORE_WAIT is outside its bounds"
    );
}

#[test]
fn the_default_wait_is_three_seconds() {
    assert_eq!(StoreWait::default(), StoreWait::DEFAULT);
    assert_eq!(StoreWait::DEFAULT.get(), Duration::from_secs(3));
}

#[test]
fn the_bounds_are_the_documented_ones() {
    assert_eq!(StoreWait::MIN, Duration::from_millis(100));
    assert_eq!(StoreWait::MAX, Duration::from_secs(30));
}
