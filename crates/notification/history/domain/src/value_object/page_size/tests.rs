use proptest::prelude::any;
use rstest::rstest;

use super::PageSize;
use crate::error::InvalidValue;

#[rstest]
#[case(1)]
#[case(30)]
#[case(99)]
#[case(100)]
fn accepts_a_size_of_1_to_100(#[case] value: u32) {
    assert_eq!(PageSize::new(value).map(PageSize::get), Ok(value));
}

#[rstest]
#[case(0)]
#[case(101)]
#[case(u32::MAX)]
fn refuses_a_size_outside_1_to_100(#[case] value: u32) {
    assert_eq!(PageSize::new(value), Err(InvalidValue::PageSize));
}

#[test]
fn the_default_is_30() {
    assert_eq!(PageSize::DEFAULT.get(), 30);
    assert_eq!(PageSize::default(), PageSize::DEFAULT);
}

#[test]
fn the_bounds_are_1_and_100() {
    assert_eq!(PageSize::MIN, 1);
    assert_eq!(PageSize::MAX, 100);
}

#[test]
fn displays_the_number() {
    assert_eq!(PageSize::new(42).unwrap().to_string(), "42");
}

proptest::proptest! {
    #[test]
    fn is_valid_exactly_inside_the_bounds(value in any::<u32>()) {
        proptest::prop_assert_eq!(PageSize::new(value).is_ok(), (1..=100).contains(&value));
    }
}
