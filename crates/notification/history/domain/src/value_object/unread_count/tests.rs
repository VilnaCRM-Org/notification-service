use rstest::rstest;

use super::UnreadCount;

#[rstest]
#[case(0)]
#[case(7)]
#[case(u64::MAX)]
fn the_value_is_the_number_it_was_made_from(#[case] value: u64) {
    assert_eq!(UnreadCount::new(value).value(), value);
}

#[rstest]
#[case(0, 0)]
#[case(5, 5)]
#[case(i64::MAX, i64::MAX.unsigned_abs())]
#[case(-1, 0)]
#[case(i64::MIN, 0)]
fn a_database_count_below_zero_reads_as_zero(#[case] value: i64, #[case] expected: u64) {
    assert_eq!(UnreadCount::from_signed(value), UnreadCount::new(expected));
}

#[test]
fn zero_is_the_default() {
    assert_eq!(UnreadCount::ZERO, UnreadCount::default());
    assert_eq!(UnreadCount::ZERO.value(), 0);
}

#[test]
fn displays_the_number_and_orders_by_it() {
    assert_eq!(UnreadCount::new(12).to_string(), "12");
    assert!(UnreadCount::new(2) > UnreadCount::new(1));
}
