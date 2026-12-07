use rstest::rstest;

use super::PolicyVersion;
use crate::error::InvalidPolicyVersion;

fn read(text: &str) -> Result<i64, InvalidPolicyVersion> {
    PolicyVersion::new(text).map(PolicyVersion::value)
}

#[rstest]
#[case("0", 0)]
#[case("7", 7)]
#[case("007", 7)]
#[case("9223372036854775807", i64::MAX)]
fn accepts_a_decimal_integer(#[case] text: &str, #[case] expected: i64) {
    assert_eq!(read(text), Ok(expected));
}

#[rstest]
#[case("")]
#[case("-1")]
#[case("-0")]
#[case("+1")]
#[case("1.5")]
#[case("1e3")]
#[case(" 1")]
#[case("1 ")]
#[case("abc")]
#[case("\u{661}")]
#[case("9223372036854775808")]
#[case("99999999999999999999999")]
fn refuses_everything_else(#[case] text: &str) {
    assert_eq!(read(text), Err(InvalidPolicyVersion));
}

#[test]
fn builds_from_a_number_at_both_ends_of_the_range() {
    assert_eq!(PolicyVersion::from_i64(0).map(PolicyVersion::value), Ok(0));
    assert_eq!(
        PolicyVersion::from_i64(i64::MAX).map(PolicyVersion::value),
        Ok(i64::MAX)
    );
    assert_eq!(PolicyVersion::from_i64(-1), Err(InvalidPolicyVersion));
    assert_eq!(PolicyVersion::from_i64(i64::MIN), Err(InvalidPolicyVersion));
}

#[test]
fn orders_by_number() {
    let low = PolicyVersion::from_i64(1).unwrap();
    let high = PolicyVersion::from_i64(2).unwrap();
    assert!(low < high);
}
