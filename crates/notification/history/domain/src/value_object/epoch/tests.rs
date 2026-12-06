use rstest::rstest;

use super::Epoch;

#[rstest]
#[case(0, "0000000000000000")]
#[case(1, "0000000000000001")]
#[case(255, "00000000000000ff")]
#[case(u64::MAX, "ffffffffffffffff")]
fn displays_sixteen_lower_case_hexadecimal_digits(#[case] value: u64, #[case] text: &str) {
    assert_eq!(Epoch::new(value).to_string(), text);
    assert_eq!(Epoch::new(value).value(), value);
}

#[test]
fn random_is_the_big_endian_number_of_the_bytes() {
    assert_eq!(
        Epoch::random([0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef]),
        Epoch::new(0x0123_4567_89ab_cdef)
    );
    assert_eq!(Epoch::random([0, 0, 0, 0, 0, 0, 0, 1]), Epoch::new(1));
}

#[test]
fn random_is_never_zero() {
    assert_eq!(Epoch::random([0; 8]), Epoch::new(1));
}

#[test]
fn random_is_deterministic_for_fixed_bytes() {
    let bytes = [9, 8, 7, 6, 5, 4, 3, 2];

    assert_eq!(Epoch::random(bytes), Epoch::random(bytes));
}

#[test]
fn debug_does_not_print_the_epoch() {
    assert_eq!(format!("{:?}", Epoch::new(0x00ab_cdef)), "Epoch(..)");
}
