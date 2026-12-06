use rstest::rstest;

use super::CatchUpStart;
use crate::error::InvalidValue;
use crate::value_object::epoch::Epoch;
use crate::value_object::sync_cursor::SyncCursor;

#[test]
fn zero_is_the_origin() {
    assert_eq!(CatchUpStart::parse("0"), Ok(CatchUpStart::Origin));
    assert_eq!(CatchUpStart::Origin.to_string(), "0");
}

#[test]
fn a_cursor_is_a_start_after_it() {
    let cursor = SyncCursor::new(Epoch::new(0xabc), 7).unwrap();
    let text = "n1.0000000000000abc.7";

    assert_eq!(CatchUpStart::parse(text), Ok(CatchUpStart::After(cursor)));
    assert_eq!(CatchUpStart::from(cursor), CatchUpStart::After(cursor));
    assert_eq!(CatchUpStart::After(cursor).to_string(), text);
}

#[rstest]
#[case::empty("")]
#[case::two_zeros("00")]
#[case::signed_zero("+0")]
#[case::blank_zero("0 ")]
#[case::a_score("1043")]
#[case::upper_case_hex("n1.0000000000000ABC.7")]
#[case::fifteen_hex_digits("n1.000000000000abc.7")]
#[case::key_at_two_to_the_53("n1.0000000000000abc.9007199254740992")]
fn anything_else_is_refused(#[case] text: &str) {
    assert_eq!(CatchUpStart::parse(text), Err(InvalidValue::AfterCursor));
}
