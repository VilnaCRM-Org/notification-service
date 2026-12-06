use proptest::prelude::any;
use rstest::rstest;

use super::{MAX_SYNC_KEY, SyncCursor};
use crate::error::InvalidValue;
use crate::value_object::epoch::Epoch;

const EPOCH: &str = "0123456789abcdef";

fn cursor(key: u64) -> SyncCursor {
    SyncCursor::new(Epoch::new(0x0123_4567_89ab_cdef), key).unwrap()
}

#[rstest]
#[case("n1.0123456789abcdef.0", 0)]
#[case("n1.0123456789abcdef.1", 1)]
#[case("n1.0123456789abcdef.007", 7)]
#[case("n1.0123456789abcdef.9007199254740991", MAX_SYNC_KEY)]
#[case("n1.0123456789abcdef.0000000000000001", 1)]
fn parses_the_grammar(#[case] text: &str, #[case] key: u64) {
    let parsed = SyncCursor::parse(text).unwrap();

    assert_eq!(parsed, cursor(key));
    assert_eq!(parsed.key(), key);
    assert_eq!(parsed.epoch(), Epoch::new(0x0123_4567_89ab_cdef));
}

#[rstest]
#[case::empty("")]
#[case::origin_is_no_cursor("0")]
#[case::no_version("0123456789abcdef.1")]
#[case::other_version("n2.0123456789abcdef.1")]
#[case::upper_case_version("N1.0123456789abcdef.1")]
#[case::upper_case_hex("n1.0123456789ABCDEF.1")]
#[case::fifteen_hex_digits("n1.0123456789abcde.1")]
#[case::seventeen_hex_digits("n1.0123456789abcdef0.1")]
#[case::non_hex_digit("n1.0123456789abcdeg.1")]
#[case::signed_epoch("n1.+123456789abcdef.1")]
#[case::missing_key("n1.0123456789abcdef")]
#[case::empty_key("n1.0123456789abcdef.")]
#[case::missing_epoch("n1..1")]
#[case::seventeen_digit_key("n1.0123456789abcdef.00000000000000001")]
#[case::two_to_the_53("n1.0123456789abcdef.9007199254740992")]
#[case::sixteen_nines("n1.0123456789abcdef.9999999999999999")]
#[case::signed_key("n1.0123456789abcdef.+1")]
#[case::negative_key("n1.0123456789abcdef.-1")]
#[case::hexadecimal_key("n1.0123456789abcdef.1a")]
#[case::blank_before(" n1.0123456789abcdef.1")]
#[case::blank_after("n1.0123456789abcdef.1 ")]
#[case::blank_key("n1.0123456789abcdef. ")]
#[case::fraction("n1.0123456789abcdef.1.0")]
#[case::non_ascii_digit("n1.0123456789abcdef.\u{661}")]
#[case::extra_part("n1.0123456789abcdef.1.2")]
fn refuses_anything_else(#[case] text: &str) {
    assert_eq!(SyncCursor::parse(text), Err(InvalidValue::AfterCursor));
}

#[test]
fn a_key_of_two_to_the_53_is_refused_and_the_one_below_is_not() {
    let epoch = Epoch::new(1);

    assert_eq!(
        SyncCursor::new(epoch, MAX_SYNC_KEY + 1),
        Err(InvalidValue::AfterCursor)
    );
    assert!(SyncCursor::new(epoch, MAX_SYNC_KEY).is_ok());
    assert_eq!(MAX_SYNC_KEY, 9_007_199_254_740_991);
}

#[test]
fn displays_the_text_of_the_grammar() {
    assert_eq!(cursor(42).to_string(), format!("n1.{EPOCH}.42"));
    assert_eq!(
        SyncCursor::new(Epoch::new(1), 0).unwrap().to_string(),
        "n1.0000000000000001.0"
    );
}

#[test]
fn debug_does_not_print_the_epoch_or_the_key() {
    let printed = format!("{:?}", cursor(424_242));

    assert_eq!(printed, "SyncCursor(..)");
}

proptest::proptest! {
    #[test]
    fn parsing_the_display_gives_the_cursor_back(epoch in any::<u64>(), key in 0..=MAX_SYNC_KEY) {
        let value = SyncCursor::new(Epoch::new(epoch), key).unwrap();
        proptest::prop_assert_eq!(SyncCursor::parse(&value.to_string()), Ok(value));
    }

    #[test]
    fn agrees_with_the_regular_expression_on_any_text(text in "[n1.0-9a-fA-F+ -]{0,45}") {
        proptest::prop_assert_eq!(SyncCursor::parse(&text).is_ok(), matches_grammar(&text));
    }
}

/// The oracle: the grammar of the specification, checked by hand without the parser's helpers.
fn matches_grammar(text: &str) -> bool {
    let parts: Vec<&str> = text.split('.').collect();
    let [version, epoch, key] = parts.as_slice() else {
        return false;
    };
    *version == "n1"
        && epoch.len() == 16
        && epoch.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f'))
        && (1..=16).contains(&key.len())
        && key.chars().all(|c| c.is_ascii_digit())
        && key.parse::<u64>().is_ok_and(|value| value <= MAX_SYNC_KEY)
}
