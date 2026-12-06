use proptest::prelude::any;
use rstest::rstest;

use super::{CatchUpCursor, CatchUpEpoch, MAX_CATCH_UP_KEY};
use crate::error::InvalidCatchUpCursor;

fn epoch() -> CatchUpEpoch {
    CatchUpEpoch::new("0123456789abcdef".to_owned()).unwrap()
}

#[rstest]
#[case("0")]
#[case("n1.0123456789abcdef.0")]
#[case("n1.0123456789abcdef.1")]
#[case("n1.0123456789abcdef.007")]
#[case("n1.0123456789abcdef.0000000000000001")]
#[case("n1.0123456789abcdef.9007199254740991")]
fn parses_the_grammar_and_keeps_the_text(#[case] text: &str) {
    let cursor = CatchUpCursor::parse(text).unwrap();

    assert_eq!(cursor.as_str(), text);
    assert_eq!(cursor.to_string(), text);
}

#[rstest]
#[case::empty("")]
#[case::two_zeros("00")]
#[case::signed_zero("+0")]
#[case::a_score("1043")]
#[case::no_version("0123456789abcdef.1")]
#[case::other_version("n2.0123456789abcdef.1")]
#[case::upper_case_hex("n1.0123456789ABCDEF.1")]
#[case::fifteen_hex_digits("n1.0123456789abcde.1")]
#[case::seventeen_hex_digits("n1.0123456789abcdef0.1")]
#[case::non_hex_digit("n1.0123456789abcdeg.1")]
#[case::signed_epoch("n1.+123456789abcdef.1")]
#[case::missing_key("n1.0123456789abcdef")]
#[case::empty_key("n1.0123456789abcdef.")]
#[case::seventeen_digit_key("n1.0123456789abcdef.00000000000000001")]
#[case::two_to_the_53("n1.0123456789abcdef.9007199254740992")]
#[case::signed_key("n1.0123456789abcdef.+1")]
#[case::hexadecimal_key("n1.0123456789abcdef.1a")]
#[case::blank("n1.0123456789abcdef.1 ")]
#[case::extra_part("n1.0123456789abcdef.1.2")]
#[case::non_ascii_digit("n1.0123456789abcdef.\u{661}")]
fn refuses_anything_else(#[case] text: &str) {
    assert_eq!(CatchUpCursor::parse(text), Err(InvalidCatchUpCursor));
}

#[test]
fn the_origin_is_zero_and_only_zero_is_the_origin() {
    assert!(CatchUpCursor::origin().is_origin());
    assert_eq!(CatchUpCursor::origin().as_str(), "0");
    assert!(CatchUpCursor::parse("0").unwrap().is_origin());
    assert!(
        !CatchUpCursor::parse("n1.0123456789abcdef.0")
            .unwrap()
            .is_origin()
    );
}

#[test]
fn a_cursor_is_built_from_an_epoch_and_a_key() {
    assert_eq!(
        CatchUpCursor::at(&epoch(), 42).unwrap().as_str(),
        "n1.0123456789abcdef.42"
    );
    assert_eq!(
        CatchUpCursor::at(&epoch(), MAX_CATCH_UP_KEY).unwrap(),
        CatchUpCursor::parse("n1.0123456789abcdef.9007199254740991").unwrap()
    );
    assert_eq!(
        CatchUpCursor::at(&epoch(), MAX_CATCH_UP_KEY + 1),
        Err(InvalidCatchUpCursor)
    );
}

#[rstest]
#[case("0123456789abcdef", true)]
#[case("ffffffffffffffff", true)]
#[case("0123456789abcde", false)]
#[case("0123456789abcdef0", false)]
#[case("0123456789ABCDEF", false)]
#[case("0123456789abcdeg", false)]
#[case("", false)]
fn an_epoch_is_sixteen_lower_case_hex_digits(#[case] text: &str, #[case] valid: bool) {
    let parsed = CatchUpEpoch::new(text.to_owned());

    assert_eq!(parsed.is_ok(), valid);
    if let Ok(parsed) = parsed {
        assert_eq!(parsed.as_str(), text);
    }
}

#[test]
fn debug_prints_neither_the_cursor_nor_the_epoch() {
    assert_eq!(
        format!("{:?}", CatchUpCursor::at(&epoch(), 7).unwrap()),
        "CatchUpCursor(..)"
    );
    assert_eq!(format!("{:?}", epoch()), "CatchUpEpoch(..)");
}

proptest::proptest! {
    #[test]
    fn a_built_cursor_parses_back(epoch_value in any::<u64>(), key in 0..=MAX_CATCH_UP_KEY) {
        let epoch = CatchUpEpoch::new(format!("{epoch_value:016x}")).unwrap();
        let cursor = CatchUpCursor::at(&epoch, key).unwrap();
        proptest::prop_assert_eq!(CatchUpCursor::parse(cursor.as_str()), Ok(cursor));
    }

    #[test]
    fn agrees_with_the_grammar_on_any_text(text in "[n1.0-9a-fA-F+ -]{0,45}") {
        proptest::prop_assert_eq!(CatchUpCursor::parse(&text).is_ok(), matches_grammar(&text));
    }
}

/// The oracle: the grammar written out by hand.
fn matches_grammar(text: &str) -> bool {
    if text == "0" {
        return true;
    }
    let parts: Vec<&str> = text.split('.').collect();
    let [version, epoch, key] = parts.as_slice() else {
        return false;
    };
    *version == "n1"
        && epoch.len() == 16
        && epoch.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f'))
        && (1..=16).contains(&key.len())
        && key.chars().all(|c| c.is_ascii_digit())
        && key
            .parse::<u64>()
            .is_ok_and(|value| value <= MAX_CATCH_UP_KEY)
}
