use proptest::prelude::any;
use rstest::rstest;

use super::HistoryCursor;
use crate::error::InvalidValue;

#[rstest]
#[case("0", 0)]
#[case("1043", 1043)]
#[case("007", 7)]
#[case("9223372036854775807", i64::MAX)]
fn parses_decimal_digits(#[case] text: &str, #[case] value: i64) {
    assert_eq!(HistoryCursor::parse(text), HistoryCursor::new(value));
    assert_eq!(
        HistoryCursor::parse(text).map(HistoryCursor::value),
        Ok(value)
    );
}

#[rstest]
#[case::negative("-1")]
#[case::plus_sign("+1")]
#[case::leading_blank(" 1")]
#[case::trailing_blank("1 ")]
#[case::empty("")]
#[case::letter("1a")]
#[case::hexadecimal("0x10")]
#[case::overflow("9223372036854775808")]
#[case::fraction("1.0")]
#[case::non_ascii_digit("\u{661}")]
fn rejects_anything_but_digits_of_an_i64(#[case] text: &str) {
    assert_eq!(HistoryCursor::parse(text), Err(InvalidValue::Cursor));
}

#[rstest]
#[case(0)]
#[case(1)]
#[case(i64::MAX)]
fn the_value_is_the_number_it_was_made_from(#[case] value: i64) {
    assert_eq!(HistoryCursor::new(value).unwrap().value(), value);
}

#[rstest]
#[case(-1)]
#[case(i64::MIN)]
fn a_negative_number_is_no_cursor(#[case] value: i64) {
    assert_eq!(HistoryCursor::new(value), Err(InvalidValue::Cursor));
}

#[test]
fn displays_the_decimal_number() {
    assert_eq!(HistoryCursor::new(1043).unwrap().to_string(), "1043");
    assert_eq!(HistoryCursor::new(0).unwrap().to_string(), "0");
}

#[test]
fn orders_by_the_number() {
    assert!(HistoryCursor::new(2).unwrap() > HistoryCursor::new(1).unwrap());
}

proptest::proptest! {
    #[test]
    fn parsing_the_display_gives_the_cursor_back(value in 0..=i64::MAX) {
        let cursor = HistoryCursor::new(value).unwrap();
        proptest::prop_assert_eq!(HistoryCursor::parse(&cursor.to_string()), Ok(cursor));
    }

    #[test]
    fn agrees_with_an_oracle_on_any_text(text in "[0-9+ a-x-]{0,22}") {
        let expected = if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) {
            text.parse::<i64>().ok().and_then(|value| HistoryCursor::new(value).ok()).ok_or(InvalidValue::Cursor)
        } else {
            Err(InvalidValue::Cursor)
        };
        proptest::prop_assert_eq!(HistoryCursor::parse(&text), expected);
    }

    #[test]
    fn a_number_of_digits_only_is_a_cursor_or_an_overflow(value in any::<u64>()) {
        let parsed = HistoryCursor::parse(&value.to_string());
        proptest::prop_assert_eq!(parsed.is_ok(), i64::try_from(value).is_ok());
    }
}
