use proptest::prelude::any;
use rstest::rstest;

use super::HistoryCursor;
use crate::error::InvalidValue;

#[rstest]
#[case("0", 0)]
#[case("1043", 1043)]
#[case("007", 7)]
#[case("9007199254740991", (1 << 53) - 1)]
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
#[case::two_to_the_53("9007199254740992")]
#[case::fraction("1.0")]
#[case::non_ascii_digit("\u{661}")]
fn rejects_anything_but_digits_of_an_i64(#[case] text: &str) {
    assert_eq!(HistoryCursor::parse(text), Err(InvalidValue::Cursor));
}

#[rstest]
#[case(0)]
#[case(1)]
#[case((1 << 53) - 1)]
fn the_value_is_the_number_it_was_made_from(#[case] value: i64) {
    assert_eq!(HistoryCursor::new(value).unwrap().value(), value);
}

#[rstest]
#[case(-1)]
#[case(i64::MIN)]
#[case(1 << 53)]
#[case(i64::MAX)]
fn a_negative_number_or_one_from_two_to_the_53_is_no_cursor(#[case] value: i64) {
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
    fn parsing_the_display_gives_the_cursor_back(value in 0..(1_i64 << 53)) {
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
    fn a_number_of_digits_only_is_a_cursor_below_two_to_the_53(value in any::<u64>()) {
        let parsed = HistoryCursor::parse(&value.to_string());
        proptest::prop_assert_eq!(parsed.is_ok(), value < (1_u64 << 53));
    }
}

#[rstest]
#[case::the_epoch(0, 0, 0)]
#[case::the_first_tie_break(0, 2047, 2047)]
#[case::one_millisecond(1, 0, 2048)]
#[case::a_time_of_today(1_796_250_324_738, 5, 1_796_250_324_738 * 2048 + 5)]
#[case::the_largest_millisecond(4_398_046_511_103, 2047, (1 << 53) - 1)]
fn a_score_is_the_millisecond_times_2048_plus_the_tie_break(
    #[case] millis: u64,
    #[case] tie_break: u16,
    #[case] expected: i64,
) {
    assert_eq!(
        HistoryCursor::from_score(millis, tie_break).map(HistoryCursor::value),
        Ok(expected)
    );
}

#[rstest]
#[case::tie_break_too_large(0, 2048)]
#[case::first_millisecond_of_2109(4_398_046_511_104, 0)]
#[case::the_year_9999(253_402_300_799_999, 0)]
#[case::multiplication_overflows(u64::MAX, 0)]
fn a_score_from_two_to_the_53_or_with_a_large_tie_break_is_refused(
    #[case] millis: u64,
    #[case] tie_break: u16,
) {
    assert_eq!(
        HistoryCursor::from_score(millis, tie_break),
        Err(InvalidValue::Cursor)
    );
}

#[test]
fn scores_of_one_millisecond_follow_the_tie_break() {
    let first = HistoryCursor::from_score(7, 0).unwrap();
    let last = HistoryCursor::from_score(7, 2047).unwrap();
    let next = HistoryCursor::from_score(8, 0).unwrap();

    assert!(first < last && last < next);
}
