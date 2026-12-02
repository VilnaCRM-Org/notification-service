use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rstest::rstest;

use super::OccurredAt;
use crate::error::InvalidValue;

fn parse(text: &str) -> Result<OccurredAt, InvalidValue> {
    OccurredAt::parse(text.to_owned())
}

#[rstest]
#[case::first_second_of_1970("1970-01-01T00:00:00Z", 0, 0)]
#[case::last_second_of_9999("9999-12-31T23:59:59Z", 253_402_300_799, 0)]
#[case::plus_zero_offset("2026-11-14T10:00:00+00:00", 1_794_650_400, 0)]
#[case::fraction_with_z("2026-11-14T10:00:00.123Z", 1_794_650_400, 123_000_000)]
#[case::fraction_with_plus_zero_offset("2026-11-14T10:00:00.5+00:00", 1_794_650_400, 500_000_000)]
#[case::leap_second_at_any_minute("2026-11-14T10:00:60Z", 1_794_650_460, 0)]
#[case::leap_second_at_the_end_of_9999("9999-12-31T23:59:60Z", 253_402_300_800, 0)]
#[case::leap_day_of_2024("2024-02-29T10:00:00Z", 1_709_200_800, 0)]
#[case::leap_day_of_2000("2000-02-29T10:00:00Z", 951_818_400, 0)]
#[case::last_day_of_november("2026-11-30T10:00:00Z", 1_796_032_800, 0)]
#[case::last_second_of_a_year_with_plus_zero_offset("2026-12-31T23:59:59+00:00", 1_798_761_599, 0)]
#[case::fraction_of_10_digits("2026-11-14T10:00:00.1234567890Z", 1_794_650_400, 123_456_789)]
#[case::fraction_of_30_digits(
    "2026-11-14T10:00:00.123456789012345678901234567890Z",
    1_794_650_400,
    123_456_789
)]
#[case::year_1970("1970-06-15T12:30:30Z", 14_301_030, 0)]
#[case::month_1("2026-01-14T10:00:00Z", 1_768_384_800, 0)]
#[case::month_12("2026-12-14T10:00:00Z", 1_797_242_400, 0)]
#[case::day_1("2026-11-01T10:00:00Z", 1_793_527_200, 0)]
#[case::hour_23("2026-11-14T23:00:00Z", 1_794_697_200, 0)]
#[case::minute_59("2026-11-14T10:59:00Z", 1_794_653_940, 0)]
#[case::second_60("2026-06-30T23:59:60Z", 1_782_864_000, 0)]
#[case::last_day_of_january("2026-01-31T10:00:00Z", 1_769_853_600, 0)]
#[case::last_day_of_february_in_2026("2026-02-28T10:00:00Z", 1_772_272_800, 0)]
#[case::last_day_of_february_in_2024("2024-02-29T23:59:59Z", 1_709_251_199, 0)]
#[case::last_day_of_march("2026-03-31T10:00:00Z", 1_774_951_200, 0)]
#[case::last_day_of_april("2026-04-30T10:00:00Z", 1_777_543_200, 0)]
#[case::last_day_of_may("2026-05-31T10:00:00Z", 1_780_221_600, 0)]
#[case::last_day_of_june("2026-06-30T10:00:00Z", 1_782_813_600, 0)]
#[case::last_day_of_july("2026-07-31T10:00:00Z", 1_785_492_000, 0)]
#[case::last_day_of_august("2026-08-31T10:00:00Z", 1_788_170_400, 0)]
#[case::last_day_of_september("2026-09-30T10:00:00Z", 1_790_762_400, 0)]
#[case::last_day_of_october("2026-10-31T10:00:00Z", 1_793_440_800, 0)]
#[case::last_day_of_december("2026-12-31T10:00:00Z", 1_798_711_200, 0)]
fn a_utc_rfc_3339_time_is_kept_as_written_with_its_instant(
    #[case] text: &str,
    #[case] seconds: u64,
    #[case] nanos: u32,
) {
    let time = parse(text).unwrap();

    assert_eq!(time.as_str(), text);
    assert_eq!(time.to_string(), text);
    assert_eq!(time.unix_seconds(), seconds);
    assert_eq!(time.nanos(), nanos);
}

#[rstest]
#[case::other_offset("2026-11-14T10:00:00+01:00")]
#[case::negative_zero_offset("2026-11-14T10:00:00-00:00")]
#[case::no_suffix("2026-11-14T10:00:00")]
#[case::lower_case_suffix("2026-11-14T10:00:00z")]
#[case::lower_case_separator("2026-11-14t10:00:00Z")]
#[case::space_separator("2026-11-14 10:00:00Z")]
#[case::year_1969("1969-12-31T23:59:59Z")]
#[case::month_13("2026-13-14T10:00:00Z")]
#[case::day_32("2026-11-32T10:00:00Z")]
#[case::hour_24("2026-11-14T24:00:00Z")]
#[case::date_only("2026-11-14Z")]
#[case::empty("")]
#[case::suffix_only("Z")]
#[case::dot_without_digits("2026-11-14T10:00:00.Z")]
#[case::letter_in_the_fraction("2026-11-14T10:00:00.1x+00:00")]
#[case::text_between_seconds_and_suffix("2026-11-14T10:00:00ZabcZ")]
#[case::quote_between_seconds_and_suffix(r#"2026-11-14T10:00:00Z\"Z"#)]
#[case::offset_text_before_the_suffix("2026-11-14T10:00:00.1+abcdZ")]
#[case::both_suffixes("2026-11-14T10:00:00+00:00Z")]
#[case::second_61("2026-11-14T10:00:61Z")]
#[case::minute_60("2026-11-14T10:60:00Z")]
#[case::hour_24_at_the_end_of_a_year("2026-12-31T24:00:00Z")]
#[case::day_31_of_november("2026-11-31T10:00:00Z")]
#[case::day_31_of_april("2026-04-31T10:00:00Z")]
#[case::leap_day_of_2026("2026-02-29T10:00:00Z")]
#[case::leap_day_of_2100("2100-02-29T10:00:00Z")]
#[case::day_30_of_february_in_2024("2024-02-30T10:00:00Z")]
#[case::month_0("2026-00-14T10:00:00Z")]
#[case::month_13_on_its_first_day("2026-13-01T10:00:00Z")]
#[case::day_0("2026-11-00T10:00:00Z")]
#[case::year_0("0000-01-01T00:00:00Z")]
#[case::year_1969_again("1969-06-15T12:30:30Z")]
#[case::other_offset_with_minutes("2026-11-14T10:00:00+05:30")]
#[case::day_after_the_last_of_january("2026-01-32T10:00:00Z")]
#[case::day_after_the_last_of_march("2026-03-32T10:00:00Z")]
#[case::day_after_the_last_of_may("2026-05-32T10:00:00Z")]
#[case::day_after_the_last_of_june("2026-06-31T10:00:00Z")]
#[case::day_after_the_last_of_july("2026-07-32T10:00:00Z")]
#[case::day_after_the_last_of_august("2026-08-32T10:00:00Z")]
#[case::day_after_the_last_of_september("2026-09-31T10:00:00Z")]
#[case::day_after_the_last_of_october("2026-10-32T10:00:00Z")]
#[case::day_after_the_last_of_december("2026-12-32T10:00:00Z")]
#[case::letter_in_the_year("2O26-11-14T10:00:00Z")]
#[case::letter_in_the_month("2026-1x-14T10:00:00Z")]
#[case::letter_in_the_day("2026-11-1xT10:00:00Z")]
#[case::letter_in_the_hour("2026-11-14T1x:00:00Z")]
#[case::letter_in_the_minute("2026-11-14T10:0x:00Z")]
#[case::letter_in_the_second("2026-11-14T10:00:0xZ")]
#[case::wrong_separator_after_the_year("2026/11-14T10:00:00Z")]
#[case::wrong_separator_after_the_month("2026-11/14T10:00:00Z")]
#[case::wrong_separator_after_the_day("2026-11-14_10:00:00Z")]
#[case::wrong_separator_after_the_hour("2026-11-14T10.00:00Z")]
#[case::wrong_separator_after_the_minute("2026-11-14T10:00.00Z")]
#[case::digit_in_place_of_a_separator("2026011-14T10:00:00Z")]
#[case::sign_in_place_of_the_last_digit_of_the_year("197+-11-14T10:00:00Z")]
#[case::sign_inside_the_month("2026-+1-14T10:00:00Z")]
#[case::sign_inside_the_day("2026-11-+4T10:00:00Z")]
#[case::sign_inside_the_hour("2026-11-14T+1:00:00Z")]
#[case::sign_inside_the_minute("2026-11-14T10:+0:00Z")]
#[case::sign_inside_the_second("2026-11-14T10:00:+0Z")]
#[case::full_width_digit_shifts_the_layout("\u{ff12}026-11-14T10:00:00Z")]
#[case::full_width_digit_in_place_of_two_digits_of_the_year("\u{ff12}6-11-14T10:00:00Z")]
fn a_text_that_is_not_a_utc_rfc_3339_time_from_1970_to_9999_is_refused(#[case] text: &str) {
    assert_eq!(parse(text), Err(InvalidValue::OccurredAt));
}

#[test]
fn the_instant_is_the_epoch_plus_the_seconds_and_the_nanoseconds() {
    let time = parse("2026-11-14T10:00:00.5Z").unwrap();

    assert_eq!(time.instant(), at(1_794_650_400, 500_000_000));
}

#[rstest]
#[case::a_second_later(1_794_650_401, 0, true)]
#[case::a_nanosecond_later(1_794_650_400, 1, true)]
#[case::the_same_instant(1_794_650_400, 0, false)]
#[case::a_nanosecond_earlier_than_the_instant(1_794_650_399, 999_999_999, false)]
fn a_time_is_before_only_a_strictly_later_instant(
    #[case] seconds: u64,
    #[case] nanos: u32,
    #[case] before: bool,
) {
    let time = parse("2026-11-14T10:00:00Z").unwrap();
    let instant = at(seconds, nanos);

    assert_eq!(time.is_before(instant), before);
}

#[test]
fn a_fraction_below_a_nanosecond_changes_nothing_and_a_short_one_is_padded() {
    assert_eq!(
        parse("2026-11-14T10:00:00.000000000999Z").unwrap().nanos(),
        0
    );
    assert_eq!(parse("2026-11-14T10:00:00.000000001Z").unwrap().nanos(), 1);
    assert_eq!(
        parse("2026-11-14T10:00:00.123456789987Z").unwrap().nanos(),
        123_456_789
    );
    assert_eq!(
        parse("2026-11-14T10:00:00.01Z").unwrap().nanos(),
        10_000_000
    );
}

#[test]
fn times_compare_by_their_text_and_not_by_their_instant() {
    assert_ne!(
        parse("2026-11-14T10:00:00Z").unwrap(),
        parse("2026-11-14T10:00:00+00:00").unwrap()
    );
}

#[rstest]
#[case::the_first_second("1970-01-01T00:00:00Z", true)]
#[case::far_in_the_future("9999-12-31T23:59:59Z", false)]
fn a_time_of_the_range_is_compared_with_a_fixed_instant(#[case] text: &str, #[case] before: bool) {
    let instant = at(2_000_000_000, 0);

    assert_eq!(parse(text).unwrap().is_before(instant), before);
}

/// The instant `seconds` and `nanos` after the epoch.
fn at(seconds: u64, nanos: u32) -> SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::new(seconds, nanos))
        .unwrap()
}

fn is_leap(year: u16) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

fn days_of_month(year: u16, month: u16) -> u64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// The oracle: the seconds since the epoch found by walking the calendar year by year and month
/// by month, apart from the closed formula of the parser.
fn walked_seconds(year: u16, month: u16, day: u16, time_of_day: u64) -> u64 {
    let days = (1970..year)
        .map(|earlier| if is_leap(earlier) { 366_u64 } else { 365 })
        .sum::<u64>()
        .saturating_add((1..month).map(|earlier| days_of_month(year, earlier)).sum())
        .saturating_add(u64::from(day).saturating_sub(1));
    days.saturating_mul(86_400).saturating_add(time_of_day)
}

proptest::proptest! {
    #[test]
    fn agrees_with_an_oracle_on_any_instant_of_the_range(
        year in 1970_u16..=9999,
        month in 1_u16..=12,
        day_offset in 0_u64..31,
        second_of_day in 0_u64..86_400,
        nanos in 0_u32..1_000_000_000,
    ) {
        let day = u16::try_from(day_offset.min(days_of_month(year, month).saturating_sub(1)).saturating_add(1)).unwrap();
        let text = format!(
            "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{nanos:09}Z",
            second_of_day / 3600,
            second_of_day % 3600 / 60,
            second_of_day % 60,
        );
        let time = parse(&text).unwrap();
        proptest::prop_assert_eq!(
            time.unix_seconds(),
            walked_seconds(year, month, day, second_of_day)
        );
        proptest::prop_assert_eq!(time.nanos(), nanos);
    }
}

#[rstest]
#[case::the_epoch(0, 0, "1970-01-01T00:00:00.000Z")]
#[case::a_millisecond(0, 1_000_000, "1970-01-01T00:00:00.001Z")]
#[case::sub_millisecond_is_dropped(0, 999_999, "1970-01-01T00:00:00.000Z")]
#[case::two_milliseconds_less_a_nanosecond(0, 1_999_999, "1970-01-01T00:00:00.001Z")]
#[case::a_day_of_2026(1_794_650_400, 250_000_000, "2026-11-14T10:00:00.250Z")]
#[case::leap_day_of_2024(1_709_251_199, 999_000_000, "2024-02-29T23:59:59.999Z")]
#[case::day_after_the_leap_day(1_709_251_200, 0, "2024-03-01T00:00:00.000Z")]
#[case::leap_day_of_2000(951_818_400, 0, "2000-02-29T10:00:00.000Z")]
#[case::end_of_1999(946_684_799, 0, "1999-12-31T23:59:59.000Z")]
#[case::start_of_2000(946_684_800, 0, "2000-01-01T00:00:00.000Z")]
#[case::february_2026(1_772_272_800, 0, "2026-02-28T10:00:00.000Z")]
#[case::march_2026(1_772_359_200, 0, "2026-03-01T10:00:00.000Z")]
#[case::last_day_of_2026(1_798_761_599, 0, "2026-12-31T23:59:59.000Z")]
#[case::first_day_of_2027(1_798_761_600, 0, "2027-01-01T00:00:00.000Z")]
#[case::the_last_second_of_9999(253_402_300_799, 999_000_000, "9999-12-31T23:59:59.999Z")]
fn an_instant_is_written_to_the_millisecond_in_utc(
    #[case] seconds: u64,
    #[case] nanos: u32,
    #[case] text: &str,
) {
    let time = OccurredAt::from_instant(at(seconds, nanos));

    assert_eq!(time.as_str(), text);
    assert_eq!(time, parse(text).unwrap());
}

#[test]
fn an_instant_before_the_epoch_is_the_epoch_and_one_after_9999_is_its_last_millisecond() {
    let before = UNIX_EPOCH.checked_sub(Duration::from_secs(1)).unwrap();
    let after = at(253_402_300_800, 0);
    let far_after = at(u64::MAX / 4, 0);

    assert_eq!(
        OccurredAt::from_instant(before).as_str(),
        "1970-01-01T00:00:00.000Z"
    );
    assert_eq!(
        OccurredAt::from_instant(after).as_str(),
        "9999-12-31T23:59:59.999Z"
    );
    assert_eq!(
        OccurredAt::from_instant(far_after).as_str(),
        "9999-12-31T23:59:59.999Z"
    );
}

#[test]
fn the_time_of_an_instant_has_its_seconds_and_milliseconds_as_nanoseconds() {
    let time = OccurredAt::from_instant(at(1_794_650_400, 250_999_999));

    assert_eq!(time.unix_seconds(), 1_794_650_400);
    assert_eq!(time.nanos(), 250_000_000);
    assert_eq!(time.instant(), at(1_794_650_400, 250_000_000));
}

proptest::proptest! {
    #[test]
    fn writes_any_instant_of_the_range_as_the_oracle_does(
        year in 1970_u16..=9999,
        month in 1_u16..=12,
        day_offset in 0_u64..31,
        second_of_day in 0_u64..86_400,
        millis in 0_u32..1000,
    ) {
        let day = u16::try_from(day_offset.min(days_of_month(year, month).saturating_sub(1)).saturating_add(1)).unwrap();
        let text = format!(
            "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{millis:03}Z",
            second_of_day / 3600,
            second_of_day % 3600 / 60,
            second_of_day % 60,
        );
        let seconds = walked_seconds(year, month, day, second_of_day);

        let time = OccurredAt::from_instant(at(seconds, millis.saturating_mul(1_000_000)));

        proptest::prop_assert_eq!(time.as_str(), text.as_str());
        proptest::prop_assert_eq!(time, parse(&text).unwrap());
    }
}

#[rstest]
#[case::the_epoch("1970-01-01T00:00:00Z", 0)]
#[case::whole_seconds("1970-01-01T00:00:01Z", 1000)]
#[case::three_digits("1970-01-01T00:00:00.123Z", 123)]
#[case::more_digits_are_dropped("1970-01-01T00:00:00.123999999Z", 123)]
#[case::a_short_fraction("1970-01-01T00:00:02.5Z", 2500)]
fn the_milliseconds_are_whole_and_drop_the_rest(#[case] text: &str, #[case] millis: u64) {
    assert_eq!(parse(text).unwrap().unix_millis(), millis);
}
