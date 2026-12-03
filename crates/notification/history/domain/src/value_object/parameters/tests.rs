use std::collections::BTreeMap;

use rstest::rstest;

use super::{ParameterKind, ParameterValue, Parameters, write_json_string};
use crate::error::InvalidValue;

fn text(value: &str) -> ParameterValue {
    ParameterValue::text(value.to_owned()).unwrap()
}

fn members<const N: usize>(
    entries: [(&str, ParameterValue); N],
) -> BTreeMap<String, ParameterValue> {
    entries
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect()
}

#[test]
fn a_text_of_256_characters_is_kept_and_one_of_257_is_refused() {
    assert!(ParameterValue::text("a".repeat(256)).is_ok());
    assert_eq!(
        ParameterValue::text("a".repeat(257)),
        Err(InvalidValue::ParameterText)
    );
}

#[test]
fn a_text_is_counted_in_characters_and_not_in_bytes() {
    assert!(ParameterValue::text("\u{e9}".repeat(256)).is_ok());
    assert_eq!(
        ParameterValue::text("\u{e9}".repeat(257)),
        Err(InvalidValue::ParameterText)
    );
}

#[rstest]
#[case("0")]
#[case("-0")]
#[case("7")]
#[case("-12")]
#[case("1.5")]
#[case("0.25")]
#[case("100.0")]
#[case("1e5")]
#[case("1E5")]
#[case("1e+5")]
#[case("1.5e-300")]
#[case("-1.25E+10")]
fn a_json_number_is_kept_as_written(#[case] number: &str) {
    let value = ParameterValue::number(number.to_owned()).unwrap();

    assert_eq!(value.kind(), ParameterKind::Number(number));
}

#[rstest]
#[case::empty("")]
#[case::sign_only("-")]
#[case::plus_sign("+1")]
#[case::leading_zero("01")]
#[case::negative_leading_zero("-01")]
#[case::dot_first(".5")]
#[case::dot_last("1.")]
#[case::exponent_without_digits("1e")]
#[case::exponent_sign_without_digits("1e+")]
#[case::fraction_exponent_without_digits("1.5E-")]
#[case::letter("1a")]
#[case::hexadecimal("0x10")]
#[case::blank(" 1")]
#[case::trailing_blank("1 ")]
#[case::not_a_number("NaN")]
#[case::infinity("Infinity")]
#[case::two_dots("1.2.3")]
#[case::two_exponents("1e5e5")]
#[case::exponent_with_a_fraction("1e5.5")]
#[case::double_sign("--1")]
fn a_text_that_json_does_not_write_as_a_number_is_refused(#[case] number: &str) {
    assert_eq!(
        ParameterValue::number(number.to_owned()),
        Err(InvalidValue::ParameterNumber)
    );
}

#[test]
fn a_value_tells_its_kind() {
    assert_eq!(text("ada").kind(), ParameterKind::Text("ada"));
    assert_eq!(ParameterValue::flag(true).kind(), ParameterKind::Flag(true));
    assert_eq!(
        ParameterValue::flag(false).kind(),
        ParameterKind::Flag(false)
    );
}

#[test]
fn debug_output_never_holds_a_value() {
    assert_eq!(format!("{:?}", text("hunter2")), "ParameterValue(..)");
    let parameters = Parameters::new(members([("name", text("hunter2"))])).unwrap();

    assert_eq!(format!("{parameters:?}"), "Parameters(1 members)");
}

#[test]
fn no_parameters_are_the_empty_object() {
    let parameters = Parameters::default();

    assert!(parameters.is_empty());
    assert_eq!(parameters.len(), 0);
    assert_eq!(parameters.to_json(), "{}");
    assert_eq!(parameters, Parameters::new(BTreeMap::new()).unwrap());
}

#[test]
fn the_members_are_written_in_the_order_of_their_names() {
    let parameters = Parameters::new(members([
        ("zeta", ParameterValue::flag(true)),
        ("alpha", text("a")),
        ("count", ParameterValue::number("3".to_owned()).unwrap()),
        ("off", ParameterValue::flag(false)),
    ]))
    .unwrap();

    assert_eq!(parameters.len(), 4);
    assert!(!parameters.is_empty());
    assert_eq!(
        parameters.to_json(),
        r#"{"alpha":"a","count":3,"off":false,"zeta":true}"#
    );
    assert_eq!(
        parameters
            .members()
            .map(|(name, _value)| name)
            .collect::<Vec<_>>(),
        ["alpha", "count", "off", "zeta"]
    );
}

#[test]
fn a_text_is_escaped_as_json_escapes_it() {
    let parameters =
        Parameters::new(members([("note", text("q\"b\\n\n\r\t \u{e9}\u{1f600}/"))])).unwrap();

    assert_eq!(
        parameters.to_json(),
        "{\"note\":\"q\\\"b\\\\n\\n\\r\\t \u{e9}\u{1f600}/\"}"
    );
}

#[test]
fn the_json_writer_escapes_every_control_character_as_json_does() {
    let mut out = String::new();

    write_json_string(&mut out, "\u{0}\u{1}\u{8}\u{c}\u{1f}\u{7f}");

    assert_eq!(out, "\"\\u0000\\u0001\\b\\f\\u001f\u{7f}\"");
}

#[rstest]
#[case::nul("a\u{0}b")]
#[case::bell("\u{7}")]
#[case::escape("\u{1b}[0m")]
#[case::unit_separator("\u{1f}")]
#[case::delete("\u{7f}")]
#[case::c1_control("\u{85}")]
#[case::lone_nul("\u{0}")]
fn a_text_with_a_control_character_other_than_whitespace_is_refused(#[case] value: &str) {
    assert_eq!(
        ParameterValue::text(value.to_owned()),
        Err(InvalidValue::ParameterChars)
    );
}

#[test]
fn a_text_keeps_tabs_line_breaks_and_printable_characters() {
    assert!(ParameterValue::text("a\tb\nc\rd \u{e9}\u{1f600}".to_owned()).is_ok());
}

#[test]
fn a_text_that_is_too_long_is_refused_as_too_long_before_its_characters_are_checked() {
    let value = format!("\u{0}{}", "a".repeat(256));

    assert_eq!(
        ParameterValue::text(value),
        Err(InvalidValue::ParameterText)
    );
}

#[rstest]
#[case::upper_first("Name")]
#[case::digit_first("1name")]
#[case::empty("")]
#[case::underscore("first_name")]
#[case::dash("first-name")]
#[case::blank("first name")]
#[case::non_ascii("n\u{e9}")]
fn a_name_outside_the_grammar_is_refused(#[case] name: &str) {
    assert_eq!(
        Parameters::new(members([(name, ParameterValue::flag(true))])),
        Err(InvalidValue::ParameterName)
    );
}

#[test]
fn a_name_of_64_characters_is_kept_and_one_of_65_is_refused() {
    let longest = "a".repeat(64);
    let too_long = "a".repeat(65);

    assert!(Parameters::new(members([(&longest, ParameterValue::flag(true))])).is_ok());
    assert_eq!(
        Parameters::new(members([(&too_long, ParameterValue::flag(true))])),
        Err(InvalidValue::ParameterName)
    );
}

#[test]
fn camel_case_names_with_digits_are_accepted() {
    let parameters = Parameters::new(members([("orderId2", text("x"))])).unwrap();

    assert_eq!(parameters.to_json(), r#"{"orderId2":"x"}"#);
}

#[test]
fn parameters_of_exactly_4096_bytes_are_kept_and_one_byte_more_is_refused() {
    let exact = exact_members(4096);
    let over = exact_members(4097);

    assert_eq!(Parameters::new(exact).unwrap().to_json().len(), 4096);
    assert_eq!(Parameters::new(over), Err(InvalidValue::ParametersSize));
}

/// Members of 256-character texts under one-letter names, with a last text that makes the compact
/// object exactly `bytes` bytes long.
fn exact_members(bytes: usize) -> BTreeMap<String, ParameterValue> {
    let mut members = BTreeMap::new();
    let mut names = ('a'..='z').map(String::from);
    // Each member costs its text, two quotes for the name, two for the text, a colon and a comma.
    let mut length = 2_usize;
    while length < bytes {
        let overhead = if members.is_empty() { 6 } else { 7 };
        let take = bytes
            .saturating_sub(length)
            .saturating_sub(overhead)
            .min(256);
        members.insert(names.next().unwrap(), text(&"x".repeat(take)));
        length = length.saturating_add(overhead).saturating_add(take);
    }
    members
}

#[test]
fn the_limits_are_those_of_the_decision() {
    assert_eq!(Parameters::MAX_BYTES, 4096);
    assert_eq!(Parameters::MAX_NAME_CHARS, 64);
    assert_eq!(ParameterValue::MAX_TEXT_CHARS, 256);
}

#[test]
fn the_names_are_checked_before_the_size() {
    let mut oversized = exact_members(4097);
    oversized.insert("Bad".to_owned(), ParameterValue::flag(true));

    assert_eq!(Parameters::new(oversized), Err(InvalidValue::ParameterName));
}

#[rstest]
#[case("a", true)]
#[case("orderId2", true)]
#[case("", false)]
#[case("Order", false)]
#[case("1a", false)]
#[case("a_b", false)]
fn a_name_is_checked_without_building_parameters(#[case] name: &str, #[case] valid: bool) {
    assert_eq!(Parameters::is_name(name), valid);
}
