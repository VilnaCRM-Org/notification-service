use proptest::prelude::{Strategy as _, any};
use rstest::rstest;

use super::PrincipalText;
use crate::error::InvalidPrincipalText;

fn accepted(value: &str) -> Result<String, InvalidPrincipalText> {
    PrincipalText::new(value.to_owned()).map(|text| text.as_str().to_owned())
}

#[rstest]
#[case("a")]
#[case("!")]
#[case("~")]
#[case("user-42")]
#[case("018f2f4e-9c1b:7a52/8d3f")]
fn accepts_visible_ascii(#[case] value: &str) {
    assert_eq!(accepted(value), Ok(value.to_owned()));
}

#[rstest]
#[case("")]
#[case(" ")]
#[case("a b")]
#[case("a\n")]
#[case("a\u{7f}")]
#[case("a\u{1f}")]
#[case("\u{e9}")]
#[case("\u{1f600}")]
fn refuses_empty_space_control_and_non_ascii(#[case] value: &str) {
    assert_eq!(accepted(value), Err(InvalidPrincipalText));
}

#[test]
fn accepts_exactly_255_characters_and_refuses_256() {
    assert!(accepted(&"a".repeat(255)).is_ok());
    assert_eq!(accepted(&"a".repeat(256)), Err(InvalidPrincipalText));
}

#[test]
fn counts_bytes_so_a_wide_character_never_slips_under_the_bound() {
    assert_eq!(accepted(&"\u{e9}".repeat(128)), Err(InvalidPrincipalText));
}

proptest::proptest! {
    #[test]
    fn every_visible_ascii_text_of_a_valid_length_is_accepted(
        value in proptest::string::string_regex("[!-~]{1,255}").unwrap().prop_map(|v| v)
    ) {
        proptest::prop_assert_eq!(accepted(&value), Ok(value));
    }

    #[test]
    fn a_text_with_a_forbidden_character_is_refused(prefix in "[!-~]{0,10}", bad in any::<char>()) {
        proptest::prop_assume!(!bad.is_ascii_graphic());
        proptest::prop_assert_eq!(accepted(&format!("{prefix}{bad}")), Err(InvalidPrincipalText));
    }
}
