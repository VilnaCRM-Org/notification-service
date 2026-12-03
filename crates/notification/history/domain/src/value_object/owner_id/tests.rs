use rstest::rstest;

use super::OwnerId;
use crate::error::InvalidValue;

const MAX: usize = 128;

fn accepted(value: &str) -> Result<String, InvalidValue> {
    OwnerId::new(value.to_owned()).map(|id| id.as_str().to_owned())
}

#[rstest]
#[case("u1")]
#[case("a")]
#[case("USER_42")]
#[case("0")]
#[case("tenant:acme.project-7_a")]
#[case("018f2f4e-9c1b-7a52-8d3f-0123456789ab")]
fn accepts_the_grammar(#[case] value: &str) {
    assert_eq!(accepted(value), Ok(value.to_owned()));
}

#[rstest]
#[case("a b")]
#[case("a/b")]
#[case("a,b")]
#[case("a@b")]
#[case("a\n")]
#[case(" ")]
#[case("\u{e9}")]
#[case("u\u{0}")]
fn refuses_a_character_outside_the_grammar(#[case] value: &str) {
    assert_eq!(accepted(value), Err(InvalidValue::OwnerPattern));
}

#[test]
fn refuses_an_empty_id_as_a_length_fault() {
    assert_eq!(accepted(""), Err(InvalidValue::OwnerLength));
}

#[test]
fn accepts_exactly_128_characters_and_refuses_129() {
    assert!(accepted(&"a".repeat(MAX)).is_ok());
    assert_eq!(
        accepted(&"a".repeat(MAX + 1)),
        Err(InvalidValue::OwnerLength)
    );
}

#[test]
fn counts_characters_not_bytes_and_checks_the_length_first() {
    // 129 two-byte characters: too long, and also outside the grammar; the length wins.
    assert_eq!(
        accepted(&"\u{e9}".repeat(MAX + 1)),
        Err(InvalidValue::OwnerLength)
    );
    // 128 two-byte characters fit the length and fail the grammar.
    assert_eq!(
        accepted(&"\u{e9}".repeat(MAX)),
        Err(InvalidValue::OwnerPattern)
    );
}

#[test]
fn ids_compare_by_their_bytes() {
    let low = OwnerId::new("a".to_owned()).unwrap();
    let high = OwnerId::new("b".to_owned()).unwrap();

    assert!(low < high);
    assert_eq!(low, OwnerId::new("a".to_owned()).unwrap());
}

#[test]
fn debug_output_never_holds_the_id() {
    let id = OwnerId::new("secret-owner".to_owned()).unwrap();

    assert_eq!(format!("{id:?}"), "OwnerId(..)");
}

proptest::proptest! {
    #[test]
    fn agrees_with_an_oracle_on_any_text(value in "[A-Za-z0-9._:\\- /@]{0,140}") {
        let length = value.chars().count();
        let expected = if !(1..=MAX).contains(&length) {
            Err(InvalidValue::OwnerLength)
        } else if value.chars().all(|c| c.is_ascii_alphanumeric() || ".:_-".contains(c)) {
            Ok(value.clone())
        } else {
            Err(InvalidValue::OwnerPattern)
        };
        proptest::prop_assert_eq!(accepted(&value), expected);
    }

    #[test]
    fn every_id_of_the_grammar_is_accepted(value in "[A-Za-z0-9._:-]{1,128}") {
        proptest::prop_assert_eq!(accepted(&value), Ok(value));
    }
}
