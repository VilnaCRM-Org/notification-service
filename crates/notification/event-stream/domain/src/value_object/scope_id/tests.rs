use proptest::prelude::{Strategy as _, any};
use rstest::rstest;

use super::ScopeId;
use crate::error::InvalidEvent;

const MAX: usize = 128;

fn accepted(value: &str) -> Result<String, InvalidEvent> {
    ScopeId::new(value.to_owned()).map(|id| id.as_str().to_owned())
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
    assert_eq!(accepted(value), Err(InvalidEvent::ScopePattern));
}

#[test]
fn refuses_an_empty_id_as_a_length_fault() {
    assert_eq!(accepted(""), Err(InvalidEvent::ScopeLength));
}

#[test]
fn accepts_exactly_128_characters_and_refuses_129() {
    assert!(accepted(&"a".repeat(MAX)).is_ok());
    assert_eq!(
        accepted(&"a".repeat(MAX + 1)),
        Err(InvalidEvent::ScopeLength)
    );
}

#[test]
fn counts_characters_not_bytes_and_checks_the_length_first() {
    // 129 two-byte characters: too long, and also outside the grammar; the length wins.
    assert_eq!(
        accepted(&"\u{e9}".repeat(MAX + 1)),
        Err(InvalidEvent::ScopeLength)
    );
    // 128 two-byte characters fit the length and fail the grammar.
    assert_eq!(
        accepted(&"\u{e9}".repeat(MAX)),
        Err(InvalidEvent::ScopePattern)
    );
}

#[test]
fn displays_the_id_as_given() {
    let id = ScopeId::new("tenant:acme".to_owned()).unwrap();

    assert_eq!(id.to_string(), "tenant:acme");
    assert_eq!(id.as_str(), "tenant:acme");
}

#[test]
fn orders_by_bytes() {
    let low = ScopeId::new("A".to_owned()).unwrap();
    let high = ScopeId::new("a".to_owned()).unwrap();

    assert!(low < high);
}

proptest::proptest! {
    #[test]
    fn agrees_with_an_oracle_written_apart(value in any::<String>().prop_map(|text| text.chars().take(140).collect::<String>())) {
        let oracle = if !(1..=MAX).contains(&value.chars().count()) {
            Err(InvalidEvent::ScopeLength)
        } else if value.chars().all(|c| c.is_ascii_alphanumeric() || ".:_-".contains(c)) {
            Ok(value.clone())
        } else {
            Err(InvalidEvent::ScopePattern)
        };

        proptest::prop_assert_eq!(accepted(&value), oracle);
    }
}
