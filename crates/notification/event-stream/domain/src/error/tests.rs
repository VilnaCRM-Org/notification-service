use rstest::rstest;

use super::{
    InvalidCatchUpCursor, InvalidCursor, InvalidEvent, InvalidPolicyVersion, InvalidPrincipalText,
};

#[rstest]
#[case(InvalidEvent::TypeLength, "length")]
#[case(InvalidEvent::TypePattern, "pattern")]
#[case(InvalidEvent::SequenceZero, "range")]
#[case(InvalidEvent::ScopeLength, "length")]
#[case(InvalidEvent::ScopePattern, "pattern")]
fn names_the_violation_code(#[case] error: InvalidEvent, #[case] code: &str) {
    assert_eq!(error.code(), code);
}

#[rstest]
#[case(
    InvalidEvent::TypeLength,
    "An event type must contain between 1 and 128 characters."
)]
#[case(
    InvalidEvent::TypePattern,
    "An event type must match ^[a-z][a-z0-9]*([._-][a-z0-9]+)*$."
)]
#[case(InvalidEvent::SequenceZero, "A sequence must be 1 or greater.")]
#[case(
    InvalidEvent::ScopeLength,
    "A user id or a project id must contain between 1 and 128 characters."
)]
#[case(
    InvalidEvent::ScopePattern,
    "A user id or a project id must match ^[A-Za-z0-9._:-]+$."
)]
fn states_the_rule(#[case] error: InvalidEvent, #[case] message: &str) {
    assert_eq!(error.to_string(), message);
}

#[test]
fn an_invalid_cursor_states_the_rule() {
    assert_eq!(
        InvalidCursor.to_string(),
        "A cursor must be a decimal unsigned 64-bit integer."
    );
}

#[test]
fn an_invalid_catch_up_cursor_states_the_rule_without_a_value() {
    assert_eq!(
        InvalidCatchUpCursor.to_string(),
        "A notification cursor must be 0 or n1.<16 hexadecimal digits>.<key>, the key at most 9007199254740991."
    );
}

#[test]
fn an_invalid_principal_text_states_the_rule_without_a_value() {
    assert_eq!(
        InvalidPrincipalText.to_string(),
        "A principal text must contain between 1 and 255 visible ASCII characters."
    );
}

#[test]
fn an_invalid_policy_version_states_the_rule_without_a_value() {
    assert_eq!(
        InvalidPolicyVersion.to_string(),
        "A policy version must be a decimal integer from 0 to 9223372036854775807."
    );
}
