use std::error::Error as _;

use rstest::rstest;

use super::{CatchUpParameter, HistoryError, InvalidValue};

#[test]
fn every_variant_has_its_own_message() {
    assert_eq!(
        HistoryError::Unavailable.to_string(),
        "The notification history is unavailable."
    );
    assert_eq!(
        HistoryError::NotFound.to_string(),
        "The notification was not found."
    );
    assert_eq!(
        HistoryError::InvalidInput(InvalidValue::Cursor).to_string(),
        "The notification history input is invalid."
    );
}

#[test]
fn the_cursor_error_names_the_largest_cursor_the_service_accepts() {
    assert_eq!(
        InvalidValue::Cursor.to_string(),
        "A cursor must be a decimal number between 0 and 9007199254740991."
    );
}

#[test]
fn variants_compare_by_kind() {
    assert_eq!(HistoryError::NotFound, HistoryError::NotFound);
    assert_ne!(HistoryError::NotFound, HistoryError::Unavailable);
    assert_ne!(
        HistoryError::InvalidInput(InvalidValue::Cursor),
        HistoryError::InvalidInput(InvalidValue::PageSize)
    );
}

#[test]
fn an_invalid_value_converts_into_invalid_input_and_stays_its_source() {
    let error = HistoryError::from(InvalidValue::PageSize);

    assert_eq!(error, HistoryError::InvalidInput(InvalidValue::PageSize));
    assert_eq!(
        error.source().map(ToString::to_string),
        Some("A limit must be between 1 and 100.".to_owned())
    );
}

#[rstest]
#[case::owner_required(InvalidValue::OwnerRequired, "userId", "required")]
#[case::owner_length(InvalidValue::OwnerLength, "userId", "length")]
#[case::owner_pattern(InvalidValue::OwnerPattern, "userId", "pattern")]
#[case::notification_id(InvalidValue::NotificationId, "id", "format")]
#[case::type_length(InvalidValue::TypeLength, "type", "length")]
#[case::type_pattern(InvalidValue::TypePattern, "type", "pattern")]
#[case::occurred_at(InvalidValue::OccurredAt, "occurredAt", "format")]
#[case::parameter_name(InvalidValue::ParameterName, "parameters", "pattern")]
#[case::parameter_text(InvalidValue::ParameterText, "parameters", "length")]
#[case::parameter_chars(InvalidValue::ParameterChars, "parameters", "pattern")]
#[case::parameter_number(InvalidValue::ParameterNumber, "parameters", "format")]
#[case::parameters_size(InvalidValue::ParametersSize, "parameters", "range")]
#[case::cursor(InvalidValue::Cursor, "cursor", "format")]
#[case::page_size(InvalidValue::PageSize, "limit", "range")]
#[case::after_cursor(InvalidValue::AfterCursor, "after", "format")]
#[case::since(InvalidValue::Since, "since", "format")]
#[case::conflict_on_after(
    InvalidValue::CursorConflict(CatchUpParameter::After),
    "after",
    "conflict"
)]
#[case::conflict_on_since(
    InvalidValue::CursorConflict(CatchUpParameter::Since),
    "since",
    "conflict"
)]
fn a_violation_names_its_field_and_its_code(
    #[case] invalid: InvalidValue,
    #[case] field: &str,
    #[case] code: &str,
) {
    assert_eq!(invalid.field(), field);
    assert_eq!(invalid.code(), code);
}

#[test]
fn a_missing_owner_has_its_own_fixed_text() {
    assert_eq!(
        InvalidValue::OwnerRequired.to_string(),
        "A user id is required."
    );
}

#[rstest]
#[case::after_cursor(
    InvalidValue::AfterCursor,
    "An after cursor must be 0 or n1.<16 hexadecimal digits>.<key>."
)]
#[case::since(InvalidValue::Since, "A since time must be an RFC 3339 time in UTC.")]
#[case::conflict_on_after(
    InvalidValue::CursorConflict(CatchUpParameter::After),
    "A cursor cannot be combined with after or since."
)]
#[case::conflict_on_since(
    InvalidValue::CursorConflict(CatchUpParameter::Since),
    "A cursor cannot be combined with after or since."
)]
fn the_catch_up_violations_have_fixed_texts_without_a_value(
    #[case] invalid: InvalidValue,
    #[case] text: &str,
) {
    assert_eq!(invalid.to_string(), text);
}
