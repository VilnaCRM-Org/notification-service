use history_domain::{CatchUpParameter, HistoryError, InvalidValue, ViewParameter};
use rstest::rstest;
use shared_application::http::{Problem, TYPE_BLANK, TYPE_VALIDATION_FAILED, Violation};

use super::HistoryFailure;

#[test]
fn not_found_is_the_404_problem_with_a_fixed_text() {
    let problem = Problem::from(HistoryFailure(HistoryError::NotFound));

    assert_eq!(problem.status, 404);
    assert_eq!(problem.r#type, TYPE_BLANK);
    assert_eq!(problem.title, "Not Found");
    assert_eq!(
        problem.detail.as_deref(),
        Some("The notification was not found.")
    );
    assert_eq!(problem.violations, []);
}

#[test]
fn unavailable_is_the_503_problem_with_a_fixed_text() {
    let problem = Problem::from(HistoryFailure(HistoryError::Unavailable));

    assert_eq!(problem.status, 503);
    assert_eq!(problem.r#type, TYPE_BLANK);
    assert_eq!(problem.title, "Service Unavailable");
    assert_eq!(
        problem.detail.as_deref(),
        Some("The notification history is unavailable.")
    );
}

#[test]
fn an_unknown_cursor_is_the_410_problem_of_its_own_type_with_one_text() {
    let problem = Problem::from(HistoryFailure(HistoryError::CursorUnknown));

    assert_eq!(problem.status, 409);
    assert_eq!(problem.r#type, "/problems/cursor-unknown");
    assert_eq!(problem.title, "Conflict");
    assert_eq!(
        problem.detail.as_deref(),
        Some(
            "The cursor does not belong to this user or is no longer valid; list the notifications from scratch."
        )
    );
    assert_eq!(problem.violations, []);
}

#[rstest]
#[case::owner_required(InvalidValue::OwnerRequired, "userId", "required")]
#[case::owner_length(InvalidValue::OwnerLength, "userId", "length")]
#[case::owner_pattern(InvalidValue::OwnerPattern, "userId", "pattern")]
#[case::notification_id(InvalidValue::NotificationId, "id", "format")]
#[case::cursor(InvalidValue::Cursor, "cursor", "format")]
#[case::page_size(InvalidValue::PageSize, "limit", "range")]
#[case::after(InvalidValue::AfterCursor, "after", "format")]
#[case::since(InvalidValue::Since, "since", "format")]
#[case::types(InvalidValue::TypesCount, "types", "max_items")]
#[case::project(InvalidValue::ProjectPattern, "projectId", "pattern")]
#[case::flag(InvalidValue::WithoutProject, "withoutProject", "format")]
fn an_invalid_input_is_the_422_problem_with_one_violation_on_its_field(
    #[case] invalid: InvalidValue,
    #[case] property_path: &str,
    #[case] code: &str,
) {
    let problem = Problem::from(HistoryFailure(HistoryError::InvalidInput(invalid)));

    assert_eq!(problem.status, 422);
    assert_eq!(problem.r#type, TYPE_VALIDATION_FAILED);
    assert_eq!(
        problem.violations,
        [Violation {
            property_path: property_path.to_owned(),
            message: invalid.to_string(),
            code: code.to_owned(),
        }]
    );
}

#[test]
fn a_history_error_converts_into_a_failure_that_reads_like_it() {
    let failure = HistoryFailure::from(HistoryError::NotFound);

    assert_eq!(failure, HistoryFailure(HistoryError::NotFound));
    assert_eq!(failure.to_string(), HistoryError::NotFound.to_string());
}

#[test]
fn an_invalid_value_converts_into_a_failure_with_invalid_input() {
    let failure = HistoryFailure::from(InvalidValue::OwnerRequired);

    assert_eq!(
        failure,
        HistoryFailure(HistoryError::InvalidInput(InvalidValue::OwnerRequired))
    );
}

#[rstest]
#[case::cursor_with_after(InvalidValue::CursorConflict(CatchUpParameter::After), "after")]
#[case::cursor_with_since(InvalidValue::CursorConflict(CatchUpParameter::Since), "since")]
#[case::types(InvalidValue::ViewConflict(ViewParameter::Types), "types")]
#[case::project(InvalidValue::ViewConflict(ViewParameter::ProjectId), "projectId")]
#[case::flag(
    InvalidValue::ViewConflict(ViewParameter::WithoutProject),
    "withoutProject"
)]
fn a_conflict_between_parameters_is_the_409_problem_of_the_same_body(
    #[case] invalid: InvalidValue,
    #[case] property_path: &str,
) {
    let problem = Problem::from(HistoryFailure(HistoryError::InvalidInput(invalid)));

    assert_eq!(problem.status, 409);
    assert_eq!(problem.title, "Conflict");
    assert_eq!(problem.r#type, TYPE_VALIDATION_FAILED);
    assert_eq!(
        problem.violations,
        [Violation {
            property_path: property_path.to_owned(),
            message: invalid.to_string(),
            code: "conflict".to_owned(),
        }]
    );
}
