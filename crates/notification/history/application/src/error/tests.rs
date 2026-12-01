use history_domain::{HistoryError, InvalidValue};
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

#[rstest]
#[case::owner_required(InvalidValue::OwnerRequired, "userId", "required")]
#[case::owner_length(InvalidValue::OwnerLength, "userId", "length")]
#[case::owner_pattern(InvalidValue::OwnerPattern, "userId", "pattern")]
#[case::notification_id(InvalidValue::NotificationId, "id", "format")]
#[case::cursor(InvalidValue::Cursor, "cursor", "format")]
#[case::page_size(InvalidValue::PageSize, "limit", "range")]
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
