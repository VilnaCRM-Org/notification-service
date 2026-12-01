use super::HistoryError;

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
        HistoryError::InvalidInput.to_string(),
        "The notification history input is invalid."
    );
}

#[test]
fn variants_compare_by_kind() {
    assert_eq!(HistoryError::NotFound, HistoryError::NotFound);
    assert_ne!(HistoryError::NotFound, HistoryError::Unavailable);
}
