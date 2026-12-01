use history_domain::{HistoryState, HistoryStatus};
use rstest::rstest;
use serde_json::json;

use super::HistoryStatusResponse;

#[rstest]
#[case(HistoryState::Ready, "ready")]
#[case(HistoryState::Starting, "starting")]
#[case(HistoryState::Degraded, "degraded")]
fn the_status_names_its_state_and_both_flags_in_camel_case(
    #[case] state: HistoryState,
    #[case] label: &str,
) {
    let response = HistoryStatusResponse::from(HistoryStatus {
        state,
        database_reachable: true,
        consumer_running: false,
    });

    assert_eq!(
        serde_json::to_value(&response).unwrap(),
        json!({"state": label, "databaseReachable": true, "consumerRunning": false})
    );
}
