use std::sync::Arc;

use rstest::rstest;

use super::{HistoryState, HistoryStatus, HistoryStatusSource};

#[rstest]
#[case::ready(HistoryState::Ready, "ready")]
#[case::starting(HistoryState::Starting, "starting")]
#[case::degraded(HistoryState::Degraded, "degraded")]
fn a_state_has_its_label(#[case] state: HistoryState, #[case] label: &str) {
    assert_eq!(state.label(), label);
}

#[derive(Debug)]
struct Down;

impl HistoryStatusSource for Down {
    fn status(&self) -> HistoryStatus {
        HistoryStatus {
            state: HistoryState::Degraded,
            database_reachable: false,
            consumer_running: false,
        }
    }
}

#[test]
fn the_source_is_used_as_a_shared_trait_object() {
    let source: Arc<dyn HistoryStatusSource> = Arc::new(Down);

    assert_eq!(
        source.status(),
        HistoryStatus {
            state: HistoryState::Degraded,
            database_reachable: false,
            consumer_running: false,
        }
    );
}
