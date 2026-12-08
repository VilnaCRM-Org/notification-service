//! Unit tests of the steps of scenario 5; only the target `org_harness` includes this file.

use std::path::Path;

use crate::clients::frames::Scope;
use crate::clients::{Frame, percent_encode};
use crate::pending;
use crate::steps::s5::*;
use serde_json::json;

fn frame(id: &str, event_type: &str) -> Frame {
    Frame {
        id: None,
        event_type: event_type.to_owned(),
        scope: Scope::default(),
        data: json!({ "id": id }),
    }
}

#[test]
fn the_ids_of_a_replay_leave_out_the_signal() {
    let frames = [
        frame("e1", TYPE),
        frame("e2", TYPE),
        Frame {
            data: json!({ "status": "live" }),
            ..frame("", "CatchUp")
        },
    ];
    assert_eq!(ids_of(&frames), vec!["e1".to_owned(), "e2".to_owned()]);
}

#[test]
fn the_view_names_the_type_and_every_project() {
    assert_eq!(percent_encode(TYPE), "user.account.email_changed");
    assert_eq!(percent_encode(FORGED), FORGED);
}

#[test]
fn the_feature_has_the_scenarios_of_the_story_and_none_of_them_is_pending() {
    let found = pending::scan(&Path::new(env!("CARGO_MANIFEST_DIR")).join("org/features"))
        .expect("the features are read");
    let own: Vec<_> = found
        .iter()
        .filter(|found| found.file.contains("05_s5_resume"))
        .collect();
    assert_eq!(own.len(), 4, "{own:?}");
    for scenario in own {
        assert!(
            scenario.tags.contains(&"S5".to_owned()) && scenario.tags.contains(&"org".to_owned()),
            "{scenario:?}"
        );
        assert!(
            !scenario.tags.contains(&"pending".to_owned()),
            "{scenario:?}"
        );
    }
}
