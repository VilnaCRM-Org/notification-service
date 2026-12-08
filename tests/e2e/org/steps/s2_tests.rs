//! Unit tests of the steps of scenario 2; only the target `org_harness` includes this file.

use crate::pending;
use crate::steps::s2::*;
use crate::tokens::Principal;
use std::path::Path;

fn scenarios() -> Vec<pending::Found> {
    pending::scan(&Path::new(env!("CARGO_MANIFEST_DIR")).join("org/features"))
        .expect("the features are read")
        .into_iter()
        .filter(|found| found.file.contains("02_s2_owner_only"))
        .collect()
}

#[test]
fn the_feature_runs_one_scenario_and_waits_on_two_legs() {
    let found = scenarios();
    let tags = |name: &str| -> Vec<String> {
        found
            .iter()
            .find(|found| found.name.contains(name))
            .unwrap_or_else(|| panic!("no scenario {name:?}"))
            .tags
            .clone()
    };
    let live = tags("reaches user A and nobody else");
    assert!(live.iter().all(|tag| tag != "pending"), "{live:?}");
    assert!(live.iter().any(|tag| tag == "S2") && live.iter().any(|tag| tag == "org"));
    let ownership = tags("another user's id");
    assert!(
        ownership.iter().any(|tag| tag == "pending") && ownership.contains(&"dep_XR_2".to_owned())
    );
    let real = tags("real producer");
    assert!(
        real.contains(&"pending".to_owned())
            && real.contains(&"dep_XR_1".to_owned())
            && real.contains(&"dep_XR_3".to_owned()),
        "{real:?}"
    );
}

#[test]
fn the_users_are_named_a_and_b_and_nobody_else() {
    assert_eq!(principal_named("A"), Principal::UserA);
    assert_eq!(principal_named("B"), Principal::UserB);
}

#[test]
#[should_panic(expected = "is not A or B")]
fn another_user_name_is_a_fault_of_the_harness() {
    assert_eq!(principal_named("C"), Principal::UserA);
}
