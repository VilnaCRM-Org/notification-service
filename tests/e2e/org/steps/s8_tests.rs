//! Unit tests of the steps of scenario 8; only the target `org_harness` includes this file.

use std::path::Path;

use crate::pending;
use crate::steps::s8::*;
use std::collections::BTreeSet;

#[test]
fn the_policy_of_the_stream_route_is_read_from_the_seeded_routes() {
    let policy = policy_of(ROUTES, STREAM).expect("a policy");
    assert_eq!(policy.max_age, 600);
    assert_eq!(policy.methods, BTreeSet::from(["get".to_owned()]));
    assert!(policy.headers.contains("last-event-id"), "{policy:?}");
    assert!(policy_of(ROUTES, "/api/nothing").is_err());
    assert!(policy_of("nope", STREAM).is_err());
    assert!(
        policy_of(
            r#"{"routes":[{"pathPattern":"/x","methods":["GET"],"cors":{"methods":[]}}]}"#,
            "/x"
        )
        .expect_err("no headers")
        .contains("cors.headers")
    );
    assert!(
        policy_of(
            r#"{"routes":[{"pathPattern":"/x","methods":["GET"],"cors":{"methods":[],"headers":[]}}]}"#,
            "/x"
        )
        .expect_err("no max age")
        .contains("maxAgeSeconds")
    );
}

#[test]
fn the_members_of_a_header_are_lower_cased_trimmed_and_unique() {
    assert_eq!(
        members("GET, Last-Event-ID ,get,,"),
        BTreeSet::from(["get".to_owned(), "last-event-id".to_owned()])
    );
}

#[test]
fn the_origins_are_the_crm_and_another_one() {
    assert_eq!((origin_named("CRM"), origin_named("other")), (CRM, EVIL));
}

#[test]
#[should_panic(expected = "is not CRM or other")]
fn another_origin_name_is_a_fault_of_the_harness() {
    assert_eq!(origin_named("nobody"), CRM);
}

#[test]
fn the_csp_scenario_of_the_crm_page_waits_on_xr_6_and_the_rest_runs() {
    let found = pending::scan(&Path::new(env!("CARGO_MANIFEST_DIR")).join("org/features"))
        .expect("the features are read");
    let own: Vec<_> = found
        .iter()
        .filter(|found| found.file.contains("08_s8_cors_csp"))
        .collect();
    assert!(own.len() >= 2, "{own:?}");
    for scenario in &own {
        assert!(
            scenario.tags.contains(&"S8".to_owned()) && scenario.tags.contains(&"org".to_owned()),
            "{scenario:?}"
        );
    }
    let pending_ones: Vec<_> = own
        .iter()
        .filter(|scenario| scenario.tags.contains(&"pending".to_owned()))
        .collect();
    assert_eq!(pending_ones.len(), 1, "{pending_ones:?}");
    assert!(pending_ones[0].tags.contains(&"dep_XR_6".to_owned()));
    assert!(pending_ones[0].name.contains("connect-src"));
}
