//! Unit tests of the steps of scenario 1; only the target `org_harness` includes this file.

use serde_json::{Value, json};

use crate::clients::ClientError;
use crate::clients::Frame;
use crate::clients::frames::Scope;
use crate::report::failure_of;
use crate::steps::s1::*;

fn frame(id: &str, event_type: &str, data: &Value) -> Frame {
    Frame {
        id: Some("1-0".to_owned()),
        event_type: event_type.to_owned(),
        scope: Scope::default(),
        data: json!({ "id": id, "type": event_type, "data": data }),
    }
}

fn error(component: &'static str, what: &str) -> ClientError {
    ClientError {
        component,
        what: what.to_owned(),
    }
}

#[test]
fn the_six_clients_are_named_by_user_and_transport() {
    assert_eq!(
        labels(),
        [
            "A/SSE",
            "A/WebSocket",
            "A/GraphQL",
            "B/SSE",
            "B/WebSocket",
            "B/GraphQL",
        ]
        .map(str::to_owned)
    );
    assert_eq!(client_label("A", "SSE"), "A/SSE");
}

#[test]
fn the_broadcast_carries_the_three_fields_of_its_schema() {
    assert_eq!(
        broadcast_data("m", "t", "info"),
        json!({"message": "m", "title": "t", "level": "info"})
    );
}

#[test]
fn a_frame_that_is_the_written_event_passes() {
    let data = broadcast_data("m", "t", "info");
    let received = frame("e1", "crm.broadcast", &data);
    assert_eq!(verify(&received, "e1", &data), Ok(()));
}

#[test]
fn a_frame_of_another_event_type_or_data_is_refused_with_what_differs() {
    let data = broadcast_data("m", "t", "info");
    let other_id = verify(&frame("e2", "crm.broadcast", &data), "e1", &data).expect_err("id");
    assert!(
        other_id.contains("e1") && other_id.contains("e2"),
        "{other_id}"
    );
    let other_type = verify(&frame("e1", "crm.other", &data), "e1", &data).expect_err("type");
    assert!(other_type.contains("crm.other"), "{other_type}");
    let other_data = verify(
        &frame("e1", "crm.broadcast", &broadcast_data("x", "t", "info")),
        "e1",
        &data,
    )
    .expect_err("data");
    assert!(other_data.contains("data of the event e1"), "{other_data}");
}

#[test]
fn six_deliveries_are_clean() {
    let outcomes: Vec<Outcome> = labels().into_iter().map(|label| (label, Ok(()))).collect();
    assert_eq!(attribute(&outcomes), Ok(()));
}

#[test]
fn a_refusal_of_the_gateway_is_blamed_on_the_gateway() {
    let mut outcomes: Vec<Outcome> = labels().into_iter().map(|label| (label, Ok(()))).collect();
    outcomes[3].1 = Err(error("gateway", "the stream answered 503"));
    let text = attribute(&outcomes).expect_err("a refusal");
    assert_eq!(failure_of(&text, "step").component, "gateway");
    assert!(text.contains("B/SSE"), "{text}");
}

#[test]
fn a_missing_frame_while_the_others_delivered_is_blamed_on_the_service_and_names_both_groups() {
    let mut outcomes: Vec<Outcome> = labels().into_iter().map(|label| (label, Ok(()))).collect();
    outcomes[1].1 = Err(error("notification-service", "no frame within 15000 ms"));
    let text = attribute(&outcomes).expect_err("a missing frame");
    assert_eq!(failure_of(&text, "step").component, "notification-service");
    assert!(text.contains("A/WebSocket"), "{text}");
    assert!(
        text.contains("A/SSE") && text.contains("B/GraphQL"),
        "{text}"
    );
}

#[test]
fn when_no_client_got_the_event_the_text_says_so() {
    let outcomes: Vec<Outcome> = labels()
        .into_iter()
        .map(|label| {
            (
                label,
                Err(error("notification-service", "no frame within 15000 ms")),
            )
        })
        .collect();
    let text = attribute(&outcomes).expect_err("none delivered");
    assert!(text.contains("no other client"), "{text}");
}

#[test]
fn the_feature_runs_scenario_1_in_the_org_suite_and_is_not_pending() {
    let found = crate::pending::scan_text(
        "01_s1_broadcast.feature",
        include_str!("../features/01_s1_broadcast.feature"),
    )
    .expect("a feature");
    assert_ne!(found.len(), 0);
    for scenario in found {
        assert!(scenario.tags.contains(&"S1".to_owned()), "{scenario:?}");
        assert!(scenario.tags.contains(&"org".to_owned()), "{scenario:?}");
        assert!(
            !scenario.tags.contains(&"pending".to_owned()),
            "{scenario:?}"
        );
    }
}
