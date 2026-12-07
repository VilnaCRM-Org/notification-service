use event_stream_application::{IamStatus, NodeState, NodeStatus};
use event_stream_infrastructure::Exposition;
use serde_json::{Value, json};

use super::write_iam_counters;
use crate::openapi::document;

fn entry() -> Value {
    serde_json::to_value(document()).unwrap()["paths"]["/metrics"]["get"].clone()
}

#[test]
fn the_operation_is_listed_outside_api_under_its_own_tag() {
    let entry = entry();

    assert_eq!(entry["operationId"], "metrics_get");
    assert_eq!(entry["tags"], json!(["Metrics"]));
    assert!(entry.get("parameters").is_none());
}

#[test]
fn the_operation_answers_the_text_exposition_and_a_problem() {
    let entry = entry();

    let ok = &entry["responses"]["200"];
    assert!(ok["content"]["text/plain"]["example"].is_string());
    assert_eq!(ok["headers"]["cache-control"]["schema"]["type"], "string");
    assert!(entry["responses"]["default"]["content"]["application/problem+json"].is_object());
}

#[test]
fn the_tag_is_described() {
    let document = serde_json::to_value(document()).unwrap();

    let tag = document["tags"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tag| tag["name"] == "Metrics")
        .unwrap();

    assert!(tag["description"].as_str().unwrap().contains("Prometheus"));
}

fn status(evicted: u64, revoked: u64) -> NodeStatus {
    NodeStatus {
        state: NodeState::Ready,
        reason: None,
        broker_reachable: true,
        position: None,
        end_offset: None,
        lag: None,
        window_first: None,
        window_last: None,
        subscribers: 0,
        rejected_records: 0,
        retention_losses: 0,
        replay_capped: 0,
        iam: IamStatus {
            state: None,
            reason: None,
            position: None,
            end_offset: None,
            lag: None,
            rejected_records: 0,
            closed_streams: 0,
        },
        recent_closures_evicted: evicted,
        registrations_revoked: revoked,
    }
}

#[test]
fn the_two_counters_of_the_hub_are_exposed_with_the_counts_it_reports() {
    let mut out = Exposition::new();

    write_iam_counters(&mut out, &status(3, 5));
    let text = out.finish();

    assert!(text.contains("# TYPE notification_iam_recent_closures_evicted_total counter\n"));
    assert!(text.contains("\nnotification_iam_recent_closures_evicted_total 3\n"));
    assert!(text.contains("# TYPE notification_iam_registrations_revoked_total counter\n"));
    assert!(text.contains("\nnotification_iam_registrations_revoked_total 5\n"));
}
