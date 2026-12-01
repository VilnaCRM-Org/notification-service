use serde_json::{Value, json};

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
