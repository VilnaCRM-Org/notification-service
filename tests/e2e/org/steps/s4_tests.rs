//! Unit tests of the steps of scenario 4; only the target `org_harness` includes this file.

use std::path::Path;

use serde_json::json;

use crate::pending::{self, Found};
use crate::steps::s4::*;
use crate::tokens::Token;
use serde_json::Value;

const OWNER: &str = "0194f7a0-0000-7000-8000-000000000001";
const ID: &str = "01a252da-ff2a-72ef-a4dc-e2614543ab1a";

fn envelope() -> Value {
    json!({
        "id": ID, "type": TYPE, "occurredAt": "2026-12-07T10:00:00Z",
        "userId": OWNER, "data": {"customerId": "c-1", "name": "Acme"}
    })
}

fn feature(path: &str) -> Vec<Found> {
    let text = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(path))
        .expect("the feature is read");
    pending::scan_text("04_s4_core_service.feature", &text).expect("the feature is scanned")
}

/// The check that ties the tag to the producer: no real producer, so every scenario of the feature is pending.
fn guard(found: &[Found], producer_exists: bool) -> Result<(), String> {
    if producer_exists {
        return Ok(());
    }
    let names: Vec<&str> = found
        .iter()
        .filter(|found| !found.tags.iter().any(|tag| tag == pending::PENDING))
        .map(|found| found.name.as_str())
        .collect();
    if names.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "scenario 4 lost its @pending tag while RealProducer has no implementation: {names:?}"
        ))
    }
}

#[test]
fn the_feature_is_pending_on_xr_4_in_every_scenario_while_no_real_producer_exists() {
    let found = feature("org/features/04_s4_core_service.feature");
    assert_ne!(found.len(), 0);
    for scenario in &found {
        for tag in ["S4", "org", "pending", "dep_XR_4"] {
            assert!(
                scenario.tags.iter().any(|have| have == tag),
                "{} lacks @{tag}: {:?}",
                scenario.name,
                scenario.tags
            );
        }
    }
    let available = NotAvailable::AVAILABLE;
    assert!(!available);
    assert_eq!(guard(&found, NotAvailable::AVAILABLE), Ok(()));
}

#[test]
fn a_feature_that_loses_its_pending_tag_fails_the_guard_while_nothing_implements_the_producer() {
    let text = "@org @S4\nFeature: x\n\n  Scenario: runs\n    Given a\n";
    let found = pending::scan_text("f.feature", text).expect("scanned");
    let error = guard(&found, false).expect_err("a scenario without @pending");
    assert!(
        error.contains("runs") && error.contains("@pending"),
        "{error}"
    );
    assert_eq!(guard(&found, true), Ok(()));
}

#[test]
fn the_register_blocks_scenario_4_on_xr_4() {
    let register = pending::Register::standard().expect("the register");
    let entry = register.get("XR-4").expect("XR-4");
    assert!(entry.blocks.contains(&"S4".to_owned()));
    assert_eq!(entry.number, 396);
}

#[test]
fn the_agreed_envelope_passes_and_each_fault_is_named() {
    assert_eq!(check_envelope(&envelope(), OWNER), Ok(()));
    let with = |member: &str, value: Value| {
        let mut changed = envelope();
        changed[member] = value;
        changed
    };
    let upper = with("id", json!(ID.to_uppercase()));
    assert!(
        check_envelope(&upper, OWNER)
            .expect_err("upper case")
            .contains("lowercase UUID")
    );
    let named = with("id", json!("customer_created_9f2c"));
    assert!(
        check_envelope(&named, OWNER)
            .expect_err("not a uuid")
            .contains("lowercase UUID")
    );
    let other = with("userId", json!("someone-else"));
    assert!(
        check_envelope(&other, OWNER)
            .expect_err("owner")
            .contains("owner")
    );
    let kind = with("type", json!("crm.customer.deleted"));
    assert!(
        check_envelope(&kind, OWNER)
            .expect_err("type")
            .contains("type")
    );
    assert!(
        check_envelope(&json!({}), OWNER)
            .expect_err("no id")
            .contains("no `id`")
    );
    let mail = with("data", json!({"contact": {"E-Mail": "a@b.test"}}));
    assert!(
        check_envelope(&mail, OWNER)
            .expect_err("mail")
            .contains("personal member")
    );
    let phone = with("data", json!({"list": [{"phoneNumber": "1"}]}));
    assert!(
        check_envelope(&phone, OWNER)
            .expect_err("phone")
            .contains("personal member")
    );
}

#[test]
fn a_uuid_needs_five_groups_of_lowercase_hexadecimal_digits() {
    assert!(is_lowercase_uuid(ID));
    assert!(!is_lowercase_uuid("01a252da-ff2a-72ef-a4dc-e2614543ab1"));
    assert!(!is_lowercase_uuid("01a252da-ff2a-72ef-a4dc-e2614543ab1g"));
    assert!(!is_lowercase_uuid("01a252daff2a72efa4dce2614543ab1a"));
}

#[tokio::test]
async fn the_only_implementation_reports_that_it_is_not_available() {
    let token = Token::parse("aGVhZGVy.eyJpYXQiOjEwMDB9.c2ln").expect("a token");
    for result in [
        NotAvailable.create_customer(&token).await.map(drop),
        NotAvailable.change_password("u").await,
        NotAvailable.envelopes_of(TYPE).await.map(drop),
    ] {
        let error = result.expect_err("not available");
        assert_eq!(error.component, "producer");
        assert!(error.what.contains("no real producer"), "{}", error.what);
    }
}
