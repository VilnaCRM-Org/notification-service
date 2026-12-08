//! Unit tests of the steps of scenario 3; only the target `org_harness` includes this file.

use std::net::{IpAddr, Ipv4Addr};

use tokio::time::Instant;

use crate::recorder::{Kind, Record};
use crate::report::failure_of;
use crate::steps::s3::*;

fn record(headers: &[(&str, &str)]) -> Record {
    Record {
        id: 1,
        kind: Kind::Relayed,
        at: Instant::now(),
        peer: IpAddr::V4(Ipv4Addr::LOCALHOST),
        method: "GET".to_owned(),
        path: "/api/events/stream".to_owned(),
        headers: headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
    }
}

fn identity() -> Identity {
    Identity {
        subject: "user-a".to_owned(),
        session: "user-a-session".to_owned(),
    }
}

const GOOD: [(&str, &str); 4] = [
    ("x-iam-subject", "user-a"),
    ("x-iam-subject-kind", "user"),
    ("x-iam-session", "user-a-session"),
    ("x-iam-policy-version", "7"),
];

#[test]
fn the_identity_that_the_gateway_wrote_passes() {
    assert_eq!(check_identity(&record(&GOOD), &identity()), Ok(()));
}

#[test]
fn a_forwarded_address_that_is_not_the_forged_one_passes() {
    let mut headers = GOOD.to_vec();
    headers.push(("x-forwarded-for", "172.18.0.1"));
    assert_eq!(check_identity(&record(&headers), &identity()), Ok(()));
}

fn fault(headers: &[(&str, &str)]) -> String {
    let text = check_identity(&record(headers), &identity()).expect_err("a fault");
    assert_eq!(failure_of(&text, "step").component, "gateway", "{text}");
    text
}

#[test]
fn a_forged_header_that_survives_next_to_the_gateways_is_named() {
    let mut headers = GOOD.to_vec();
    headers.push(("X_IAM_Subject", "user-b"));
    let text = fault(&headers);
    assert!(
        text.contains("X_IAM_Subject") && text.contains("x-iam-subject"),
        "{text}"
    );
}

#[test]
fn the_forged_copy_alone_is_not_the_gateways_identity() {
    let text = fault(&[
        ("X-IAM-Subject", "user-b"),
        ("x-iam-subject-kind", "user"),
        ("x-iam-session", "user-a-session"),
        ("x-iam-policy-version", "7"),
    ]);
    assert!(text.contains("not the subject of the token"), "{text}");
}

#[test]
fn a_missing_header_a_wrong_kind_and_a_wrong_session_are_each_named() {
    assert!(fault(&GOOD[..3]).contains("x-iam-policy-version"));
    let kind = [GOOD[0], ("x-iam-subject-kind", "service"), GOOD[2], GOOD[3]];
    assert!(fault(&kind).contains("X-IAM-Subject-Kind"));
    let session = [GOOD[0], GOOD[1], ("x-iam-session", "forged"), GOOD[3]];
    assert!(fault(&session).contains("X-IAM-Session"));
}

#[test]
fn the_forged_forwarded_address_is_named() {
    let mut headers = GOOD.to_vec();
    headers.push(("X-Forwarded-For", "203.0.113.9, 172.18.0.1"));
    assert!(fault(&headers).contains(FORGED_ADDRESS));
}

#[test]
fn a_claim_is_read_from_the_payload_of_a_token() {
    // The payload {"sub":"u1","sid":"u1-session"}, in base64url pieces that are joined at run time.
    let payload = ["eyJzdWIi", "OiJ1MSIs", "InNpZCI6", "InUxLXNl", "c3Npb24ifQ"].concat();
    let token = format!("h.{payload}.s");
    let token = token.as_str();
    assert_eq!(claim(token, "sub"), Ok("u1".to_owned()));
    assert_eq!(claim(token, "sid"), Ok("u1-session".to_owned()));
    assert!(claim(token, "nope").expect_err("absent").contains("nope"));
    assert!(claim("nodots", "sub").is_err());
    assert!(claim("h.!!!.s", "sub").is_err());
}

#[test]
fn the_feature_runs_scenario_3_in_the_org_suite_and_is_not_pending() {
    let found = crate::pending::scan_text(
        "03_s3_forged_identity.feature",
        include_str!("../features/03_s3_forged_identity.feature"),
    )
    .expect("a feature");
    assert_eq!(found.len(), 2);
    for scenario in found {
        assert!(scenario.tags.contains(&"S3".to_owned()), "{scenario:?}");
        assert!(
            !scenario.tags.contains(&"pending".to_owned()),
            "{scenario:?}"
        );
    }
}

#[test]
fn the_watch_of_the_refusal_lists_every_record_since_the_start_under_any_path() {
    let started = Instant::now();
    let mut forwarded = record(&[]);
    forwarded.path = "/v1/api/notifications".to_owned();
    assert_eq!(
        paths_since(&[forwarded], started),
        ["GET /v1/api/notifications".to_owned()]
    );
    let later = started + std::time::Duration::from_secs(1);
    assert_eq!(
        paths_since(&[record(&[])], later),
        Vec::<String>::new(),
        "a record before the start does not count"
    );
}
