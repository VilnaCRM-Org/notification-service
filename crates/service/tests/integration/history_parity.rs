//! The envelope reader of the history against the one of the event stream: the same samples of the
//! producer kit, the same verdict. The two readers are separate code, so this test is what keeps
//! the rules from drifting apart.

use std::fs;
use std::path::{Path, PathBuf};

use event_stream_application::{RejectReason, parse_event};
use event_stream_domain::Offset;
use history_application::read_envelope;
use history_domain::SkipReason;
use serde_json::Value;

fn kit() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../producer-kit")
}

fn manifest() -> Value {
    serde_json::from_slice(&fs::read(kit().join("manifest.json")).unwrap()).unwrap()
}

fn max_bytes(manifest: &Value) -> usize {
    usize::try_from(manifest["maxDataBytes"].as_u64().unwrap()).unwrap()
}

/// Both readers on one value; the history reader must agree with the event stream on validity, id,
/// type and owner.
fn assert_parity(label: &str, value: Option<&[u8]>, max: usize) {
    let stream = parse_event(Offset::new(0), value, max);
    let history = read_envelope(value, max);
    match (stream, history) {
        (Ok(event), Ok(envelope)) => {
            assert_eq!(envelope.id.as_uuid(), event.id, "{label}: id");
            assert_eq!(
                envelope.type_code.as_str(),
                event.event_type.as_str(),
                "{label}: type"
            );
            assert_eq!(
                Some(envelope.owner.as_str()),
                event
                    .scope
                    .user
                    .as_ref()
                    .map(event_stream_domain::ScopeId::as_str),
                "{label}: owner"
            );
        }
        (Ok(event), Err(reason)) => {
            assert_eq!(
                event.scope.user, None,
                "{label}: history refused a scoped event"
            );
            assert_eq!(reason, SkipReason::NotScoped, "{label}");
        }
        (Err(RejectReason::TooLarge), Err(reason)) => {
            assert_eq!(reason, SkipReason::TooLarge, "{label}");
        }
        (Err(_), Err(reason)) => assert_eq!(reason, SkipReason::Invalid, "{label}"),
        (Err(rejected), Ok(_)) => {
            panic!("{label}: the history accepted what the stream rejects ({rejected})")
        }
    }
}

#[test]
fn every_sample_of_the_producer_kit_gets_the_same_verdict_from_both_readers() {
    let manifest = manifest();
    let max = max_bytes(&manifest);
    let samples = manifest["samples"].as_array().unwrap();
    assert_ne!(samples.len(), 0);
    for sample in samples {
        let file = sample["file"].as_str().unwrap();
        let value = fs::read(kit().join(file)).unwrap();
        assert_parity(file, Some(value.trim_ascii_end()), max);
    }
}

#[test]
fn a_scoped_sample_is_read_for_its_owner_and_an_unscoped_one_is_for_nobody() {
    let user = fs::read(kit().join("valid/user-scope.json")).unwrap();
    let minimal = fs::read(kit().join("valid/minimal.json")).unwrap();

    let owner = read_envelope(Some(user.trim_ascii_end()), 65_536)
        .unwrap()
        .owner;
    let unscoped = read_envelope(Some(minimal.trim_ascii_end()), 65_536).unwrap_err();

    assert_eq!(owner.as_str(), "5f2c-user:1");
    assert_eq!(unscoped, SkipReason::NotScoped);
}

#[test]
fn a_missing_value_and_a_value_at_and_over_the_limit_agree() {
    let max = max_bytes(&manifest());
    let head = r#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"crm.broadcast","occurredAt":"2026-11-14T10:00:00Z","userId":"u","data":""#;
    let fill = |bytes: usize| format!("{head}{}\"}}", "a".repeat(bytes - head.len() - 2));

    assert_parity("missing", None, max);
    assert_parity("at the limit", Some(fill(max).as_bytes()), max);
    assert_parity("over the limit", Some(fill(max + 1).as_bytes()), max);
}

#[test]
fn members_that_the_two_readers_ignore_or_refuse_alike() {
    let max = 65_536;
    let base = r#""id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"a.b","occurredAt":"2026-11-14T10:00:00Z","data":{}"#;
    for (label, extra) in [
        ("user and project", r#","userId":"u","projectId":"p""#),
        ("project only", r#","projectId":"p""#),
        ("bad project", r#","userId":"u","projectId":"a b""#),
        ("null user", r#","userId":null"#),
        ("number user", r#","userId":5"#),
        ("unknown member", r#","userId":"u","other":[1]"#),
        ("duplicate unknown member", r#","userId":"u","x":1,"x":2"#),
        ("duplicate user", r#","userId":"u","userId":"u""#),
    ] {
        let value = format!("{{{base}{extra}}}");
        assert_parity(label, Some(value.as_bytes()), max);
    }
}
