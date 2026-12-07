//! Tests of the contract preflight (story 3.2b): the schema subset, the envelope rules against every sample of the
//! kit, the suite's types against the real registry and the compose values. Only the target `org_harness` includes
//! this file.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use serde_json::{Value, json};

use crate::contract::{
    COMPONENT, ContractError, Kit, Refusal, Registry, SUITE_TYPES, Scope, check_compose,
    check_envelope, compose_value, preflight, tool_output, tool_output_within, validate,
};

/// Awaits `future` within a limit, so that a test that waits for ever fails (the time rule of the repository).
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(std::time::Duration::from_secs(60), future)
        .await
        .expect("the call ends within the time limit")
}

fn checkout() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn directory(name: &str) -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("a directory");
    dir
}

fn accepts(schema: &Value, value: &Value) {
    assert_eq!(validate(schema, value), Ok(()), "{value}");
}

fn refuses(schema: &Value, value: &Value, fragment: &str) {
    let error = validate(schema, value).expect_err(&format!("{value} is refused"));
    assert!(error.contains(fragment), "{error} lacks {fragment}");
}

#[test]
fn the_type_object_accepts_an_object_and_refuses_anything_else() {
    let schema = json!({"type": "object"});
    accepts(&schema, &json!({}));
    refuses(&schema, &json!([]), "is not an object");
    refuses(&schema, &json!("text"), "is not an object");
}

#[test]
fn the_type_string_accepts_a_string_and_refuses_anything_else() {
    let schema = json!({"type": "string"});
    accepts(&schema, &json!(""));
    refuses(&schema, &json!(1), "is not a string");
}

#[test]
fn the_type_integer_accepts_an_integer_and_refuses_anything_else() {
    let schema = json!({"type": "integer"});
    accepts(&schema, &json!(-3));
    accepts(&schema, &json!(i64::MAX));
    refuses(&schema, &json!(u64::MAX), "is not an integer");
    refuses(&schema, &json!(1.5), "is not an integer");
    refuses(&schema, &json!("1"), "is not an integer");
}

#[test]
fn required_names_members_that_must_be_present() {
    let schema = json!({"type": "object", "required": ["a"]});
    accepts(&schema, &json!({"a": 1}));
    refuses(&schema, &json!({}), "lacks the member `a`");
}

#[test]
fn properties_check_the_members_they_list_and_nest() {
    let schema = json!({"type": "object", "properties": {"a": {"type": "string"}, "b": {"type": "object", "properties": {"c": {"type": "integer"}}}}});
    accepts(&schema, &json!({"a": "x", "b": {"c": 1}, "other": true}));
    refuses(&schema, &json!({"a": 1}), "data.a");
    refuses(&schema, &json!({"b": {"c": "x"}}), "data.b.c");
}

#[test]
fn additional_properties_false_refuses_a_member_the_schema_does_not_list() {
    let closed = json!({"type": "object", "additionalProperties": false, "properties": {"a": {"type": "string"}}});
    accepts(&closed, &json!({"a": "x"}));
    refuses(&closed, &json!({"a": "x", "b": 1}), "the member `b`");
    let open = json!({"type": "object", "additionalProperties": true});
    accepts(&open, &json!({"b": 1}));
}

#[test]
fn additional_properties_must_be_a_boolean() {
    let schema = json!({"type": "object", "additionalProperties": {"type": "string"}});
    refuses(&schema, &json!({}), "must be a boolean");
}

#[test]
fn min_length_counts_characters_and_holds_on_its_bound() {
    let schema = json!({"type": "string", "minLength": 2});
    accepts(&schema, &json!("ab"));
    accepts(&schema, &json!("яя"));
    refuses(&schema, &json!("a"), "shorter than `minLength` 2");
}

#[test]
fn max_length_counts_characters_and_holds_on_its_bound() {
    let schema = json!({"type": "string", "maxLength": 2});
    accepts(&schema, &json!("яя"));
    refuses(&schema, &json!("abc"), "longer than `maxLength` 2");
}

#[test]
fn enum_accepts_a_listed_value_and_refuses_another() {
    let schema = json!({"type": "string", "enum": ["info", "warning"]});
    accepts(&schema, &json!("info"));
    refuses(&schema, &json!("critical"), "`enum`");
}

#[test]
fn minimum_holds_on_its_bound() {
    let schema = json!({"type": "integer", "minimum": 0});
    accepts(&schema, &json!(0));
    accepts(&schema, &json!(7));
    refuses(&schema, &json!(-1), "below `minimum` 0");
}

#[test]
fn a_malformed_bound_is_a_failure_and_not_a_pass() {
    refuses(
        &json!({"type": "string", "minLength": "2"}),
        &json!("ab"),
        "non-negative integer",
    );
    refuses(
        &json!({"type": "integer", "minimum": 0.5}),
        &json!(1),
        "`minimum` is not an integer",
    );
    refuses(
        &json!({"type": "string", "enum": "a"}),
        &json!("a"),
        "not a list",
    );
    refuses(
        &json!({"type": "object", "required": "a"}),
        &json!({}),
        "not a list",
    );
    refuses(
        &json!({"type": "object", "required": [1]}),
        &json!({}),
        "non-string",
    );
    refuses(
        &json!({"type": "object", "properties": []}),
        &json!({}),
        "not an object",
    );
}

#[test]
fn an_unknown_keyword_fails_the_check_instead_of_passing() {
    refuses(
        &json!({"type": "string", "pattern": "^a"}),
        &json!("a"),
        "`pattern`",
    );
    refuses(
        &json!({"type": "object", "oneOf": []}),
        &json!({}),
        "`oneOf`",
    );
    refuses(
        &json!({"type": "integer", "maximum": 3}),
        &json!(1),
        "`maximum`",
    );
}

#[test]
fn a_keyword_of_another_type_and_an_unsupported_type_fail() {
    refuses(
        &json!({"type": "string", "minimum": 1}),
        &json!("a"),
        "`minimum`",
    );
    refuses(&json!({"type": "array"}), &json!([]), "not supported");
    refuses(&json!({"minLength": 1}), &json!("a"), "no `type`");
    refuses(&json!("string"), &json!("a"), "not an object");
}

#[test]
fn a_schema_nested_below_properties_is_checked_for_keywords_too() {
    let schema =
        json!({"type": "object", "properties": {"a": {"type": "string", "format": "uuid"}}});
    refuses(&schema, &json!({"a": "x"}), "`format`");
}

fn registry(entry_data: &str) -> String {
    format!(
        "version: 1\ntypes:\n  - name: a.b\n    owner: x\n    scope: user\n    data:\n{entry_data}"
    )
}

#[test]
fn the_registry_parser_reads_scope_and_schema_and_checks_the_vocabulary() {
    let parsed = Registry::parse(&registry("      type: object\n")).expect("a registry");
    let found = parsed.get("a.b").expect("a.b");
    assert_eq!(found.scope, Scope::User);
    assert_eq!(found.schema, json!({"type": "object"}));
    assert!(parsed.get("a.b").is_some());
    let error =
        Registry::parse(&registry("      type: object\n      title: x\n")).expect_err("a keyword");
    assert!(error.what.contains("`title`"), "{error}");
    assert_eq!(error.component, COMPONENT);
}

#[test]
fn the_registry_parser_names_each_structural_fault() {
    let cases = [
        ("not: [yaml", "not YAML"),
        ("version: 1\n", "no list `types`"),
        ("types:\n  - owner: x\n", "no `name`"),
        ("types:\n  - name: a\n    scope: bad\n", "no valid `scope`"),
        ("types:\n  - name: a\n    scope: none\n", "no `data`"),
    ];
    for (text, fragment) in cases {
        let error = Registry::parse(text).expect_err(text);
        assert!(error.what.contains(fragment), "{error} lacks {fragment}");
    }
    let twice = format!(
        "{}  - name: a.b\n    scope: none\n    data:\n      type: object\n",
        registry("      type: object\n")
    );
    let error = Registry::parse(&twice).expect_err("twice");
    assert!(error.what.contains("listed twice"), "{error}");
}

#[test]
fn every_scope_word_is_read_and_says_which_members_it_carries() {
    for (word, user, project) in [
        ("none", false, false),
        ("user", true, false),
        ("project", false, true),
        ("both", true, true),
    ] {
        let text =
            format!("types:\n  - name: a\n    scope: {word}\n    data:\n      type: object\n");
        let scope = Registry::parse(&text)
            .expect("registry")
            .get("a")
            .expect("a")
            .scope;
        assert_eq!(
            (scope.has_user(), scope.has_project()),
            (user, project),
            "{word}"
        );
    }
}

#[test]
fn the_real_registry_passes_the_preflight_for_every_type_the_suite_writes() {
    let registry = Registry::read(&checkout()).expect("the registry");
    registry.check_suite_types().expect("the suite's types");
    assert_eq!(SUITE_TYPES.len(), 8);
    assert_eq!(SUITE_TYPES.first(), Some(&("crm.broadcast", Scope::None)));
    let users = SUITE_TYPES
        .iter()
        .filter(|(name, _)| name.starts_with("user.account."))
        .count();
    assert_eq!(users, 7);
}

fn schema_of(registry: &Registry, name: &str) -> Value {
    registry.get(name).expect(name).schema.clone()
}

#[test]
fn a_real_schema_accepts_its_events_and_refuses_a_wrong_one() {
    let registry = Registry::read(&checkout()).expect("the registry");
    let broadcast = schema_of(&registry, "crm.broadcast");
    accepts(
        &broadcast,
        &json!({"message": "m", "title": "t", "level": "info"}),
    );
    refuses(&broadcast, &json!({"message": ""}), "minLength");
    refuses(
        &broadcast,
        &json!({"message": "m", "level": "loud"}),
        "`enum`",
    );
    refuses(&broadcast, &json!({"message": "m", "extra": 1}), "extra");
    let revoked = schema_of(&registry, "user.account.all_sessions_revoked");
    accepts(
        &revoked,
        &json!({"code": "c", "params": {"reason": "r", "revokedCount": 1}}),
    );
    refuses(
        &revoked,
        &json!({"code": "c", "params": {"reason": "r", "revokedCount": 0}}),
        "minimum",
    );
}

#[test]
fn a_missing_type_and_a_changed_scope_fail_the_preflight_with_the_component_contract() {
    let full = fs::read_to_string(checkout().join("event-types.yaml")).expect("registry text");
    let renamed = full.replace("user.account.email_changed", "user.account.email_updated");
    let error = Registry::parse(&renamed)
        .expect("parses")
        .check_suite_types()
        .expect_err("renamed");
    assert!(error.what.contains("user.account.email_changed"), "{error}");
    assert!(error.what.contains("not registered"), "{error}");
    assert_eq!(error.component, "contract");
    let rescoped = full.replace(
        "name: crm.broadcast\n    owner: core-service\n    scope: none",
        "name: crm.broadcast\n    owner: core-service\n    scope: user",
    );
    assert_ne!(rescoped, full);
    let error = Registry::parse(&rescoped)
        .expect("parses")
        .check_suite_types()
        .expect_err("rescoped");
    assert!(error.what.contains("crm.broadcast"), "{error}");
    assert!(error.what.contains("scope"), "{error}");
}

const ID: &str = "0194f3c2-7b1e-7c3a-9d52-4a1f6e8b2c10";

fn envelope(id: &str, event_type: &str, occurred_at: &str, extra: &str) -> String {
    format!(
        r#"{{"id":"{id}","type":"{event_type}","occurredAt":"{occurred_at}"{extra},"data":{{}}}}"#
    )
}

#[test]
fn the_envelope_rules_accept_a_well_formed_envelope_and_name_each_refusal() {
    let ok = envelope(ID, "crm.broadcast", "2026-11-14T10:00:00Z", "");
    assert_eq!(check_envelope(ok.as_bytes(), 65_536), Ok(()));
    let cases = [
        (
            envelope("x", "crm.broadcast", "2026-11-14T10:00:00Z", ""),
            Refusal::Id,
        ),
        (
            envelope(
                &ID.replace('-', ""),
                "crm.broadcast",
                "2026-11-14T10:00:00Z",
                "",
            ),
            Refusal::Id,
        ),
        (
            envelope(ID, "Crm", "2026-11-14T10:00:00Z", ""),
            Refusal::Type,
        ),
        (
            envelope(ID, "a..b", "2026-11-14T10:00:00Z", ""),
            Refusal::Type,
        ),
        (envelope(ID, "", "2026-11-14T10:00:00Z", ""), Refusal::Type),
        (
            envelope(ID, "a", "2026-11-14T10:00:00+02:00", ""),
            Refusal::OccurredAt,
        ),
        (
            envelope(ID, "a", "2026-02-30T10:00:00Z", ""),
            Refusal::OccurredAt,
        ),
        (
            envelope(ID, "a", "1969-12-31T23:59:59Z", ""),
            Refusal::OccurredAt,
        ),
        (
            envelope(ID, "a", "2026-11-14T24:00:00Z", ""),
            Refusal::OccurredAt,
        ),
        (
            envelope(ID, "a", "2026-11-14T10:00:00.Z", ""),
            Refusal::OccurredAt,
        ),
        (
            envelope(ID, "a", "2026-11-14T10:00:00", ""),
            Refusal::OccurredAt,
        ),
        (
            envelope(ID, "a", "2026-11-14T10:00:00Z", r#","userId":"bad id""#),
            Refusal::Scope,
        ),
        (
            envelope(ID, "a", "2026-11-14T10:00:00Z", r#","projectId":1"#),
            Refusal::Scope,
        ),
        ("[]".to_owned(), Refusal::Shape),
        (r#"{"id":"x"}"#.to_owned(), Refusal::Shape),
        (r#"{"id":"a","id":"b"}"#.to_owned(), Refusal::Shape),
    ];
    for (text, refusal) in cases {
        assert_eq!(
            check_envelope(text.as_bytes(), 65_536),
            Err(refusal),
            "{text}"
        );
    }
    assert_eq!(check_envelope(&[0xff, 0xfe], 65_536), Err(Refusal::Shape));
    assert_eq!(
        check_envelope(ok.as_bytes(), ok.len() - 1),
        Err(Refusal::TooLarge)
    );
    assert_eq!(check_envelope(ok.as_bytes(), ok.len()), Ok(()));
}

#[test]
fn a_scope_id_and_a_fraction_of_seconds_are_accepted() {
    let text = envelope(
        ID,
        "a",
        "2026-11-14T10:00:00.123456+00:00",
        r#","userId":"u_1:x.y-z","projectId":"p""#,
    );
    assert_eq!(check_envelope(text.as_bytes(), 65_536), Ok(()));
}

#[test]
fn the_refusals_have_the_words_of_the_service() {
    let words = [
        (Refusal::TooLarge, "value too large"),
        (
            Refusal::Shape,
            "not a JSON object with the envelope members",
        ),
        (Refusal::Id, "invalid id"),
        (Refusal::Type, "invalid type"),
        (Refusal::OccurredAt, "invalid occurredAt"),
        (Refusal::Scope, "invalid scope"),
    ];
    for (refusal, text) in words {
        assert_eq!(refusal.to_string(), text);
    }
}

#[test]
fn every_sample_of_the_real_kit_gets_the_verdict_the_manifest_states() {
    let kit = Kit::read(&checkout().join("producer-kit")).expect("the kit");
    assert_eq!(kit.max_bytes, 65_536);
    assert_eq!(kit.samples.len(), 14);
    kit.verify().expect("the rules agree with the manifest");
}

#[test]
fn a_sample_that_the_rules_judge_otherwise_fails_the_verification() {
    let mut kit = Kit::read(&checkout().join("producer-kit")).expect("the kit");
    let first = kit.samples.first_mut().expect("a sample");
    first.accepted = false;
    let error = kit.verify().expect_err("a wrong verdict");
    assert!(error.what.contains(&first_file(&kit)), "{error}");
    let mut kit = Kit::read(&checkout().join("producer-kit")).expect("the kit");
    let refused = kit
        .samples
        .iter_mut()
        .find(|sample| !sample.accepted)
        .expect("a refused sample");
    refused.reason = Some("another reason".to_owned());
    assert!(kit.verify().is_err());
    let empty = Kit {
        max_bytes: 1,
        samples: Vec::new(),
    };
    assert!(
        empty
            .verify()
            .expect_err("empty")
            .what
            .contains("no sample")
    );
}

fn first_file(kit: &Kit) -> String {
    kit.samples
        .first()
        .map(|sample| sample.file.clone())
        .expect("a sample")
}

#[test]
fn a_kit_that_cannot_be_read_names_the_file() {
    let dir = directory("kit");
    assert!(
        Kit::read(&dir)
            .expect_err("no manifest")
            .what
            .contains("manifest.json")
    );
    fs::write(dir.join("manifest.json"), "{").expect("write");
    assert!(
        Kit::read(&dir)
            .expect_err("bad manifest")
            .what
            .contains("not a manifest")
    );
    fs::write(
        dir.join("manifest.json"),
        r#"{"maxDataBytes":1,"samples":[{"file":"gone.json","accepted":true}]}"#,
    )
    .expect("write");
    assert!(
        Kit::read(&dir)
            .expect_err("no sample")
            .what
            .contains("gone.json")
    );
}

#[test]
fn the_compose_value_is_read_by_its_key_without_quotes() {
    let text = "    environment:\n      EVENT_TYPES: a,b\n      HISTORY_EVENT_TYPES: \"a:x\"\n";
    assert_eq!(compose_value(text, "EVENT_TYPES").as_deref(), Some("a,b"));
    assert_eq!(
        compose_value(text, "HISTORY_EVENT_TYPES").as_deref(),
        Some("a:x")
    );
    assert_eq!(compose_value(text, "OTHER"), None);
}

#[test]
fn the_compose_values_must_equal_the_output_of_the_registry_tool() {
    let compose = "EVENT_TYPES: a,b\nHISTORY_EVENT_TYPES: a:x\n";
    assert_eq!(check_compose(compose, "a,b\n", "a:x\n"), Ok(()));
    let error = check_compose(compose, "a,c\n", "a:x\n").expect_err("drift");
    assert!(
        error.what.contains("EVENT_TYPES") && error.what.contains("a,c"),
        "{error}"
    );
    let error = check_compose(compose, "a,b", "a:y").expect_err("history drift");
    assert!(error.what.contains("HISTORY_EVENT_TYPES"), "{error}");
    let error = check_compose("EVENT_TYPES: a\n", "a", "b").expect_err("missing");
    assert!(
        error.what.contains("sets no HISTORY_EVENT_TYPES"),
        "{error}"
    );
}

fn fake_cargo(dir: &Path, body: &str) -> PathBuf {
    let path = dir.join("cargo");
    fs::write(&path, format!("#!/usr/bin/env bash\n{body}\n")).expect("a fake cargo");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("executable");
    path
}

#[tokio::test]
async fn the_tool_output_is_standard_output_and_a_failure_names_the_command() {
    let dir = directory("tool");
    let cargo = fake_cargo(&dir, r#"echo "ran $*""#);
    let output = within(tool_output(&cargo, &dir, "value"))
        .await
        .expect("output");
    assert!(
        output.starts_with("ran run --locked --quiet -p xtask --bin event-types -- value"),
        "{output}"
    );
    let failing = fake_cargo(&dir, "echo broken >&2; exit 3");
    let error = tool_output(&failing, &dir, "history-value")
        .await
        .expect_err("failure");
    assert!(
        error.what.contains("history-value") && error.what.contains("broken"),
        "{error}"
    );
    let missing = tool_output(&dir.join("absent"), &dir, "value")
        .await
        .expect_err("no program");
    assert!(missing.what.contains("did not start"), "{missing}");
}

#[tokio::test]
async fn a_tool_that_does_not_finish_is_killed_and_named_after_the_limit() {
    let dir = directory("tool-slow");
    let cargo = fake_cargo(&dir, "sleep 30");
    let started = tokio::time::Instant::now();
    let error = tool_output_within(&cargo, &dir, "value", std::time::Duration::from_millis(300))
        .await
        .expect_err("a wedged tool");
    assert!(error.what.contains("did not finish within"), "{error}");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("directory");
    for entry in fs::read_dir(from).expect("read") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).expect("copy");
        }
    }
}

/// A checkout with only what the preflight reads, and a fake cargo that prints the values of its compose file.
fn fake_root(name: &str) -> (PathBuf, PathBuf) {
    let root = directory(name);
    fs::copy(
        checkout().join("event-types.yaml"),
        root.join("event-types.yaml"),
    )
    .expect("registry");
    copy_tree(&checkout().join("producer-kit"), &root.join("producer-kit"));
    let compose = root.join("tests/e2e/org/compose");
    fs::create_dir_all(&compose).expect("compose dir");
    let source = checkout().join("tests/e2e/org/compose/compose.service.yml");
    fs::copy(&source, compose.join("compose.service.yml")).expect("compose");
    let text = fs::read_to_string(&source).expect("text");
    let values = compose_value(&text, "EVENT_TYPES").expect("EVENT_TYPES");
    let history = compose_value(&text, "HISTORY_EVENT_TYPES").expect("HISTORY_EVENT_TYPES");
    let cargo = fake_cargo(
        &root,
        &format!("case \"$*\" in *history-value) echo '{history}';; *) echo '{values}';; esac"),
    );
    (root, cargo)
}

#[tokio::test]
async fn the_preflight_passes_on_the_checkout_and_returns_what_it_read() {
    let (root, cargo) = fake_root("preflight-ok");
    let contract = within(preflight(&root, &cargo)).await.expect("passes");
    assert!(contract.registry.get("crm.broadcast").is_some());
    assert_eq!(contract.kit.samples.len(), 14);
}

#[tokio::test]
async fn the_preflight_reports_every_failure_with_the_component_contract() {
    let (root, cargo) = fake_root("preflight-bad");
    let registry = root.join("event-types.yaml");
    let text = fs::read_to_string(&registry).expect("text");
    fs::write(
        &registry,
        text.replace("user.account.name_changed", "user.account.name_set"),
    )
    .expect("write");
    fs::remove_file(root.join("producer-kit/manifest.json")).expect("remove");
    let errors = within(preflight(&root, &cargo)).await.expect_err("fails");
    assert!(errors.len() >= 2, "{errors:?}");
    assert!(
        errors
            .iter()
            .all(|error: &ContractError| error.component == "contract")
    );
    let all = errors.iter().map(ToString::to_string).collect::<String>();
    assert!(
        all.contains("user.account.name_changed") && all.contains("manifest.json"),
        "{all}"
    );
    let (root, _) = fake_root("preflight-drift");
    let drifting = fake_cargo(&root, "echo drifted");
    let errors = within(preflight(&root, &drifting))
        .await
        .expect_err("drift");
    assert!(
        errors
            .iter()
            .any(|error| error.what.contains("differs from the registry")),
        "{errors:?}"
    );
}

#[tokio::test]
async fn the_compose_values_of_the_checkout_equal_the_output_of_the_real_registry_tool() {
    let cargo = PathBuf::from(env!("CARGO"));
    let contract = within(preflight(&checkout(), &cargo)).await;
    assert!(contract.is_ok(), "{:?}", contract.err());
}
