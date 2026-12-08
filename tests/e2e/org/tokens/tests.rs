//! Tests of the tokens (story 3.2a): the claims of the real script, the freshness bound, the forwarding of the
//! standard error of the script and the budget of D8. Only the target `org_harness` includes this file.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde_json::Value;

use crate::clients::{FRAME_DEADLINE, MAX_FRAME_WAITS};
use crate::tokens::{
    Clock, Credentials, LIFETIME, MARGIN, MAX_AGE_AT_START, Principal, StderrSink, Token, Tokens,
    WallClock, base64url_decode, budget_fits,
};

/// A token whose payload is `{"iat":1000}`.
const FIXED: &str = "aGVhZGVy.eyJpYXQiOjEwMDB9.c2ln";
const LIMIT: Duration = Duration::from_secs(60);

async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("the call ends within the time limit")
}

fn directory(name: &str) -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    // The credentials script wants `/target/` in the path of the run directory, whatever the target directory of
    // the build is called.
    let dir = dir.join("target").join("run");
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("a directory");
    dir
}

fn script(dir: &Path, text: &str) -> PathBuf {
    let path = dir.join("credentials.sh");
    fs::write(&path, text).expect("a fake script");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("executable");
    path
}

#[derive(Default)]
struct Sink(Vec<u8>);

impl StderrSink for Sink {
    fn forward(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
}

struct FixedClock(u64);

impl Clock for FixedClock {
    fn unix_seconds(&self) -> u64 {
        self.0
    }
}

fn fixed_credentials(body: &str) -> (Credentials, PathBuf) {
    let dir = directory("tokens-fake");
    let script = script(&dir, &format!("#!/usr/bin/env bash\n{body}\n"));
    (Credentials::new(&script, &dir), dir)
}

#[test]
fn every_principal_has_its_own_name_in_the_order_of_minting() {
    let names: Vec<&str> = Principal::ALL
        .iter()
        .map(|principal| principal.script_name())
        .collect();
    assert_eq!(
        names,
        [
            "user-a",
            "user-b",
            "user-c",
            "org-admin",
            "org-operator",
            "org-nobody"
        ]
    );
}

#[test]
fn base64url_text_is_decoded_with_and_without_a_tail() {
    assert_eq!(base64url_decode("Zm9v").expect("three bytes"), b"foo");
    assert_eq!(base64url_decode("Zm8").expect("two bytes"), [0x66, 0x6f]);
    assert_eq!(base64url_decode("Zg").expect("one byte"), b"f");
    assert_eq!(
        base64url_decode("-_8").expect("the url alphabet"),
        [0xfb, 0xff]
    );
    assert_eq!(base64url_decode("").expect("nothing"), b"");
}

#[test]
fn text_outside_the_base64url_alphabet_is_refused() {
    for text in ["Zm9v=", "Zm 9", "Zm+v", "Zm/v"] {
        assert!(base64url_decode(text).is_err(), "{text}");
    }
}

#[test]
fn a_token_is_read_for_its_issue_time_and_a_bad_one_is_named() {
    assert_eq!(Token::parse(FIXED).expect("a token").issued_at(), 1000);
    assert!(
        Token::parse("only-one-part")
            .expect_err("no payload")
            .contains("payload")
    );
    assert!(
        Token::parse("a.!.c")
            .expect_err("not base64url")
            .contains("base64url")
    );
    assert!(
        Token::parse("a.bm90IGpzb24.c")
            .expect_err("not JSON")
            .contains("JSON")
    );
    assert!(Token::parse("a.e30.c").expect_err("no iat").contains("iat"));
}

#[test]
fn a_token_is_fresh_below_two_minutes_and_not_at_two_minutes_or_from_the_future() {
    let token = Token::parse(FIXED).expect("a token");
    let limit = MAX_AGE_AT_START.as_secs();
    assert!(token.is_fresh(1000));
    assert!(token.is_fresh(1000 + limit - 1));
    assert!(!token.is_fresh(1000 + limit));
    assert!(!token.is_fresh(999));
}

#[test]
fn a_token_does_not_show_itself_in_debug_output() {
    let token = Token::parse(FIXED).expect("a token");
    let shown = format!("{token:?}");
    assert!(
        !shown.contains("c2ln") && !shown.contains("eyJpYXQ"),
        "{shown}"
    );
    assert!(shown.contains("1000"));
}

#[tokio::test]
async fn the_standard_error_of_the_script_is_forwarded_to_the_runner() {
    let (credentials, _dir) =
        fixed_credentials(&format!("echo '::add-mask::{FIXED}' >&2\necho '{FIXED}'"));
    let mut sink = Sink::default();
    let token = within(credentials.mint(Principal::UserA, &mut sink))
        .await
        .expect("a token");
    assert_eq!(token.as_str(), FIXED);
    let forwarded = String::from_utf8(sink.0).expect("text");
    assert_eq!(forwarded, format!("::add-mask::{FIXED}\n"));
}

#[tokio::test]
async fn the_standard_error_is_forwarded_when_the_script_fails_and_the_error_holds_no_token() {
    let (credentials, _dir) = fixed_credentials(&format!("echo 'trouble {FIXED}' >&2\nexit 2"));
    let mut sink = Sink::default();
    let error = within(credentials.mint(Principal::Nobody, &mut sink))
        .await
        .expect_err("a failing script");
    assert!(String::from_utf8(sink.0).expect("text").contains("trouble"));
    assert_eq!(error.principal, "org-nobody");
    let shown = error.to_string();
    assert!(shown.starts_with("harness:"), "{shown}");
    assert!(shown.contains("exit"), "{shown}");
    assert!(
        !shown.contains(FIXED) && !shown.contains("trouble"),
        "{shown}"
    );
}

#[tokio::test]
async fn a_script_that_prints_no_token_or_a_missing_one_is_a_harness_failure() {
    let (credentials, dir) = fixed_credentials("echo 'not a token'");
    let error = within(credentials.mint(Principal::UserA, &mut Sink::default()))
        .await
        .expect_err("text that is no token");
    assert_eq!(error.principal, "user-a");
    assert!(error.reason.contains("payload"), "{}", error.reason);
    let missing = Credentials::new(&dir.join("absent.sh"), &dir);
    let error = within(missing.mint(Principal::UserB, &mut Sink::default()))
        .await
        .expect_err("a missing script");
    assert_eq!(error.principal, "user-b");
    assert!(error.reason.contains("exit"), "{}", error.reason);
}

#[tokio::test(start_paused = true)]
async fn a_script_that_does_not_end_is_stopped_at_its_limit() {
    let (credentials, _dir) = fixed_credentials("exec sleep 3600");
    let error = credentials
        .mint(Principal::UserA, &mut Sink::default())
        .await
        .expect_err("a script that hangs");
    assert!(
        error.reason.contains("no end within 30s"),
        "{}",
        error.reason
    );
}

#[tokio::test]
async fn every_principal_gets_a_token_when_the_tokens_are_fresh() {
    let (credentials, _dir) = fixed_credentials(&format!("echo '{FIXED}'"));
    let tokens = within(Tokens::mint_all(
        &credentials,
        &FixedClock(1000 + 119),
        &mut Sink::default(),
    ))
    .await
    .expect("fresh tokens");
    for principal in Principal::ALL {
        assert_eq!(tokens.get(principal).as_str(), FIXED);
    }
}

#[tokio::test]
async fn a_token_that_is_two_minutes_old_fails_the_start_and_names_the_principal() {
    let (credentials, _dir) = fixed_credentials(&format!("echo '{FIXED}'"));
    let error = within(Tokens::mint_all(
        &credentials,
        &FixedClock(1000 + 120),
        &mut Sink::default(),
    ))
    .await
    .expect_err("a stale token");
    assert_eq!(error.principal, "user-a");
    assert!(
        error.reason.contains("1000") && !error.reason.contains(FIXED),
        "{}",
        error.reason
    );
}

#[tokio::test]
async fn the_first_failing_principal_ends_the_minting() {
    let (credentials, dir) = fixed_credentials(&format!(
        "case \"$2\" in org-admin) exit 3 ;; *) echo '{FIXED}' ;; esac"
    ));
    let error = within(Tokens::mint_all(
        &credentials,
        &FixedClock(1000),
        &mut Sink::default(),
    ))
    .await
    .expect_err("the administrator fails");
    assert_eq!(error.principal, "org-admin");
    drop(dir);
}

fn claims_of(token: &Token) -> Value {
    let payload = token.as_str().split('.').nth(1).expect("a payload");
    serde_json::from_slice(&base64url_decode(payload).expect("base64url")).expect("JSON claims")
}

fn real_run_directory() -> PathBuf {
    let dir = directory("tokens-real");
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/e2e-org-credentials.sh");
    let status = Command::new("bash")
        .arg(script)
        .arg("init")
        .env("ORG_E2E_RUN_DIR", &dir)
        .env_remove("CI")
        .status()
        .expect("bash runs");
    assert!(status.success(), "init of the real script");
    dir
}

#[tokio::test]
async fn the_real_script_signs_tokens_with_the_claims_of_d8() {
    let dir = real_run_directory();
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/e2e-org-credentials.sh");
    let credentials = Credentials::new(&script, &dir);
    let ids = fs::read_to_string(dir.join("principals.env")).expect("principals.env");
    let user_a = crate::world::Principals::parse(&ids)
        .expect("two ids")
        .user_a;
    let tokens = within(Tokens::mint_all(
        &credentials,
        &WallClock,
        &mut Sink::default(),
    ))
    .await
    .expect("tokens of the real script");
    let claims = claims_of(tokens.get(Principal::UserA));
    assert_eq!(claims["iss"], "vilnacrm-user-service");
    assert_eq!(
        claims["aud"],
        serde_json::json!(["vilnacrm-api", "vilnacrm-iam"])
    );
    assert_eq!(claims["sub"], user_a.as_str());
    assert_eq!(claims["sid"], format!("{user_a}-session").as_str());
    assert!(claims["jti"].as_str().expect("jti").starts_with(&user_a));
    assert_eq!(claims["roles"], serde_json::json!(["ROLE_USER"]));
    let iat = claims["iat"].as_u64().expect("iat");
    assert_eq!(claims["nbf"].as_u64(), Some(iat));
    assert_eq!(claims["exp"].as_u64(), Some(iat + LIFETIME.as_secs()));
    assert!(LIFETIME.as_secs() < 900, "below the limit of the gateway");
    for (principal, subject, role) in [
        (Principal::Administrator, "org-admin", "ROLE_SERVICE"),
        (Principal::Operator, "org-operator", "ROLE_SERVICE"),
        (Principal::Nobody, "org-nobody", "ROLE_SERVICE"),
    ] {
        let claims = claims_of(tokens.get(principal));
        assert_eq!(claims["sub"], subject);
        assert_eq!(claims["roles"], serde_json::json!([role]));
    }
    assert_ne!(
        tokens.get(Principal::UserA).as_str(),
        tokens.get(Principal::UserB).as_str()
    );
}

#[test]
fn the_budget_of_a_scenario_leaves_two_minutes_of_the_lifetime() {
    let waits = FRAME_DEADLINE.saturating_mul(MAX_FRAME_WAITS);
    let stack_wait = Duration::from_secs(240);
    assert!(
        budget_fits(waits, stack_wait),
        "{waits:?} and {stack_wait:?}"
    );
}

#[test]
fn the_budget_bound_is_strict_on_both_sides() {
    let allowed = LIFETIME.saturating_sub(MARGIN);
    assert_eq!(allowed, Duration::from_secs(480));
    let one = Duration::from_secs(1);
    assert!(budget_fits(
        allowed.saturating_sub(one).saturating_sub(one),
        one
    ));
    assert!(!budget_fits(allowed.saturating_sub(one), one));
    assert!(!budget_fits(allowed, one));
    assert!(budget_fits(Duration::ZERO, Duration::ZERO));
}

#[test]
fn the_standard_error_of_the_runner_takes_bytes_without_failing() {
    let mut stderr = crate::tokens::RunnerStderr;
    stderr.forward(b"");
}
