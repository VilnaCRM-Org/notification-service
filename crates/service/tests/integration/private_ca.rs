//! `service serve` against the TLS test broker: a `SASL_SSL` listener whose certificate a private,
//! self-signed authority signed, and the SCRAM-SHA-512 user `notification-service`. `ca.pem` is
//! that authority; `other-ca.pem` belongs to an unrelated one.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

use crate::support::{Scratch, Server, serve, stack_variable};

/// How long a test waits for the node to read the topic after its CA file was replaced.
const RECOVERY_LIMIT: Duration = Duration::from_secs(30);

/// The content of a certificate file of the TLS test broker.
fn certificate(name: &str) -> Vec<u8> {
    // The directory the TLS test broker writes its certificates to (`make ensure-kafka`).
    let path = Path::new(&stack_variable("KAFKA_TLS_TEST_DIR")).join(name);
    fs::read(&path).unwrap_or_else(|error| {
        panic!(
            "{} cannot be read ({error}); run `make ensure-kafka`",
            path.display()
        )
    })
}

/// A CA file in the scratch directory that holds the authority `name`.
fn ca_file(scratch: &Scratch, name: &str) -> PathBuf {
    let path = scratch.path().join("ca.pem");
    fs::write(&path, certificate(name)).unwrap();
    path
}

/// A service that reads the topic `notifications` of the TLS test broker, trusting `ca_file` and
/// logging in with `password`.
fn secure_server(scratch: &Scratch, ca_file: &Path, password: &str) -> Server {
    let servers = stack_variable("KAFKA_TLS_TEST_BOOTSTRAP_SERVERS");
    let variables = [
        ("KAFKA_BOOTSTRAP_SERVERS", servers.as_str()),
        ("KAFKA_SECURITY_PROTOCOL", "sasl_ssl"),
        ("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
        ("KAFKA_SASL_USERNAME", "notification-service"),
        ("KAFKA_SASL_PASSWORD", password),
        ("KAFKA_TLS_CA_FILE", ca_file.to_str().unwrap()),
        ("KAFKA_RETRY_DELAY", "100ms"),
        ("KAFKA_CONNECT_TIMEOUT", "2s"),
    ];
    serve(scratch, &variables)
}

/// The text of `field` in the entry `message` among `lines`.
fn field_of(lines: &[Value], message: &str, field: &str) -> String {
    lines
        .iter()
        .find(|line| line["message"] == message)
        .and_then(|line| line[field].as_str())
        .unwrap_or_else(|| panic!("no {field} in {message}: {lines:?}"))
        .to_owned()
}

/// Polls `GET /api/health` until it answers 204, for at most [`RECOVERY_LIMIT`].
fn wait_for_health(server: &Server) {
    let started = Instant::now();
    loop {
        let answer = server.get("/api/health");
        if answer.status == 204 {
            return;
        }
        assert!(
            started.elapsed() < RECOVERY_LIMIT,
            "the health check still fails: {}",
            answer.body
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[tokio::test]
async fn the_node_reads_the_topic_over_sasl_ssl_with_scram_and_a_private_ca() {
    let scratch = Scratch::new();
    let ca = ca_file(&scratch, "ca.pem");
    let server = secure_server(&scratch, &ca, &stack_variable("KAFKA_TLS_TEST_PASSWORD"));

    server.wait_until_ready().await;
    let health = server.get("/api/health");
    let ping = server.get("/ping");
    let finished = server.terminate();

    assert_eq!(health.status, 204, "{}", health.body);
    assert_eq!(ping.status, 200);
    assert_eq!(finished.code, Some(0));
}

#[tokio::test]
async fn a_wrong_ca_fails_the_health_check_with_the_tls_reason_and_a_replaced_file_recovers() {
    let scratch = Scratch::new();
    let ca = ca_file(&scratch, "other-ca.pem");
    let mut server = secure_server(&scratch, &ca, &stack_variable("KAFKA_TLS_TEST_PASSWORD"));

    let unreachable = server.read_until("event topic unreachable");
    let failing = server.get("/api/health");
    let ping = server.get("/ping");
    let probe = server.read_until("health probe failed");
    fs::write(&ca, certificate("ca.pem")).unwrap();
    wait_for_health(&server);
    server.wait_until_ready().await;
    let recovered = server.get("/api/health");
    let ping_after = server.get("/ping");
    let finished = server.terminate();

    let chain = field_of(&unreachable, "event topic unreachable", "error");
    assert!(
        chain.starts_with("the topic is unavailable: the TLS handshake failed: "),
        "{chain}"
    );
    assert_eq!(failing.status, 500);
    assert!(
        failing
            .body
            .contains(r#""message":"Event stream is not ready: the TLS handshake failed""#),
        "{}",
        failing.body
    );
    assert_eq!(ping.status, 200);
    assert!(
        field_of(&probe, "health probe failed", "cause")
            .contains("the TLS handshake with the broker failed"),
        "{probe:?}"
    );
    assert_eq!(recovered.status, 204, "{}", recovered.body);
    assert_eq!(ping_after.status, 200);
    assert_eq!(finished.code, Some(0));
}

#[tokio::test]
async fn wrong_credentials_fail_the_health_check_with_the_credentials_reason_and_ping_stays_up() {
    let scratch = Scratch::new();
    let ca = ca_file(&scratch, "ca.pem");
    // A password the broker does not know: the real one, reversed (it is not a palindrome).
    let password = stack_variable("KAFKA_TLS_TEST_PASSWORD");
    let wrong: String = password.chars().rev().collect();
    assert_ne!(wrong, password);
    let mut server = secure_server(&scratch, &ca, &wrong);

    let unreachable = server.read_until("event topic unreachable");
    let failing = server.get("/api/health");
    let ping = server.get("/ping");
    let probe = server.read_until("health probe failed");
    let finished = server.terminate();

    let chain = field_of(&unreachable, "event topic unreachable", "error");
    assert!(
        chain.starts_with("the topic is unavailable: the SASL credentials were rejected: "),
        "{chain}"
    );
    assert!(!chain.contains("not-the-password"), "{chain}");
    assert_eq!(failing.status, 500);
    assert!(
        failing
            .body
            .contains(r#""message":"Event stream is not ready: authentication failed""#),
        "{}",
        failing.body
    );
    assert!(
        !failing.body.contains("not-the-password"),
        "{}",
        failing.body
    );
    assert_eq!(ping.status, 200);
    assert!(
        field_of(&probe, "health probe failed", "cause")
            .contains("the broker rejected the SASL credentials"),
        "{probe:?}"
    );
    assert_eq!(finished.code, Some(0));
}
