//! Nothing a client sends and no credential of the service reaches the log of the real binary, and
//! the log still names the cause of every failure.
//!
//! Every value that must stay out of the log is a marker that exists nowhere else.

use serde_json::Value;

use crate::support::{Finished, Scratch, Server, serve};

const E_MAIL: &str = "zephyrine.quill+7f3a@marker-mail.example";
const TOKEN: &str = "eyJhbGciOiJub25lIn0.marker7f3a.signature7f3a";
const COOKIE: &str = "s%3A7f3amarkersessionid";
const USER_AGENT: &str = "MarkerBrowser/7f3a (X11; Linux x86_64)";
const QUERY: &str = "7f3a-marker-query-value";
const ADDRESS: &str = "198.51.100.173";
const BROKER_PASSWORD: &str = "broker-7f3a-marker-pass";
const HISTORY_PASSWORD: &str = "history-7f3a-marker-pass";

const MARKERS: [&str; 9] = [
    E_MAIL,
    "zephyrine.quill%2B7f3a",
    TOKEN,
    COOKIE,
    USER_AGENT,
    QUERY,
    ADDRESS,
    BROKER_PASSWORD,
    HISTORY_PASSWORD,
];

/// The fields that every line has.
const ON_EVERY_LINE: [&str; 7] = [
    "timestamp",
    "level",
    "service",
    "release",
    "environment",
    "target",
    "message",
];

/// Sends one request with a marker in every header that names a person or a credential.
fn send(server: &Server, method: &str, path: &str, body: &str) -> u16 {
    let headers = [
        ("content-type", "application/json"),
        ("authorization", &format!("Bearer {TOKEN}")),
        ("cookie", &format!("session={COOKIE}")),
        ("user-agent", USER_AGENT),
        ("x-forwarded-for", ADDRESS),
        ("x-gateway-user-id", QUERY),
        ("last-event-id", QUERY),
        ("referer", &format!("https://marker.example/?q={QUERY}")),
    ];
    server.request(method, path, &headers, body).status
}

/// Requests with a marker in the method, the path, the query and the body, all refused.
fn send_refused(server: &Server) {
    let query = format!("?email={E_MAIL}&q={QUERY}");
    let graphql = format!("{{\"query\": \"{{ {QUERY}(mail: \\\"{E_MAIL}\\\") }}\"}}");
    for (method, path, body) in [
        (QUERY, "/ping".to_owned(), ""),
        ("GET", format!("/{QUERY}/{E_MAIL}{query}"), ""),
        (
            "GET",
            format!("/api/events/stream{query}&types={QUERY}"),
            "",
        ),
        (
            "GET",
            format!("/api/notifications{query}&limit={E_MAIL}"),
            "",
        ),
        ("PUT", format!("/api/notifications/{QUERY}/read{query}"), ""),
        ("POST", "/api/graphql".to_owned(), graphql.as_str()),
        ("POST", "/api/graphql".to_owned(), QUERY),
    ] {
        let status = send(server, method, &path, body);
        // GraphQL reports the error of a readable document in its body.
        let answered = status == 200 && body.starts_with('{') && path.ends_with("graphql");
        let refused = answered || (400..500).contains(&status);
        assert!(refused, "{method} {path}: {status}");
    }
}

/// Fails when a line shows a marker or lacks a common field, or when a process wrote beside its log.
fn assert_safe(finished: &Finished) {
    assert_eq!(finished.stderr, "");
    assert!(!finished.lines.is_empty(), "nothing was logged");
    for line in &finished.lines {
        let text = line.to_string();
        for marker in MARKERS {
            assert!(!text.contains(marker), "{marker} leaks in {text}");
        }
        for field in ON_EVERY_LINE {
            assert!(
                line[field].as_str().is_some_and(|value| !value.is_empty()),
                "{field}: {text}"
            );
        }
    }
}

/// The variables of a service whose dependencies are away and whose credentials are markers.
fn dead_stack(history: &str) -> Vec<(&'static str, &str)> {
    vec![
        ("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1"),
        ("KAFKA_SECURITY_PROTOCOL", "sasl_plaintext"),
        ("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
        ("KAFKA_SASL_USERNAME", "marker"),
        ("KAFKA_SASL_PASSWORD", BROKER_PASSWORD),
        ("VALKEY_URLS", history),
        ("DEPLOYMENT_ENVIRONMENT", "test"),
    ]
}

#[test]
fn a_service_without_its_dependencies_names_the_cause_and_no_secret() {
    let history = format!("redis://app:{HISTORY_PASSWORD}@127.0.0.1:1");
    let mut server = serve(&Scratch::new(), &dead_stack(&history));
    let _start = server.read_until("event topic unreachable");

    send_refused(&server);
    let health = send(&server, "GET", &format!("/api/health?q={QUERY}"), "");

    let finished = server.terminate();
    assert_eq!(health, 500);
    assert_safe(&finished);
    let cause = |message: &str, field: &str| {
        let line = finished
            .lines
            .iter()
            .find(|line| line["message"] == message);
        line.and_then(|line| line[field].as_str())
            .unwrap_or_default()
            .to_owned()
    };
    for (message, field, reason) in [
        ("event topic unreachable", "error", "127.0.0.1:1"),
        ("health probe failed", "cause", "unreachable"),
    ] {
        assert!(
            cause(message, field).contains(reason),
            "{:?}",
            finished.lines
        );
    }
    let named = |name: &str, value: &str| finished.lines.iter().all(|line| line[name] == value);
    assert!(named("service", "notification-service") && named("environment", "test"));
}

#[test]
fn a_refused_configuration_is_never_echoed() {
    let history = format!("mysql://{E_MAIL}:{HISTORY_PASSWORD}@db");
    let mut variables = dead_stack(&history);
    variables.extend([("APP_PORT", QUERY), ("LOG_LEVEL", "debug")]);

    let output = Scratch::new().run(&["serve"], &variables);

    assert_eq!(output.status.code(), Some(2));
    let finished = Finished {
        code: output.status.code(),
        lines: String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect(),
        stderr: String::from_utf8(output.stderr).unwrap(),
    };
    assert_safe(&finished);
    let refused: Vec<&Value> = finished
        .lines
        .iter()
        .map(|line| &line["variable"])
        .collect();
    assert_eq!(refused, ["APP_PORT", "LOG_LEVEL", "VALKEY_URLS"]);
}
