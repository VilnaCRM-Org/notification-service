//! The compose-text tests of the service file (story 2.2): every setting that ADR 0033 D3, D5 and D12 fix for
//! notification-service and its Valkey Cluster is read back from the text. Only the target `org_harness` includes
//! this file, so that the runner `e2e_org` has no code that only tests use.

use std::path::Path;

use yaml_serde::Value;

use crate::compose_pin::agreed;

const SERVICE: &str = include_str!("../compose/compose.service.yml");
const REGISTRY: &str = include_str!("../../../../event-types.yaml");
const NODES: [&str; 3] = ["valkey-1", "valkey-2", "valkey-3"];

fn document() -> Value {
    let mut value: Value = yaml_serde::from_str(SERVICE).expect("compose.service.yml is YAML");
    // The node anchor merges the hardening anchor, so the keys resolve in two passes.
    for _ in 0..2 {
        value.apply_merge().expect("the merge keys resolve");
    }
    value
}

fn service(name: &str) -> Value {
    let value = document()["services"][name].clone();
    assert!(value.is_mapping(), "no service {name}");
    value
}

fn env(name: &str, key: &str) -> String {
    service(name)["environment"][key]
        .as_str()
        .unwrap_or_else(|| panic!("{name} has no environment value {key}"))
        .to_owned()
}

fn app(key: &str) -> String {
    env("notification-service", key)
}

#[test]
fn the_file_has_the_service_and_three_valkey_nodes() {
    let document = document();
    let mut names: Vec<&str> = document["services"]
        .as_mapping()
        .expect("services")
        .keys()
        .filter_map(Value::as_str)
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        ["notification-service", "valkey-1", "valkey-2", "valkey-3"]
    );
}

#[test]
fn the_service_runs_the_image_of_the_lock_variable() {
    assert_eq!(
        service("notification-service")["image"].as_str(),
        Some("${ORG_E2E_SERVICE_IMAGE}")
    );
    assert!(service("notification-service")["build"].is_null());
}

#[test]
fn compose_waits_for_the_drain_of_the_service_before_it_kills_it() {
    // SHUTDOWN_GRACE_PERIOD of the service defaults to 30 s (crates/service/src/config.rs).
    let grace = service("notification-service")["stop_grace_period"]
        .as_str()
        .expect("a stop grace period")
        .trim_end_matches('s')
        .parse::<u64>()
        .expect("seconds");
    assert!(grace > 30, "{grace}");
}

#[test]
fn the_nodes_run_the_setup_script_of_the_compose_stack_with_the_pinned_image() {
    for (index, name) in NODES.iter().enumerate() {
        let node = service(name);
        assert_eq!(
            node["image"].as_str(),
            Some(agreed("valkey/valkey").as_str()),
            "{name}"
        );
        assert_eq!(
            node["entrypoint"][1].as_str(),
            Some("/setup/valkey-cluster-node.sh")
        );
        assert_eq!(
            env(name, "VALKEY_NODE_INDEX"),
            (index + 1).to_string(),
            "{name}"
        );
        assert_eq!(env(name, "VALKEY_ANNOUNCE_HOSTNAME"), *name);
        let peers = env(name, "VALKEY_PEERS");
        assert_eq!(peers.split(' ').count(), 2, "{name}");
        assert!(!peers.contains(name), "{name}");
        let script = node["volumes"][0]["source"].as_str().expect("the script");
        let compose_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("org/compose");
        assert!(compose_dir.join(script).is_file(), "{script}");
        assert!(script.ends_with("scripts/valkey-cluster-node.sh"));
        assert!(node["ports"].is_null(), "{name} publishes no port");
        let health = node["healthcheck"]["test"][1].as_str().expect("a check");
        assert!(health.contains("cluster_known_nodes:3") && health.contains("cluster_size:3"));
    }
}

#[test]
fn the_service_reaches_the_broker_over_tls_with_scram() {
    assert_eq!(app("KAFKA_BOOTSTRAP_SERVERS"), "kafka-tls:9096");
    assert_eq!(app("KAFKA_SECURITY_PROTOCOL"), "sasl_ssl");
    assert_eq!(app("KAFKA_SASL_MECHANISM"), "SCRAM-SHA-512");
    assert_eq!(app("KAFKA_SASL_USERNAME"), "notification-service");
    assert!(app("KAFKA_SASL_PASSWORD").starts_with("${ORG_E2E_KAFKA_PASSWORD:?"));
    assert_eq!(app("KAFKA_TLS_CA_FILE"), "/etc/kafka-ca/ca.pem");
    assert_eq!(app("KAFKA_TOPIC"), "notifications");
    let mount = &service("notification-service")["volumes"][0];
    assert_eq!(mount["target"].as_str(), Some("/etc/kafka-ca"));
    assert_eq!(mount["read_only"].as_bool(), Some(true));
    assert!(
        mount["source"]
            .as_str()
            .expect("a source")
            .ends_with("/kafka-ca")
    );
}

#[test]
fn the_history_uses_the_three_nodes() {
    assert_eq!(
        app("VALKEY_URLS"),
        "redis://valkey-1:6379,redis://valkey-2:6379,redis://valkey-3:6379"
    );
    let depends = &service("notification-service")["depends_on"];
    for name in NODES.iter().chain(&["kafka-tls"]) {
        assert_eq!(
            depends[*name]["condition"].as_str(),
            Some("service_healthy"),
            "{name}"
        );
    }
}

/// The names of the registry and the history entries, as `event-types value` and `history-value` print them.
fn registry_values() -> (String, String) {
    let registry: Value = yaml_serde::from_str(REGISTRY).expect("the registry is YAML");
    let mut names = Vec::new();
    let mut history = Vec::new();
    for entry in registry["types"].as_sequence().expect("types") {
        let name = entry["name"].as_str().expect("a name").to_owned();
        if let Some(block) = entry.get("history") {
            let parameters: Vec<&str> = block["parameters"]
                .as_sequence()
                .map_or_default(|list| list.iter().filter_map(Value::as_str).collect());
            history.push(if parameters.is_empty() {
                name.clone()
            } else {
                format!("{name}:{}", parameters.join("+"))
            });
        }
        names.push(name);
    }
    names.sort_unstable();
    history.sort_unstable();
    (names.join(","), history.join(","))
}

#[test]
fn the_event_types_are_the_registry_values() {
    let (types, history) = registry_values();
    assert_eq!(app("EVENT_TYPES"), types);
    assert_eq!(app("HISTORY_EVENT_TYPES"), history);
}

#[test]
fn the_timings_follow_the_scenario_bounds() {
    assert_eq!(app("EVENT_TAIL_STALE_AFTER"), "6s");
    assert_eq!(app("STREAM_KEEP_ALIVE"), "2s");
    assert_eq!(app("CORS_ALLOWED_ORIGINS"), "https://crm.example.test");
    assert_eq!(app("APP_ENV"), "prod");
    assert!(
        service("notification-service")["environment"]["IAM_EVENTS_ENABLED"].is_null(),
        "the IAM tail of issue 24 is on (its default): scenario 6 needs it"
    );
}

#[test]
fn only_the_health_probe_port_is_published_on_the_loopback() {
    let ports = service("notification-service")["ports"].clone();
    assert_eq!(ports.as_sequence().map(Vec::len), Some(1));
    assert_eq!(
        ports[0].as_str(),
        Some("127.0.0.1:${ORG_E2E_SERVICE_PORT:-18081}:8081")
    );
    let health = &service("notification-service")["healthcheck"]["test"];
    assert_eq!(health[1].as_str(), Some("/app/service"));
    assert_eq!(health[2].as_str(), Some("healthcheck"));
}

#[test]
fn the_file_holds_no_secret_and_follows_the_container_rules() {
    assert!(!SERVICE.contains("local-dev-only"));
    for line in SERVICE
        .lines()
        .filter(|line| !line.trim_start().starts_with('#') && line.contains("PASSWORD"))
    {
        assert!(line.contains("${ORG_E2E_KAFKA_PASSWORD:?"), "{line}");
    }
    let document = document();
    for (name, value) in document["services"].as_mapping().expect("services") {
        let name = name.as_str().expect("a name");
        assert_eq!(value["read_only"].as_bool(), Some(true), "{name}");
        assert_eq!(value["cap_drop"][0].as_str(), Some("ALL"), "{name}");
        assert_eq!(
            value["security_opt"][0].as_str(),
            Some("no-new-privileges:true"),
            "{name}"
        );
        assert!(!value["image"].as_str().expect("image").contains("latest"));
        assert_eq!(value["networks"][0].as_str(), Some("org"), "{name}");
    }
}

#[test]
fn the_registry_gate_reads_the_event_types_of_this_file() {
    let makefile = include_str!("../../../../Makefile");
    let command = makefile
        .lines()
        .find(|line| line.starts_with("EVENT_TYPES_CMD"))
        .expect("the Makefile defines EVENT_TYPES_CMD");
    assert!(
        command.contains("tests/e2e/org/compose/compose.service.yml"),
        "the gate G32 must read the org compose file: {command}"
    );
}
