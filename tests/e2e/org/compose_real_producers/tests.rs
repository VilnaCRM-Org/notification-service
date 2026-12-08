//! The compose-text tests of the profile `real-producers` (story 5.3): user-service as a real producer, nothing started
//! by default, and the lock entries that the images come from. Only the target `org_harness` includes this file.

use yaml_serde::Value;

const PROFILE: &str = include_str!("../compose/compose.real-producers.yml");
const LOCK: &str = include_str!("../images.lock");
const USER_SERVICE_COMMIT: &str = "176f402b61e9be0fc47beb98c36e11047d289979";

fn document() -> Value {
    let mut value: Value =
        yaml_serde::from_str(PROFILE).expect("compose.real-producers.yml is YAML");
    value.apply_merge().expect("the merge keys resolve");
    value
}

fn service(name: &str) -> Value {
    let value = document()["services"][name].clone();
    assert!(value.is_mapping(), "no service {name}");
    value
}

#[test]
fn every_service_of_the_file_is_in_the_profile_and_none_starts_by_default() {
    let document = document();
    let services = document["services"].as_mapping().expect("services");
    assert_eq!(services.len(), 4);
    for (name, service) in services {
        let profiles: Vec<&str> = service["profiles"]
            .as_sequence()
            .unwrap_or_else(|| panic!("{name:?} has no profile"))
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!(profiles, ["real-producers"], "{name:?}");
    }
}

#[test]
fn user_service_publishes_with_the_scram_user_of_its_own_and_the_kill_switch_on() {
    let environment = &service("user-service")["environment"];
    for (key, want) in [
        ("ACCOUNT_NOTIFICATIONS_ENABLED", "true"),
        ("KAFKA_BOOTSTRAP_SERVERS", "kafka-tls:9096"),
        ("KAFKA_SECURITY_PROTOCOL", "sasl_ssl"),
        ("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
        ("KAFKA_SASL_USERNAME", "user-service"),
        ("KAFKA_NOTIFICATION_TOPIC", "notifications"),
    ] {
        assert_eq!(environment[key].as_str(), Some(want), "{key}");
    }
    assert!(
        environment["KAFKA_SASL_PASSWORD"]
            .as_str()
            .is_some_and(|value| value.contains("ORG_E2E_KAFKA_PASSWORD"))
    );
    assert_eq!(service("user-service-workers")["environment"], *environment);
}

#[test]
fn the_images_come_from_the_lock_variables_and_the_stores_are_pinned_by_digest() {
    assert_eq!(
        service("user-service")["image"].as_str(),
        Some("${ORG_E2E_USER_SERVICE_IMAGE}")
    );
    assert_eq!(
        service("user-service-workers")["image"].as_str(),
        Some("${ORG_E2E_USER_SERVICE_WORKERS_IMAGE}")
    );
    for name in ["user-service-database", "user-service-redis"] {
        let image = service(name)["image"]
            .as_str()
            .expect("an image")
            .to_owned();
        assert!(image.contains("@sha256:"), "{name}: {image}");
    }
}

#[test]
fn the_lock_has_the_user_service_entries_at_the_pinned_commit() {
    let lock: toml::Table = toml::from_str(LOCK).expect("the lock is TOML");
    for entry in ["user_service", "user_service_workers"] {
        let source = lock["source"][entry].as_table().expect("a source entry");
        assert_eq!(
            source["commit"].as_str(),
            Some(USER_SERVICE_COMMIT),
            "{entry}"
        );
        assert_eq!(
            source["repository"].as_str(),
            Some("https://github.com/VilnaCRM-Org/user-service.git")
        );
    }
    assert!(LOCK.contains("replace each entry by an `[image.<name>]` table"));
}

#[test]
fn the_two_stores_set_no_new_privileges() {
    for name in ["user-service-database", "user-service-redis"] {
        assert!(
            service(name)["security_opt"]
                .as_sequence()
                .is_some_and(|options| options
                    .iter()
                    .any(|option| option.as_str() == Some("no-new-privileges:true"))),
            "{name}"
        );
    }
}

#[test]
fn the_two_first_party_services_drop_their_capabilities_and_have_a_health_check() {
    for name in ["user-service", "user-service-workers"] {
        let service = service(name);
        assert_eq!(
            service["cap_drop"][0].as_str(),
            Some("ALL"),
            "{name} drops every capability"
        );
        assert!(
            service["security_opt"]
                .as_sequence()
                .is_some_and(|options| options
                    .iter()
                    .any(|option| option.as_str() == Some("no-new-privileges:true"))),
            "{name} sets no-new-privileges"
        );
        assert!(service["healthcheck"]["test"].is_sequence(), "{name}");
    }
    assert_eq!(
        service("user-service-workers")["depends_on"]["user-service"]["condition"].as_str(),
        Some("service_healthy")
    );
}

/// The host ports of every compose file of the suite, with the file that publishes each.
fn published_ports() -> Vec<(String, String)> {
    let files = [
        (
            "compose.kafka.yml",
            include_str!("../compose/compose.kafka.yml"),
        ),
        (
            "compose.service.yml",
            include_str!("../compose/compose.service.yml"),
        ),
        (
            "compose.iam.yml",
            include_str!("../compose/compose.iam.yml"),
        ),
        ("compose.real-producers.yml", PROFILE),
    ];
    let mut ports = Vec::new();
    for (file, text) in files {
        let mut document: Value = yaml_serde::from_str(text).expect("a compose file");
        document.apply_merge().expect("the merge keys resolve");
        for (name, service) in document["services"].as_mapping().expect("services") {
            for port in service["ports"].as_sequence().into_iter().flatten() {
                ports.push((
                    format!("{file}: {}", name.as_str().unwrap_or("?")),
                    port.as_str().expect("a short port").to_owned(),
                ));
            }
        }
    }
    ports
}

#[test]
fn no_host_port_is_published_twice_across_the_compose_files() {
    let mut seen = std::collections::BTreeMap::new();
    let ports = published_ports();
    assert!(ports.len() >= 6, "{ports:?}");
    for (owner, mapping) in ports {
        // `127.0.0.1:${VARIABLE:-default}:container`: the default is the host port of a plain run.
        let host = mapping
            .split_once(":${")
            .and_then(|(_, rest)| rest.split_once(":-"))
            .and_then(|(_, rest)| rest.split_once('}'))
            .map_or_else(|| mapping.clone(), |(default, _)| default.to_owned());
        assert!(mapping.starts_with("127.0.0.1:"), "{owner}: {mapping}");
        if let Some(first) = seen.insert(host.clone(), owner.clone()) {
            panic!("the host port {host} is published by {first} and by {owner}");
        }
    }
}
