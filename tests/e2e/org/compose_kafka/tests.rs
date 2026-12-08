//! The compose-text tests of the Kafka files (story 2.1) and the tests of the credentials script: every setting that
//! ADR 0033 D5 fixes is read back from the text, so that a change of the broker, a topic or a user fails here and not
//! in a run of the stack. Only the target `org_harness` includes this file, so that the runner `e2e_org` has no code
//! that only tests use.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use yaml_serde::Value;

const KAFKA: &str = include_str!("../compose/compose.kafka.yml");
const BASE: &str = include_str!("../compose/compose.base.yml");
const BROKER_IMAGE: &str =
    "apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837";
const USERS: [&str; 6] = [
    "notification-service",
    "org-producer",
    "iam-control",
    "iam-gateway",
    "iam-gateway-bootstrap",
    "user-service",
];
const PORT: &str = "${ORG_E2E_KAFKA_PORT:-19097}";

fn kafka() -> Value {
    yaml_serde::from_str(KAFKA).expect("compose.kafka.yml is YAML")
}

fn service(name: &str) -> Value {
    kafka()["services"][name].clone()
}

fn env(service: &str, key: &str) -> String {
    service_value(service)["environment"][key]
        .as_str()
        .unwrap_or_else(|| panic!("{service} has no environment value {key}"))
        .to_owned()
}

fn service_value(name: &str) -> Value {
    let value = service(name);
    assert!(value.is_mapping(), "no service {name}");
    value
}

/// The lines of the script of `kafka-init`, as one text.
fn init_script() -> String {
    service_value("kafka-init")["command"][0]
        .as_str()
        .expect("kafka-init has a script")
        .to_owned()
}

/// The health check of the broker as one text.
fn health_check() -> String {
    service_value("kafka-tls")["healthcheck"]["test"][1]
        .as_str()
        .expect("kafka-tls has a health check")
        .to_owned()
}

#[test]
fn the_project_and_its_network_are_named() {
    let base: Value = yaml_serde::from_str(BASE).expect("compose.base.yml is YAML");
    assert_eq!(base["name"].as_str(), Some("notification-org-e2e"));
    assert!(base["networks"]["org"].is_mapping());
}

#[test]
fn the_file_has_the_broker_its_certificate_job_and_its_initialisation_job() {
    let document = kafka();
    let mut names: Vec<&str> = document["services"]
        .as_mapping()
        .expect("services")
        .keys()
        .filter_map(Value::as_str)
        .collect();
    names.sort_unstable();
    assert_eq!(names, ["kafka-init", "kafka-tls", "kafka-tls-setup"]);
    for name in names {
        assert_eq!(
            service(name)["image"].as_str(),
            Some(BROKER_IMAGE),
            "{name}"
        );
    }
}

#[test]
fn the_broker_serves_scram_over_tls_on_two_listeners() {
    assert!(env("kafka-tls", "KAFKA_LISTENERS").contains("SECURE://:9096"));
    assert!(env("kafka-tls", "KAFKA_LISTENERS").contains("SECURE_HOST://:9097"));
    // The two plaintext listeners are not reachable from the other containers of the network (D5, NFR-8).
    let listeners = env("kafka-tls", "KAFKA_LISTENERS");
    let plaintext: Vec<&str> = listeners
        .split(',')
        .filter(|listener| listener.starts_with("INTERNAL:") || listener.starts_with("CONTROLLER:"))
        .collect();
    assert_eq!(
        plaintext,
        ["INTERNAL://127.0.0.1:9094", "CONTROLLER://127.0.0.1:9093"]
    );
    let map = env("kafka-tls", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP");
    assert!(map.contains("SECURE:SASL_SSL") && map.contains("SECURE_HOST:SASL_SSL"));
    assert_eq!(
        env("kafka-tls", "KAFKA_SASL_ENABLED_MECHANISMS"),
        "SCRAM-SHA-512"
    );
    for key in [
        "KAFKA_LISTENER_NAME_SECURE_SCRAM___SHA___512_SASL_JAAS_CONFIG",
        "KAFKA_LISTENER_NAME_SECURE__HOST_SCRAM___SHA___512_SASL_JAAS_CONFIG",
    ] {
        assert!(
            env("kafka-tls", key).contains("ScramLoginModule required"),
            "{key}"
        );
    }
}

#[test]
fn the_host_listener_is_advertised_as_the_published_port() {
    let advertised = env("kafka-tls", "KAFKA_ADVERTISED_LISTENERS");
    assert!(advertised.contains(&format!("SECURE_HOST://localhost:{PORT}")));
    assert!(advertised.contains("SECURE://kafka-tls:9096"));
    assert!(!advertised.contains("localhost:9097"));
    let ports = service("kafka-tls")["ports"].clone();
    assert_eq!(ports[0].as_str(), Some(&*format!("127.0.0.1:{PORT}:9097")));
    assert_eq!(ports.as_sequence().map(Vec::len), Some(1));
}

#[test]
fn the_one_node_has_replication_factor_and_minimum_of_one() {
    for key in [
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR",
    ] {
        assert_eq!(env("kafka-tls", key), "1", "{key}");
    }
    assert_eq!(env("kafka-tls", "KAFKA_AUTO_CREATE_TOPICS_ENABLE"), "false");
}

#[test]
fn the_init_job_makes_the_three_topics_as_the_gateway_fixture_does() {
    let script = init_script();
    assert!(script.contains("--topic notifications --partitions 1 --replication-factor 1"));
    assert!(script.contains("iam_topic iam.events.v1 delete"));
    assert!(script.contains("iam_topic iam.policy.state.v1 compact"));
    for setting in [
        "--partitions 1 --replication-factor 1",
        "--config \"cleanup.policy=$$2\"",
        "--config min.insync.replicas=1",
        "--config unclean.leader.election.enable=false",
        "--config message.timestamp.type=LogAppendTime",
        "--add-config \"cleanup.policy=$$2,min.insync.replicas=1,unclean.leader.election.enable=false,message.timestamp.type=LogAppendTime\"",
    ] {
        assert!(script.contains(setting), "{setting}");
    }
    assert!(script.contains("iam_topic() {"));
    assert_eq!(
        script.matches("\niam_topic ").count(),
        2,
        "one call for each IAM topic"
    );
}

#[test]
fn the_init_job_makes_the_six_users_with_the_password_of_the_run() {
    let script = init_script();
    let list = format!("for user in {}; do", USERS.join(" "));
    assert!(script.contains(&list));
    assert!(script.contains("--add-config \"SCRAM-SHA-512=[password=$$KAFKA_PASSWORD]\""));
    let password = env("kafka-init", "KAFKA_PASSWORD");
    assert!(password.starts_with("${ORG_E2E_KAFKA_PASSWORD:?"));
    assert_eq!(
        service("kafka-init")["network_mode"].as_str(),
        Some("service:kafka-tls")
    );
    assert_eq!(service("kafka-init")["restart"].as_str(), Some("no"));
}

#[test]
fn the_health_check_wants_the_three_topics_and_the_six_users() {
    let check = health_check();
    assert!(check.contains("for topic in notifications iam.events.v1 iam.policy.state.v1; do"));
    let list = format!("for user in {}; do", USERS.join(" "));
    assert!(check.contains(&list));
    assert!(check.contains("--entity-type users"));
    assert!(check.contains("grep -q \"user-principal '$$user' are SCRAM-SHA-512\""));
    assert_eq!(check.matches("|| exit 1").count(), 2);
}

#[test]
fn only_the_authority_reaches_the_clients_and_the_keystore_stays_with_the_broker() {
    let setup = service("kafka-tls-setup");
    let copy = setup["command"][0].as_str().expect("the setup command");
    assert!(
        copy.contains("install -m 0644 /certs/ca.pem /certs/other-ca.pem /ca/")
            && !copy.contains("server.p12"),
        "{copy}"
    );
    let authority = setup["volumes"][2]["source"]
        .as_str()
        .expect("the /ca mount");
    assert!(authority.ends_with("/kafka-ca"), "{authority}");
    assert_eq!(setup["volumes"][2]["target"].as_str(), Some("/ca"));
    // No client of the broker mounts the directory that holds the keystore.
    for (file, text) in [
        (
            "compose.service.yml",
            include_str!("../compose/compose.service.yml"),
        ),
        (
            "compose.iam.yml",
            include_str!("../compose/compose.iam.yml"),
        ),
    ] {
        assert!(
            !text.contains("}/kafka-tls\n"),
            "{file} mounts the keystore directory"
        );
        assert!(text.contains("}/kafka-ca\n"), "{file}");
    }
}

#[test]
fn the_certificate_job_runs_the_script_of_the_repository_into_the_run_directory() {
    let setup = service("kafka-tls-setup");
    let script = setup["volumes"][0]["source"]
        .as_str()
        .expect("the script mount");
    let compose_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("org/compose");
    assert!(compose_dir.join(script).is_file(), "{script}");
    assert!(script.ends_with("scripts/kafka-tls-setup.sh"));
    let certs = setup["volumes"][1]["source"]
        .as_str()
        .expect("the certificate mount");
    assert!(certs.starts_with("${ORG_E2E_RUN_DIR:?") && certs.ends_with("/kafka-tls"));
    assert_eq!(
        setup["volumes"][1]["bind"]["create_host_path"].as_bool(),
        Some(false)
    );
    let broker = service("kafka-tls");
    assert_eq!(broker["volumes"][0]["source"].as_str(), Some(certs));
    assert_eq!(broker["volumes"][0]["read_only"].as_bool(), Some(true));
    assert_eq!(
        broker["depends_on"]["kafka-tls-setup"]["condition"].as_str(),
        Some("service_completed_successfully")
    );
}

#[test]
fn every_service_follows_the_container_rules() {
    let document = kafka();
    let services = document["services"].as_mapping().expect("services");
    for (name, value) in services {
        let name = name.as_str().expect("a name");
        assert_eq!(value["cap_drop"][0].as_str(), Some("ALL"), "{name}");
        assert_eq!(
            value["security_opt"][0].as_str(),
            Some("no-new-privileges:true"),
            "{name}"
        );
        assert!(
            !value["image"]
                .as_str()
                .expect("an image")
                .contains("latest"),
            "{name}"
        );
        assert_ne!(value["privileged"].as_bool(), Some(true), "{name}");
        for port in value["ports"].as_sequence().into_iter().flatten() {
            assert!(
                port.as_str().expect("a port").starts_with("127.0.0.1:"),
                "{name}"
            );
        }
    }
    assert!(service("kafka-tls")["healthcheck"]["test"].is_sequence());
    assert_eq!(
        service("kafka-tls-setup")["read_only"].as_bool(),
        Some(true)
    );
    assert_eq!(service("kafka-init")["read_only"].as_bool(), Some(true));
}

// The credentials script.

fn script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/e2e-org-credentials.sh")
}

/// A fresh run directory below the target directory of the build.
fn run_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("credentials-{name}-{}", std::process::id()));
    // The credentials script wants `/target/` in the path of the run directory, whatever the target directory of
    // the build is called.
    let dir = dir.join("target").join("run");
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("a run directory");
    dir
}

fn run(dir: &Path, ci: bool, args: &[&str]) -> Output {
    let mut command = Command::new("bash");
    command
        .arg(script())
        .args(args)
        .env("ORG_E2E_RUN_DIR", dir)
        .env_remove("CI");
    if ci {
        command.env("CI", "true");
    }
    command.output().expect("bash runs the script")
}

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("a directory")
        .map(|entry| {
            entry
                .expect("an entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort_unstable();
    names
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).expect("a file").permissions().mode() & 0o777
}

#[test]
fn init_writes_the_keys_the_password_and_the_ids_and_signs_no_token() {
    let dir = run_dir("init");
    let output = run(&dir, false, &["init"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        names(&dir),
        [
            "jwt-private.pem",
            "jwt-public-keys.pem",
            "kafka-password",
            "principals.env"
        ]
    );
    assert_eq!(mode(&dir.join("jwt-private.pem")), 0o600);
    assert_eq!(mode(&dir.join("kafka-password")), 0o600);
    let public = fs::read_to_string(dir.join("jwt-public-keys.pem")).expect("the public key");
    assert!(public.starts_with("-----BEGIN PUBLIC KEY-----"));
    let password = fs::read_to_string(dir.join("kafka-password")).expect("the password");
    assert_eq!(password.trim().len(), 48);
    let ids = fs::read_to_string(dir.join("principals.env")).expect("the ids");
    assert_eq!(ids.lines().count(), 3);
    let mut values: Vec<&str> = ids
        .lines()
        .filter_map(|line| line.split_once('='))
        .map(|(_name, value)| value)
        .collect();
    values.sort_unstable();
    values.dedup();
    assert_eq!(values.len(), 3, "three users, three different ids");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    fs::remove_dir_all(&dir).expect("cleanup");
}

/// The bytes of a base64url text without padding.
fn base64url_decode(text: &str) -> Vec<u8> {
    const ALPHABET: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let sextets: Vec<u8> = text
        .chars()
        .map(|character| {
            let value = ALPHABET
                .find(character)
                .unwrap_or_else(|| panic!("not base64url: {character}"));
            u8::try_from(value).expect("a sextet")
        })
        .collect();
    sextets
        .chunks(4)
        .flat_map(|group| {
            let value = |index: usize| u32::from(group.get(index).copied().unwrap_or(0));
            let word = value(0)
                .wrapping_shl(18)
                .wrapping_add(value(1).wrapping_shl(12))
                .wrapping_add(value(2).wrapping_shl(6))
                .wrapping_add(value(3));
            let all = [
                u8::try_from(word.wrapping_shr(16) & 0xff).expect("a byte"),
                u8::try_from(word.wrapping_shr(8) & 0xff).expect("a byte"),
                u8::try_from(word & 0xff).expect("a byte"),
            ];
            // A group of n sextets holds n - 1 whole bytes.
            all.into_iter().take(group.len().saturating_sub(1))
        })
        .collect()
}

/// The claims of a token, after its RS256 signature is verified with the public key of the run.
fn verified_claims(dir: &Path, token: &str) -> serde_json::Value {
    let parts: Vec<&str> = token.trim().split('.').collect();
    assert_eq!(parts.len(), 3, "{token}");
    let signature = dir.join("signature.bin");
    let signed = dir.join("signed.txt");
    fs::write(&signature, base64url_decode(parts[2])).expect("the signature");
    fs::write(&signed, format!("{}.{}", parts[0], parts[1])).expect("the signed text");
    let verified = Command::new("openssl")
        .args(["dgst", "-sha256", "-verify"])
        .arg(dir.join("jwt-public-keys.pem"))
        .arg("-signature")
        .arg(&signature)
        .arg(&signed)
        .output()
        .expect("openssl runs");
    assert!(
        verified.status.success(),
        "the signature does not verify: {}",
        String::from_utf8_lossy(&verified.stderr)
    );
    fs::remove_file(&signature).expect("cleanup");
    fs::remove_file(&signed).expect("cleanup");
    let header: serde_json::Value =
        serde_json::from_slice(&base64url_decode(parts[0])).expect("a JSON header");
    assert_eq!(header["alg"], "RS256");
    serde_json::from_slice(&base64url_decode(parts[1])).expect("JSON claims")
}

#[test]
fn a_token_is_signed_with_the_key_of_the_run_and_carries_the_claims_of_its_principal() {
    let dir = run_dir("token");
    assert!(run(&dir, false, &["init"]).status.success());
    let ids = fs::read_to_string(dir.join("principals.env")).expect("the ids");
    let id_of = |name: &str| {
        ids.lines()
            .find_map(|line| line.strip_prefix(&format!("{name}=")))
            .expect("an id")
            .to_owned()
    };
    for (principal, subject, role) in [
        ("user-a", id_of("ORG_E2E_USER_A_ID"), "ROLE_USER"),
        ("user-b", id_of("ORG_E2E_USER_B_ID"), "ROLE_USER"),
        ("user-c", id_of("ORG_E2E_USER_C_ID"), "ROLE_USER"),
        ("org-admin", "org-admin".to_owned(), "ROLE_SERVICE"),
        ("org-operator", "org-operator".to_owned(), "ROLE_SERVICE"),
        ("org-nobody", "org-nobody".to_owned(), "ROLE_SERVICE"),
    ] {
        let before = names(&dir);
        let output = run(&dir, false, &["token", principal]);
        assert!(output.status.success(), "{principal}");
        assert_eq!(String::from_utf8_lossy(&output.stderr), "", "{principal}");
        let claims = verified_claims(&dir, &String::from_utf8(output.stdout).expect("text"));
        assert_eq!(claims["sub"], subject, "{principal}");
        assert_eq!(claims["roles"], serde_json::json!([role]), "{principal}");
        assert_eq!(claims["iss"], "vilnacrm-user-service");
        assert_eq!(
            claims["aud"],
            serde_json::json!(["vilnacrm-api", "vilnacrm-iam"])
        );
        assert_eq!(claims["sid"], format!("{subject}-session"));
        assert!(claims["jti"].as_str().expect("a jti").starts_with(&subject));
        let (iat, nbf, exp) = (
            claims["iat"].as_i64().expect("iat"),
            claims["nbf"].as_i64().expect("nbf"),
            claims["exp"].as_i64().expect("exp"),
        );
        assert_eq!((nbf, exp - iat), (iat, 600), "{principal}");
        assert_eq!(names(&dir), before, "a token writes no file");
    }
    fs::remove_dir_all(&dir).expect("cleanup");
}

#[test]
fn a_token_of_another_key_does_not_verify() {
    let dir = run_dir("otherkey");
    assert!(run(&dir, false, &["init"]).status.success());
    let other = run_dir("otherkey-2");
    assert!(run(&other, false, &["init"]).status.success());
    let output = run(&other, false, &["token", "org-admin"]);
    let token = String::from_utf8(output.stdout).expect("text");
    let parts: Vec<&str> = token.trim().split('.').collect();
    fs::write(dir.join("signature.bin"), base64url_decode(parts[2])).expect("the signature");
    fs::write(dir.join("signed.txt"), format!("{}.{}", parts[0], parts[1])).expect("the text");
    let verified = Command::new("openssl")
        .args(["dgst", "-sha256", "-verify"])
        .arg(dir.join("jwt-public-keys.pem"))
        .arg("-signature")
        .arg(dir.join("signature.bin"))
        .arg(dir.join("signed.txt"))
        .output()
        .expect("openssl runs");
    assert!(!verified.status.success());
    fs::remove_dir_all(&dir).expect("cleanup");
    fs::remove_dir_all(&other).expect("cleanup");
}

#[test]
fn a_run_without_its_files_and_a_key_that_cannot_sign_end_with_a_message_and_two() {
    let dir = run_dir("missing");
    for principal in ["user-a", "org-admin"] {
        let output = run(&dir, false, &["token", principal]);
        assert_eq!(output.status.code(), Some(2), "{principal}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("is missing: run init first"), "{stderr}");
        assert!(!stderr.contains("unbound variable"), "{stderr}");
    }
    assert!(run(&dir, false, &["init"]).status.success());
    fs::remove_file(dir.join("principals.env")).expect("removed");
    let output = run(&dir, false, &["token", "user-a"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("principals.env is missing"));
    fs::write(dir.join("jwt-private.pem"), "not a key").expect("a bad key");
    let output = run(&dir, false, &["token", "org-admin"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("could not sign the token of org-admin")
    );
    fs::remove_dir_all(&dir).expect("cleanup");
}

#[test]
fn a_claim_value_with_a_quote_or_a_backslash_stays_valid_json() {
    let dir = run_dir("escape");
    assert!(run(&dir, false, &["init"]).status.success());
    let output = Command::new("bash")
        .arg(script())
        .args(["token", "org-admin"])
        .env("ORG_E2E_RUN_DIR", &dir)
        .env("JWT_ISSUER", "a\"b\\c")
        .env_remove("CI")
        .output()
        .expect("bash runs the script");
    assert!(output.status.success());
    let claims = verified_claims(&dir, &String::from_utf8(output.stdout).expect("text"));
    assert_eq!(claims["iss"], "a\"b\\c");
    fs::remove_dir_all(&dir).expect("cleanup");
}

#[test]
fn under_ci_init_masks_the_scram_password_and_otherwise_prints_nothing() {
    let dir = run_dir("initmask");
    let output = run(&dir, true, &["init"]);
    assert!(output.status.success());
    let password = fs::read_to_string(dir.join("kafka-password")).expect("the password");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr).trim(),
        format!("::add-mask::{}", password.trim())
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    fs::remove_dir_all(&dir).expect("cleanup");
    let quiet = run_dir("initquiet");
    assert_eq!(
        String::from_utf8_lossy(&run(&quiet, false, &["init"]).stderr),
        ""
    );
    fs::remove_dir_all(&quiet).expect("cleanup");
}

#[test]
fn under_ci_the_token_is_masked_on_standard_error() {
    let dir = run_dir("mask");
    assert!(run(&dir, false, &["init"]).status.success());
    let output = run(&dir, true, &["token", "user-a"]);
    let token = String::from_utf8(output.stdout).expect("text");
    let stderr = String::from_utf8(output.stderr).expect("text");
    assert_eq!(stderr.trim(), format!("::add-mask::{}", token.trim()));
    fs::remove_dir_all(&dir).expect("cleanup");
}

#[test]
fn a_bad_call_exits_with_two_and_writes_nothing() {
    let dir = run_dir("bad");
    assert!(run(&dir, false, &["init"]).status.success());
    let before = names(&dir);
    for args in [
        &["token", "nobody"][..],
        &["token"],
        &["init", "x"],
        &["sign"],
        &[],
    ] {
        assert_eq!(run(&dir, false, args).status.code(), Some(2), "{args:?}");
    }
    let outside = run(Path::new("/tmp/no-target"), false, &["init"]);
    assert_eq!(outside.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&outside.stderr).contains("below target/"));
    assert_eq!(names(&dir), before);
    fs::remove_dir_all(&dir).expect("cleanup");
}
