//! The compose-text tests of the IAM file (story 2.3): the control plane, the data plane and the services around
//! them as ADR 0033 D3, D7, D12 and D23 fix them. Only the target `org_harness` includes this file.

use yaml_serde::Value;

const IAM: &str = include_str!("../compose/compose.iam.yml");
const LOKI: &str = include_str!("../config/loki.yaml");
const VALKEY_IMAGE: &str =
    "valkey/valkey:9.2.1@sha256:169567d6288e5f08aa141847c0c3e0864a32e727682ca6f052a20567c7103ef8";
const LOKI_IMAGE: &str =
    "grafana/loki:3.4.2@sha256:58a6c186ce78ba04d58bfe2a927eff296ba733a430df09645d56cdc158f3ba08";
const PASSWORD: &str = "${ORG_E2E_KAFKA_PASSWORD:?run scripts/e2e-org-credentials.sh init}";

fn document() -> Value {
    let mut value: Value = yaml_serde::from_str(IAM).expect("compose.iam.yml is YAML");
    value.apply_merge().expect("the merge keys resolve");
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

#[test]
fn the_file_has_the_database_the_store_loki_the_migration_and_the_two_planes() {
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
        [
            "database",
            "iam-control",
            "iam-endpoints",
            "iam-gateway",
            "iam-migrate",
            "iam-valkey",
            "loki"
        ]
    );
}

#[test]
fn the_images_are_pinned_and_the_first_party_ones_come_from_the_lock() {
    assert!(
        service("database")["image"]
            .as_str()
            .expect("image")
            .starts_with("postgres:16-alpine@sha256:")
    );
    assert_eq!(service("iam-valkey")["image"].as_str(), Some(VALKEY_IMAGE));
    assert_eq!(service("loki")["image"].as_str(), Some(LOKI_IMAGE));
    for name in ["iam-migrate", "iam-control", "iam-gateway"] {
        assert_eq!(
            service(name)["image"].as_str(),
            Some("${ORG_E2E_GATEWAY_IMAGE}"),
            "{name}"
        );
        assert!(service(name)["build"].is_null(), "{name}");
    }
    assert_eq!(
        service("iam-migrate")["command"][0].as_str(),
        Some("migrate")
    );
    assert_eq!(service("iam-control")["command"][0].as_str(), Some("serve"));
    assert_eq!(
        service("iam-gateway")["command"][0].as_str(),
        Some("gateway")
    );
}

#[test]
fn loki_has_the_configuration_of_the_gateway_compose() {
    assert!(LOKI.contains("allow_structured_metadata: true"));
    assert!(LOKI.contains("auth_enabled: false"));
    assert_eq!(
        service("loki")["volumes"][0]["source"].as_str(),
        Some("../config/loki.yaml")
    );
}

#[test]
fn the_control_plane_reaches_kafka_with_scram_and_fences_through_static_pods() {
    let expected = [
        ("KAFKA_BOOTSTRAP_SERVERS", "kafka-tls:9096"),
        ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
        ("KAFKA_SASL_USERNAME", "iam-control"),
        ("KAFKA_SASL_PASSWORD", PASSWORD),
        ("KAFKA_CA_FILE", "/etc/kafka-ca/ca.pem"),
        ("KAFKA_CONFIG_GATES", "relaxed"),
        ("POLICY_TOPIC", "iam.policy.state.v1"),
        ("EVENTS_TOPIC", "iam.events.v1"),
        ("LOKI_QUERY_URL", "http://loki:3100"),
        ("JWT_PUBLIC_KEYS_FILE", "/etc/service/jwt-public-keys.pem"),
        ("FRESHNESS_HARD_BOUND", "30s"),
        ("SYNC_FENCE_POD_DISCOVERY", "static"),
        ("SYNC_FENCE_STATIC_PODS", "iam-gateway=iam-gateway:9090"),
        ("APP_ENV", "dev"),
        ("DATABASE_URL", "postgres://app@database:5432/app"),
    ];
    for (key, value) in expected {
        assert_eq!(env("iam-control", key), value, "{key}");
    }
    assert!(service("iam-control")["environment"]["USER_EVENTS_TOPIC"].is_null());
    assert_eq!(
        service("iam-control")["ports"][0].as_str(),
        Some("127.0.0.1:${ORG_E2E_IAM_PORT:-18082}:8081")
    );
}

#[test]
fn the_data_plane_discovers_static_upstreams_and_uses_two_scram_users() {
    let expected = [
        ("UPSTREAM_DISCOVERY", "static"),
        (
            "UPSTREAM_STATIC_ENDPOINTS_FILE",
            "/etc/upstream/upstream-endpoints.json",
        ),
        ("JWT_PUBLIC_KEYS_FILE", "/etc/service/jwt-public-keys.pem"),
        ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
        ("KAFKA_SASL_USERNAME", "iam-gateway"),
        ("KAFKA_SASL_PASSWORD", PASSWORD),
        ("KAFKA_BOOTSTRAP_SASL_USERNAME", "iam-gateway-bootstrap"),
        ("KAFKA_BOOTSTRAP_SASL_PASSWORD", "${ORG_E2E_KAFKA_PASSWORD}"),
        ("KAFKA_CA_FILE", "/etc/kafka-ca/ca.pem"),
        ("KAFKA_CONFIG_GATES", "relaxed"),
        ("APP_ENV", "dev"),
        ("RATE_LIMIT_STORE_URL", "redis://iam-valkey:6379"),
        ("LOKI_PUSH_URL", "http://loki:3100/loki/api/v1/push"),
        ("POD_NAME", "iam-gateway"),
        ("POD_NAMESPACE", "org"),
        ("GATEWAY_ZONE", "local"),
        ("FRESHNESS_HARD_BOUND", "30s"),
        ("GATEWAY_INTERNAL_LISTEN", "0.0.0.0:9090"),
    ];
    for (key, value) in expected {
        assert_eq!(env("iam-gateway", key), value, "{key}");
    }
}

#[test]
fn the_idle_timeout_of_the_gateway_is_above_the_keep_alive_of_the_service() {
    let idle = env("iam-gateway", "STREAM_IDLE_TIMEOUT");
    let seconds: u64 = idle.trim_end_matches('s').parse().expect("seconds");
    assert!(idle.ends_with('s') && seconds > 2, "{idle}");
}

#[test]
fn the_gateway_publishes_its_two_listeners_and_resolves_the_recorder_on_the_host() {
    let ports = service("iam-gateway")["ports"].clone();
    assert_eq!(
        ports[0].as_str(),
        Some("127.0.0.1:${ORG_E2E_GATEWAY_PORT:-18443}:8443")
    );
    assert_eq!(
        ports[1].as_str(),
        Some("127.0.0.1:${ORG_E2E_GATEWAY_INTERNAL_PORT:-19090}:9090")
    );
    assert_eq!(ports.as_sequence().map(Vec::len), Some(2));
    assert_eq!(
        service("iam-gateway")["extra_hosts"][0].as_str(),
        Some("host.docker.internal:host-gateway")
    );
}

#[test]
fn the_endpoints_file_names_the_control_plane_and_the_recorder() {
    let job = service("iam-endpoints");
    let script = job["command"][0].as_str().expect("the script");
    assert!(script.contains("> /out/upstream-endpoints.json"));
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("endpoints-{}", std::process::id()));
    drop(std::fs::remove_dir_all(&dir));
    std::fs::create_dir_all(&dir).expect("a directory");
    let run = script
        .replace("${ORG_E2E_RECORDER_PORT:-18095}", "18095")
        .replace("/out/", &format!("{}/", dir.display()));
    let status = std::process::Command::new("bash")
        .args(["-euc", &run])
        .status()
        .expect("bash runs the job");
    assert!(status.success());
    let json = std::fs::read_to_string(dir.join("upstream-endpoints.json")).expect("the file");
    std::fs::remove_dir_all(&dir).expect("cleanup");
    let endpoints: serde_json::Value = serde_json::from_str(&json).expect("JSON");
    assert_eq!(endpoints["iam-control"][0]["address"], "iam-control");
    assert_eq!(endpoints["iam-control"][0]["port"], 8081);
    let notification = &endpoints["notification-service"][0];
    assert_eq!(notification["address"], "host.docker.internal");
    assert_eq!(notification["port"], 18095);
    assert_eq!(notification["zone"], "local");
    let gateway = service("iam-gateway");
    assert_eq!(
        gateway["depends_on"]["iam-endpoints"]["condition"].as_str(),
        Some("service_completed_successfully")
    );
    assert!(
        gateway["volumes"]
            .as_sequence()
            .expect("volumes")
            .iter()
            .any(|mount| mount["target"].as_str() == Some("/etc/upstream"))
    );
}

#[test]
fn iam_runs_without_aws_and_a_dead_queue_endpoint() {
    for name in ["iam-migrate", "iam-control"] {
        assert_eq!(env(name, "AWS_REGION"), "us-east-1", "{name}");
        assert_eq!(env(name, "AWS_ACCESS_KEY_ID"), "test", "{name}");
        assert_eq!(env(name, "AWS_SECRET_ACCESS_KEY"), "test", "{name}");
        assert_eq!(
            env(name, "AWS_ENDPOINT_URL_SQS"),
            "http://sqs.invalid:4566",
            "{name}"
        );
        assert_eq!(env(name, "SQS_CONNECT_TIMEOUT"), "500ms", "{name}");
        assert_eq!(env(name, "SQS_OPERATION_TIMEOUT"), "1s", "{name}");
    }
    let services = format!("{:?}", document()["services"]).to_ascii_lowercase();
    assert!(!services.contains("localstack") && !services.contains("amazonaws"));
    // No variable of the host's AWS configuration is passed through: every AWS value is a literal.
    for line in IAM
        .lines()
        .filter(|line| line.trim_start().starts_with("AWS_"))
    {
        assert!(!line.contains('$'), "{line}");
    }
}

#[test]
fn the_health_checks_use_ping_and_never_the_health_endpoint() {
    let control = &service("iam-control")["healthcheck"]["test"];
    assert_eq!(control[1].as_str(), Some("/app/service"));
    assert_eq!(control[2].as_str(), Some("healthcheck"));
    assert!(control[3].is_null());
    let gateway = &service("iam-gateway")["healthcheck"]["test"];
    assert_eq!(gateway[3].as_str(), Some("--mode"));
    assert_eq!(gateway[4].as_str(), Some("gateway"));
    for name in ["iam-control", "iam-gateway"] {
        let text = format!("{:?}", service(name)["healthcheck"]);
        assert!(!text.contains("/api/health"), "{name}");
    }
}

#[test]
fn the_planes_wait_for_the_broker_with_its_topics_and_users() {
    for name in ["iam-control", "iam-gateway"] {
        assert_eq!(
            service(name)["depends_on"]["kafka-tls"]["condition"].as_str(),
            Some("service_healthy"),
            "{name}"
        );
    }
    assert_eq!(
        service("iam-control")["depends_on"]["iam-migrate"]["condition"].as_str(),
        Some("service_completed_successfully")
    );
}

#[test]
fn the_file_follows_the_container_rules_and_publishes_on_the_loopback_only() {
    let document = document();
    for (name, value) in document["services"].as_mapping().expect("services") {
        let name = name.as_str().expect("a name");
        assert_eq!(value["cap_drop"][0].as_str(), Some("ALL"), "{name}");
        assert_eq!(
            value["security_opt"][0].as_str(),
            Some("no-new-privileges:true"),
            "{name}"
        );
        assert!(!value["image"].as_str().expect("image").contains("latest"));
        assert_ne!(value["privileged"].as_bool(), Some(true), "{name}");
        assert_eq!(value["networks"][0].as_str(), Some("org"), "{name}");
        for port in value["ports"].as_sequence().into_iter().flatten() {
            assert!(
                port.as_str().expect("a port").starts_with("127.0.0.1:"),
                "{name}"
            );
        }
    }
    for name in ["iam-migrate", "iam-control", "iam-gateway"] {
        assert_eq!(service(name)["read_only"].as_bool(), Some(true), "{name}");
    }
    assert!(service("database")["ports"].is_null());
}

// The build script.

mod build {
    use std::fs;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Output};

    /// The commit of `[source.gateway]`, read from the lock, so that a bump of the lock is one edit.
    fn commit() -> String {
        include_str!("../images.lock")
            .lines()
            .skip_while(|line| *line != "[source.gateway]")
            .find_map(|line| line.strip_prefix("commit = \""))
            .and_then(|rest| rest.strip_suffix('"'))
            .expect("the lock pins the gateway")
            .to_owned()
    }

    fn short() -> String {
        commit().chars().take(12).collect()
    }

    fn script() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/e2e-org-build.sh")
    }

    /// A fake `docker` that records its arguments, one call per line, and answers `image inspect` with `inspect`.
    fn fake_docker(name: &str, inspect: i32) -> (PathBuf, PathBuf) {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("build-{name}-{}", std::process::id()));
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir).expect("a directory");
        let log = dir.join("calls");
        let docker = dir.join("docker");
        fs::write(
            &docker,
            format!(
                "#!/usr/bin/env bash\necho \"$*\" >> '{}'\n[ \"$1 $2\" = 'image inspect' ] && exit {inspect}\nexit 0\n",
                log.display()
            ),
        )
        .expect("the fake");
        fs::set_permissions(&docker, fs::Permissions::from_mode(0o755)).expect("executable");
        (docker, log)
    }

    /// A fake `git` for `-C <dir> rev-parse HEAD` (answers `head`), `-C <dir> rev-parse --short=12 HEAD` and
    /// `-C <dir> status --porcelain` (answers `status`).
    fn fake_git(name: &str, head: &str, status: &str) -> PathBuf {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("git-{name}-{}", std::process::id()));
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir).expect("a directory");
        let git = dir.join("git");
        fs::write(
            &git,
            format!(
                "#!/usr/bin/env bash\ncase \"$3 $4\" in\n  'rev-parse HEAD') echo '{head}';;\n  'rev-parse --short=12') echo '{short}';;\n  'status --porcelain') printf '%s' '{status}';;\nesac\n",
                short = head.get(..12).unwrap_or(head),
            ),
        )
        .expect("the fake");
        fs::set_permissions(&git, fs::Permissions::from_mode(0o755)).expect("executable");
        git
    }

    fn run(docker: &Path, args: &[&str], envs: &[(&str, &str)]) -> Output {
        let mut command = Command::new("bash");
        command
            .arg(script())
            .args(args)
            .env("DOCKER", docker)
            .env_remove("GIT")
            .env_remove("ORG_E2E_PREBUILT")
            .env_remove("ORG_E2E_BUILD_ARGS")
            .env_remove("ORG_E2E_GATEWAY_CONTEXT");
        for (key, value) in envs {
            command.env(key, value);
        }
        command.output().expect("bash runs the script")
    }

    fn calls(log: &Path) -> String {
        fs::read_to_string(log).unwrap_or_default()
    }

    #[test]
    fn the_gateway_is_built_from_the_git_url_at_the_pinned_commit() {
        let (docker, log) = fake_docker("gateway", 0);
        let output = run(&docker, &["gateway"], &[]);
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            format!("org-gateway:{}\n", short())
        );
        let calls = calls(&log);
        let expected = format!(
            "build --target prod --tag org-gateway:{} https://github.com/VilnaCRM-Org/api-gateway-service.git#{}",
            short(),
            commit()
        );
        assert_eq!(calls.trim(), expected);
        assert!(!calls.contains("cache"));
    }

    #[test]
    fn the_service_is_built_from_the_checkout() {
        let (docker, log) = fake_docker("service", 0);
        let output = run(&docker, &["service"], &[]);
        assert!(output.status.success());
        let image = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        assert!(image.starts_with("notification-org-e2e:"), "{image}");
        let calls = calls(&log);
        assert!(calls.starts_with(&format!("build --target prod --tag {image} ")));
        assert!(
            calls
                .trim()
                .ends_with(env!("CARGO_MANIFEST_DIR").trim_end_matches("/tests/e2e"))
        );
    }

    #[test]
    fn extra_words_and_a_local_context_replace_nothing_else() {
        let (docker, log) = fake_docker("extra", 0);
        let git = fake_git("extra", &commit(), "");
        let output = run(
            &docker,
            &["gateway"],
            &[
                ("GIT", git.to_str().expect("a path")),
                ("ORG_E2E_BUILD_ARGS", "--network host --build-context a=b"),
                ("ORG_E2E_GATEWAY_CONTEXT", "/somewhere/gateway"),
            ],
        );
        assert!(output.status.success());
        assert_eq!(
            calls(&log).trim(),
            format!(
                "build --target prod --tag org-gateway:{} --network host --build-context a=b /somewhere/gateway",
                short()
            )
        );
    }

    #[test]
    fn a_local_context_at_another_commit_or_with_changes_is_refused_and_nothing_is_built() {
        let other = "1111111111111111111111111111111111111111";
        for (name, head, status, said) in [
            ("other", other, "", "is not at"),
            ("none", "", "", "no commit"),
            ("dirty", &commit(), " M src/main.rs", "uncommitted changes"),
        ] {
            let (docker, log) = fake_docker(name, 0);
            let git = fake_git(name, head, status);
            let output = run(
                &docker,
                &["gateway"],
                &[
                    ("GIT", git.to_str().expect("a path")),
                    ("ORG_E2E_GATEWAY_CONTEXT", "/somewhere/gateway"),
                ],
            );
            assert_eq!(output.status.code(), Some(1), "{name}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("harness") && stderr.contains(said),
                "{name}: {stderr}"
            );
            assert_eq!(calls(&log), "", "{name}");
        }
    }

    #[test]
    fn the_tag_of_the_service_image_says_when_the_tree_is_dirty() {
        let (docker, _log) = fake_docker("dirty-service", 0);
        for (status, expected) in [
            ("", "notification-org-e2e:abcdef012345\n"),
            (" M Makefile", "notification-org-e2e:abcdef012345-dirty\n"),
        ] {
            let git = fake_git("service", "abcdef0123456789", status);
            let output = run(
                &docker,
                &["service"],
                &[("GIT", git.to_str().expect("a path"))],
            );
            assert_eq!(String::from_utf8_lossy(&output.stdout), expected);
        }
    }

    #[test]
    fn a_build_without_extra_words_runs_under_the_old_array_rules_of_bash() {
        let script = fs::read_to_string(script()).expect("the script");
        assert!(script.contains("${extra[@]+\"${extra[@]}\"}"));
    }

    #[test]
    fn a_prebuilt_image_is_checked_and_nothing_is_built() {
        let (docker, log) = fake_docker("prebuilt", 0);
        let output = run(&docker, &["gateway"], &[("ORG_E2E_PREBUILT", "1")]);
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            format!("org-gateway:{}\n", short())
        );
        assert_eq!(
            calls(&log).trim(),
            &format!("image inspect org-gateway:{}", short())
        );
    }

    #[test]
    fn a_missing_prebuilt_image_fails_with_the_component_harness() {
        let (docker, log) = fake_docker("missing", 1);
        let output = run(&docker, &["gateway"], &[("ORG_E2E_PREBUILT", "1")]);
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("harness") && stderr.contains(&format!("org-gateway:{}", short())));
        assert!(!calls(&log).contains("build"));
    }

    #[test]
    fn a_bad_call_exits_with_two() {
        let (docker, log) = fake_docker("bad", 0);
        for args in [&[][..], &["both"], &["gateway", "x"]] {
            assert_eq!(run(&docker, args, &[]).status.code(), Some(2), "{args:?}");
        }
        assert_eq!(calls(&log), "");
    }
}
