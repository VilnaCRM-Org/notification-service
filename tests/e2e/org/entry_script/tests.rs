//! Tests of `scripts/e2e-org.sh` (story 3.1) with a fake `docker`, `git` and `cargo` on the command line of the
//! script. Only the target `org_harness` includes this file.

use std::fs;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

const LOCK_COMMIT: &str = "834205141fd91bdaffbca08249cbf7bd361e2a0b";
const LOCK_SHORT: &str = "834205141fd9";
const REMOTE_COMMIT: &str = "1111111111111111111111111111111111111111";

const DOCKER: &str = r#"#!/usr/bin/env bash
echo "$*" >> "$FAKE_LOG"
echo "compose-env [$(env | grep '^COMPOSE_' | tr '\n' ' ')] for $*" >> "$FAKE_LOG.env"
case "$*" in
  *" up --detach"*)
    echo "env RUN=$ORG_E2E_RUN_DIR PW=$ORG_E2E_KAFKA_PASSWORD SVC=$ORG_E2E_SERVICE_IMAGE GW=$ORG_E2E_GATEWAY_IMAGE UID=$HOST_UID GID=$HOST_GID" >> "$FAKE_LOG"
    [ -z "${FAKE_UP_ERROR:-}" ] || echo "$FAKE_UP_ERROR"
    [ -z "${FAKE_UP_FAIL:-}" ] || exit 1 ;;
  *" config --quiet"*)
    [ -z "${FAKE_CONFIG_FAIL:-}" ] || exit 1
    echo "env RUN=$ORG_E2E_RUN_DIR PW=$ORG_E2E_KAFKA_PASSWORD UID=$HOST_UID GID=$HOST_GID" >> "$FAKE_LOG" ;;
  *"ps --status paused"*) printf '%s' "${FAKE_PAUSED:-}" ;;
  *"ps --all --format"*)
    if [ -f "$(dirname "$0")/ps.next" ]; then cat "$(dirname "$0")/ps.next"; rm "$(dirname "$0")/ps.next"; else printf '%s\n' "${FAKE_PS:-kafka-tls|running|healthy|0}"; fi ;;
  *"ps --all --services"*) printf 'svc-a\n' ;;
  *" logs "*) echo "token eyJhbGciOi.eyJzdWIiOi.c2ln and password $ORG_E2E_KAFKA_PASSWORD" ;;
  "image inspect --format"*) echo sha256:abc123 ;;
  "image inspect"*) exit "${FAKE_INSPECT:-0}" ;;
esac
exit 0
"#;

const GIT: &str = r#"#!/usr/bin/env bash
echo "git $*" >> "$FAKE_LOG"
case "$1" in
  ls-remote) [ -z "${FAKE_LSREMOTE_FAIL:-}" ] || exit 1; printf '%s\trefs/heads/main\n' "${FAKE_LSREMOTE:-}" ;;
  diff) [ -z "${FAKE_DIFF_FAIL:-}" ] || exit 1; printf '%s\n' "${FAKE_DIFF:-}" ;;
  rev-parse) echo abcdef123456 ;;
esac
exit 0
"#;

const CARGO: &str = r#"#!/usr/bin/env bash
echo "cargo $*" >> "$FAKE_LOG"
case "$*" in
  *--no-run*) exit "${FAKE_CARGO_BUILD:-0}" ;;
esac
[ -z "$ORG_E2E_PLAN_ONLY" ] || exit "${FAKE_PLAN:-0}"
exit "${FAKE_CARGO:-0}"
"#;

struct Fixture {
    dir: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "entry-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(dir.join("bin")).expect("a directory");
        let fixture = Self { dir };
        fixture.tool("docker", DOCKER);
        fixture.tool("git", GIT);
        fixture.tool("cargo", CARGO);
        fixture
    }

    fn tool(&self, name: &str, text: &str) -> PathBuf {
        let path = self.dir.join("bin").join(name);
        fs::write(&path, text).expect("a fake tool");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("executable");
        path
    }

    fn base(&self) -> PathBuf {
        self.dir.join("target/e2e-org")
    }

    fn log(&self) -> String {
        fs::read_to_string(self.dir.join("calls")).unwrap_or_default()
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new("bash");
        command
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/e2e-org.sh"))
            .args(args)
            .env("DOCKER", self.dir.join("bin/docker"))
            .env("GIT", self.dir.join("bin/git"))
            .env("CARGO", self.dir.join("bin/cargo"))
            .env("ORG_E2E_BASE", self.base())
            .env("FAKE_LOG", self.dir.join("calls"));
        for name in [
            "ORG_E2E_RUN_DIR",
            "ORG_E2E_KAFKA_PASSWORD",
            "ORG_E2E_PREBUILT",
            "ORG_E2E_KEEP",
            "ORG_E2E_PROJECT",
            "ORG_E2E_GATEWAY_COMMIT",
            "ORG_E2E_BUILD_ARGS",
            "ORG_E2E_GATEWAY_CONTEXT",
            "ORG_E2E_RECORDER_PORT",
            "ORG_E2E_KAFKA_PORT",
            "ORG_E2E_SERVICE_PORT",
            "ORG_E2E_GATEWAY_PORT",
            "ORG_E2E_GATEWAY_INTERNAL_PORT",
            "ORG_E2E_IAM_PORT",
            "ORG_E2E_SERVICE_IMAGE",
            "ORG_E2E_GATEWAY_IMAGE",
            "HOST_UID",
            "HOST_GID",
            "CI",
        ] {
            command.env_remove(name);
        }
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().expect("the script runs")
    }

    fn runs(&self) -> Vec<String> {
        let Ok(entries) = fs::read_dir(self.base().join("run")) else {
            return Vec::new();
        };
        let mut names: Vec<String> = entries
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn id(flag: &str) -> String {
    let output = Command::new("id").arg(flag).output().expect("id runs");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

#[test]
fn an_unknown_subcommand_and_a_missing_one_print_the_usage_and_exit_two() {
    let fixture = Fixture::new();
    for args in [
        &["nonsense"][..],
        &[],
        &["up", "extra"],
        &["guard", "schedule"],
    ] {
        let output = fixture.run(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(stderr(&output).contains("usage:"), "{args:?}");
    }
}

#[test]
fn up_makes_the_run_directory_the_credentials_and_the_directories_of_the_containers() {
    let fixture = Fixture::new();
    let output = fixture.run(&["up"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let runs = fixture.runs();
    assert_eq!(runs.len(), 1);
    let dir = fixture.base().join("run").join(&runs[0]);
    assert!(runs[0].contains('-'), "{}", runs[0]);
    assert_eq!(
        fs::read_to_string(fixture.base().join("current"))
            .expect("current")
            .trim(),
        dir.to_str().expect("text")
    );
    for entry in ["kafka-tls", "kafka-ca", "endpoints"] {
        assert!(dir.join(entry).is_dir(), "{entry}");
    }
    for file in [
        "jwt-private.pem",
        "jwt-public-keys.pem",
        "kafka-password",
        "principals.env",
    ] {
        assert!(dir.join(file).is_file(), "{file}");
    }
}

#[test]
fn up_builds_both_images_and_starts_the_project_with_the_variables_of_the_run() {
    let fixture = Fixture::new();
    let output = fixture.run(&["up"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let log = fixture.log();
    assert!(
        log.contains("build --target prod --tag notification-org-e2e:"),
        "{log}"
    );
    assert!(
        log.contains(&format!(
            "build --target prod --tag org-gateway:{LOCK_SHORT}"
        )),
        "{log}"
    );
    assert!(
        log.contains(
            "compose -p notification-org-e2e -f compose.base.yml -f compose.kafka.yml -f compose.service.yml -f compose.iam.yml up --detach"
        ),
        "{log}"
    );
    let dir = fixture.base().join("run").join(&fixture.runs()[0]);
    let password = fs::read_to_string(dir.join("kafka-password")).expect("a password");
    let env_line = log
        .lines()
        .find(|line| line.starts_with("env RUN="))
        .expect("the environment of up");
    assert!(
        env_line.contains(&format!("RUN={}", dir.display())),
        "{env_line}"
    );
    assert!(
        env_line.contains(&format!("PW={}", password.trim())),
        "{env_line}"
    );
    assert!(
        env_line.contains(" SVC=notification-org-e2e:"),
        "{env_line}"
    );
    assert!(
        env_line.contains(&format!(" GW=org-gateway:{LOCK_SHORT} ")),
        "{env_line}"
    );
    assert!(log.contains("exec -T iam-control /app/service iam-bootstrap --admin-service org-admin --iam-host iam.org.test"), "{log}");
    let printed = stdout(&output);
    assert!(
        printed.contains(&format!("pins: gateway {LOCK_COMMIT}")),
        "{printed}"
    );
    assert_eq!(printed.matches("sha256:abc123").count(), 2, "{printed}");
}

#[test]
fn up_and_check_and_down_export_the_user_of_the_containers() {
    let fixture = Fixture::new();
    let (uid, gid) = (id("-u"), id("-g"));
    let output = fixture.run(&["up"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let up = fixture
        .log()
        .lines()
        .find(|line| line.starts_with("env RUN="))
        .expect("up")
        .to_owned();
    assert!(up.ends_with(&format!("UID={uid} GID={gid}")), "{up}");
    let output = fixture.run(&["check"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let config = fixture
        .log()
        .lines()
        .rfind(|line| line.starts_with("env RUN="))
        .expect("config")
        .to_owned();
    assert!(
        config.ends_with(&format!("UID={uid} GID={gid}")),
        "{config}"
    );
    // A caller's own values win: a runner whose uid is 1001.
    let fixture = Fixture::new();
    let output = fixture
        .command(&["up"])
        .env("HOST_UID", "1001")
        .env("HOST_GID", "121")
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        fixture.log().contains("UID=1001 GID=121"),
        "{}",
        fixture.log()
    );
}

#[test]
fn a_port_that_is_not_a_number_stops_up_before_anything_runs() {
    for (variable, value) in [
        ("ORG_E2E_RECORDER_PORT", "18095\", \"x\": 1"),
        ("ORG_E2E_RECORDER_PORT", "0"),
        ("ORG_E2E_KAFKA_PORT", "65536"),
        ("ORG_E2E_SERVICE_PORT", "http"),
        ("ORG_E2E_GATEWAY_PORT", "0"),
        ("ORG_E2E_GATEWAY_INTERNAL_PORT", "70000"),
        ("ORG_E2E_IAM_PORT", "iam"),
        ("ORG_E2E_IAM_PORT", "08"),
        ("ORG_E2E_IAM_PORT", "0080"),
        ("ORG_E2E_IAM_PORT", "010"),
        ("ORG_E2E_IAM_PORT", "00443"),
    ] {
        let fixture = Fixture::new();
        let output = fixture
            .command(&["up"])
            .env(variable, value)
            .output()
            .expect("runs");
        assert_eq!(output.status.code(), Some(1), "{variable}={value}");
        assert!(
            stderr(&output).contains(&format!("harness: {variable} is not a port number")),
            "{}",
            stderr(&output)
        );
        assert!(
            !stderr(&output).contains("value too great"),
            "no bash error for {variable}={value}: {}",
            stderr(&output)
        );
        assert_eq!(fixture.log(), "", "nothing ran for {variable}={value}");
        assert_eq!(fixture.runs(), Vec::<String>::new());
    }
    let fixture = Fixture::new();
    let output = fixture
        .command(&["up"])
        .env("ORG_E2E_RECORDER_PORT", "18096")
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
}

#[test]
fn a_second_up_makes_a_new_directory_and_keeps_the_last_three() {
    let fixture = Fixture::new();
    let run = fixture.base().join("run");
    for old in [
        "20200101T000000Z-1",
        "20200102T000000Z-1",
        "20200103T000000Z-1",
        "20200104T000000Z-1",
    ] {
        fs::create_dir_all(run.join(old)).expect("an old run");
    }
    assert!(fixture.run(&["up"]).status.success());
    let first = fixture.runs();
    assert_eq!(first.len(), 3, "{first:?}");
    assert_eq!(first[..2], ["20200103T000000Z-1", "20200104T000000Z-1"]);
    assert!(fixture.run(&["up"]).status.success());
    let second = fixture.runs();
    assert_eq!(second.len(), 3, "{second:?}");
    assert_eq!(second[0], "20200104T000000Z-1");
    assert!(!second.contains(&"20200103T000000Z-1".to_owned()));
}

#[test]
fn a_run_directory_that_cannot_be_removed_is_a_warning_and_not_a_failure() {
    let fixture = Fixture::new();
    let run = fixture.base().join("run");
    for old in [
        "20200101T000000Z-1",
        "20200102T000000Z-1",
        "20200103T000000Z-1",
        "20200104T000000Z-1",
    ] {
        fs::create_dir_all(run.join(old)).expect("an old run");
    }
    fixture.tool("rm", "#!/usr/bin/env bash\nexit 1\n");
    let path = format!(
        "{}:{}",
        fixture.dir.join("bin").display(),
        "/usr/local/bin:/usr/bin:/bin"
    );
    let output = fixture
        .command(&["up"])
        .env("PATH", path)
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("warning: could not remove"),
        "{}",
        stderr(&output)
    );
    assert_eq!(fixture.runs().len(), 5);
}

#[test]
fn a_prebuilt_image_that_is_not_loaded_fails_with_the_harness_and_the_image_name() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["up"])
        .env("ORG_E2E_PREBUILT", "1")
        .env("FAKE_INSPECT", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    let text = stderr(&output);
    assert!(
        text.contains("harness") && text.contains("notification-org-e2e:"),
        "{text}"
    );
    assert!(!fixture.log().contains("up --detach"), "nothing started");
    assert!(!fixture.log().contains(" build "), "nothing built");
}

#[test]
fn run_stops_at_a_failed_start_step_and_starts_and_tests_nothing() {
    // `up || exit` switched errexit off inside `up`: a failed image step used to be ignored (review S1).
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("ORG_E2E_PREBUILT", "1")
        .env("FAKE_INSPECT", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let log = fixture.log();
    assert!(!log.contains("up --detach"), "{log}");
    // The runner is built before the stack starts and run once, for its plan alone.
    assert!(log.contains("--test e2e_org --no-run"), "{log}");
    assert_eq!(log.matches("--test e2e_org\n").count(), 1, "{log}");
    assert!(log.contains("down --volumes --remove-orphans"), "{log}");
    assert_eq!(stderr(&output).matches("is not loaded").count(), 1);
}

#[test]
fn an_image_named_by_the_caller_wins_and_is_only_checked_when_prebuilt() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["up"])
        .env("ORG_E2E_SERVICE_IMAGE", "mine:svc")
        .env("ORG_E2E_GATEWAY_IMAGE", "mine:gw")
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
    let log = fixture.log();
    assert!(log.contains("SVC=mine:svc GW=mine:gw"), "{log}");
    assert!(!log.contains(" build "), "{log}");
    let fixture = Fixture::new();
    let output = fixture
        .command(&["up"])
        .env("ORG_E2E_PREBUILT", "1")
        .env("ORG_E2E_SERVICE_IMAGE", "mine:svc")
        .env("FAKE_INSPECT", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("the image mine:svc is not loaded"));
}

#[test]
fn a_tree_with_only_untracked_files_is_not_dirty_for_the_prebuilt_image_tag() {
    // The CI job downloads the image archives into the workspace: untracked files must not rename the image.
    let fixture = Fixture::new();
    fixture.tool(
        "git",
        "#!/usr/bin/env bash\necho \"git $*\" >> \"$FAKE_LOG\"\ncase \"$*\" in\n  *'rev-parse --short=12'*) echo abcdef123456;;\n  *'status --porcelain --untracked-files=no'*) ;;\n  *'status --porcelain'*) echo '?? images.tar';;\nesac\n",
    );
    let output = fixture
        .command(&["up"])
        .env("ORG_E2E_PREBUILT", "1")
        .env("GIT", fixture.dir.join("bin/git"))
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
    let log = fixture.log();
    assert!(
        log.contains("image inspect notification-org-e2e:abcdef123456\n"),
        "{log}"
    );
    assert!(!log.contains("-dirty"), "{log}");
}

#[test]
fn the_script_runs_on_the_bash_and_the_find_of_macos() {
    // bash 3.2 has no mapfile and BSD find has no -printf (review S7).
    let script =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/e2e-org.sh"))
            .expect("the script");
    assert!(!script.contains("mapfile") && !script.contains("-printf"));
    assert!(!script.contains("readarray"));
}

#[test]
fn an_exited_service_is_ready_only_when_it_is_a_one_shot_job() {
    for (service, ready) in [
        ("kafka-init", true),
        ("iam-migrate", true),
        ("iam-endpoints", true),
        ("kafka-tls-setup", true),
        ("notification-service", false),
        ("iam-gateway", false),
        ("valkey-1", false),
    ] {
        let fixture = Fixture::new();
        let output = fixture
            .command(&["up"])
            .env(
                "FAKE_PS",
                format!("kafka-tls|running|healthy|0\n{service}|exited||0"),
            )
            .env("ORG_E2E_WAIT", "2")
            .output()
            .expect("runs");
        assert_eq!(
            output.status.success(),
            ready,
            "{service}: {}",
            stderr(&output)
        );
        if !ready {
            assert!(
                stderr(&output).contains(&format!("{service} is exited")),
                "{}",
                stderr(&output)
            );
        }
    }
}

#[test]
fn prebuilt_images_that_are_loaded_are_not_built() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["up"])
        .env("ORG_E2E_PREBUILT", "1")
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(!fixture.log().contains(" build "), "{}", fixture.log());
    assert!(fixture.log().contains("up --detach"));
}

const UNREADY: [(&str, &str, &str); 7] = [
    ("kafka-tls", "running|unhealthy|0", "kafka"),
    ("kafka-init", "exited||1", "kafka"),
    (
        "notification-service",
        "running|starting|0",
        "notification-service",
    ),
    ("iam-gateway", "running|unhealthy|0", "gateway"),
    ("iam-control", "restarting||0", "iam"),
    ("valkey-2", "running|unhealthy|0", "valkey"),
    ("surprise", "running|unhealthy|0", "harness"),
];

fn ps_with(service: &str, state: &str) -> String {
    format!("kafka-tls|running|healthy|0\niam-migrate|exited||0\n{service}|{state}")
}

#[test]
fn a_service_that_does_not_come_up_is_named_by_its_component() {
    for (service, state, component) in UNREADY {
        let fixture = Fixture::new();
        let output = fixture
            .command(&["up"])
            .env("FAKE_UP_FAIL", "1")
            .env("FAKE_PS", ps_with(service, state))
            .output()
            .expect("runs");
        assert_eq!(output.status.code(), Some(1), "{service}");
        assert!(
            stderr(&output).contains(&format!("e2e-org: {component}: {service} is")),
            "{service}: {}",
            stderr(&output)
        );
    }
}

#[test]
fn a_service_that_is_still_not_ready_at_the_deadline_is_named_by_its_component() {
    for (service, state, component) in UNREADY {
        if state.starts_with("exited") {
            continue;
        }
        let fixture = Fixture::new();
        let output = fixture
            .command(&["up"])
            .env("ORG_E2E_WAIT", "1")
            .env("ORG_E2E_POLL", "0.2")
            .env("FAKE_PS", ps_with(service, state))
            .output()
            .expect("runs");
        assert_eq!(output.status.code(), Some(1), "{service}");
        assert!(
            stderr(&output).contains(&format!("e2e-org: {component}: {service} is")),
            "{service}: {}",
            stderr(&output)
        );
        assert!(
            !fixture.log().contains("iam-bootstrap"),
            "nothing runs after the wait failed"
        );
    }
}

#[test]
fn a_job_that_failed_ends_the_wait_at_once() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["up"])
        .env("ORG_E2E_WAIT", "300")
        .env("FAKE_PS", ps_with("kafka-init", "exited||2"))
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr(&output).contains("e2e-org: kafka: kafka-init is exited (exit code 2)"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn a_service_that_becomes_ready_before_the_deadline_lets_the_start_finish() {
    let fixture = Fixture::new();
    fs::write(
        fixture.dir.join("bin/ps.next"),
        format!("{}\n", ps_with("iam-control", "running|starting|0")),
    )
    .expect("a first answer");
    let output = fixture
        .command(&["up"])
        .env("ORG_E2E_POLL", "0.1")
        .env("ORG_E2E_WAIT", "30")
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(fixture.log().contains("iam-bootstrap"));
}

#[test]
fn a_failed_start_with_no_state_names_the_harness() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["up"])
        .env("FAKE_UP_FAIL", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr(&output).contains("e2e-org: harness:"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn down_unpauses_a_paused_service_before_it_removes_the_project_and_runs_twice() {
    let fixture = Fixture::new();
    for _ in 0..2 {
        let output = fixture
            .command(&["down"])
            .env("FAKE_PAUSED", "kafka-tls\n")
            .output()
            .expect("runs");
        assert!(output.status.success(), "{}", stderr(&output));
    }
    let log = fixture.log();
    let unpause = log.find("unpause kafka-tls").expect("an unpause");
    let down = log.find("down --volumes --remove-orphans").expect("a down");
    assert!(unpause < down, "{log}");
    assert_eq!(log.matches("down --volumes --remove-orphans").count(), 2);
}

#[test]
fn down_without_a_run_still_parses_the_compose_files() {
    let fixture = Fixture::new();
    let output = fixture.run(&["down"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(fixture.log().contains("down --volumes --remove-orphans"));
}

#[test]
fn run_starts_the_runner_and_removes_the_project_on_success() {
    let fixture = Fixture::new();
    let output = fixture.run(&["run"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let log = fixture.log();
    assert!(
        log.contains("cargo test --locked -p e2e-tests --features org --test e2e_org"),
        "{log}"
    );
    assert!(log.contains("down --volumes --remove-orphans"), "{log}");
    // The logs are saved on every run (NFR-11), and the runner's output is stamped with the time of each line.
    let dir = fixture.base().join("run").join(&fixture.runs()[0]);
    assert!(dir.join("logs/svc-a.log").exists());
}

#[test]
fn the_output_of_the_runner_is_stamped_line_by_line() {
    let fixture = Fixture::new();
    fixture.tool("cargo", "#!/usr/bin/env bash\necho \"cargo $*\" >> \"$FAKE_LOG\"\ncase \"$*\" in *--no-run*) exit 0 ;; esac\n[ -z \"$ORG_E2E_PLAN_ONLY\" ] || exit 0\necho first step\necho second step >&2\n");
    let output = fixture.run(&["run"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let text = format!("{}{}", stdout(&output), stderr(&output));
    for step in ["first step", "second step"] {
        let line = text
            .lines()
            .find(|line| line.ends_with(step))
            .expect("a line");
        let stamp = line.strip_suffix(step).expect("the step").trim_end();
        assert!(
            stamp.len() == 11 && stamp.starts_with('[') && stamp.ends_with("Z]"),
            "{line}"
        );
    }
}

#[test]
fn workflow_commands_of_the_runner_are_not_stamped() {
    let fixture = Fixture::new();
    fixture.tool("cargo", "#!/usr/bin/env bash\necho \"cargo $*\" >> \"$FAKE_LOG\"\ncase \"$*\" in *--no-run*) exit 0 ;; esac\n[ -z \"$ORG_E2E_PLAN_ONLY\" ] || exit 0\necho '::error title=org-e2e gateway S1::broken'\necho '  ::add-mask::secret-token' >&2\necho 'an ordinary line'\necho 'text ::error not at the start'\n");
    let output = fixture.run(&["run"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let text = format!("{}{}", stdout(&output), stderr(&output));
    let lines: Vec<&str> = text.lines().collect();
    assert!(
        lines.contains(&"::error title=org-e2e gateway S1::broken"),
        "{text}"
    );
    assert!(lines.contains(&"  ::add-mask::secret-token"), "{text}");
    let ordinary = lines
        .iter()
        .find(|line| line.ends_with("an ordinary line"))
        .expect("a line");
    assert!(ordinary.starts_with('['), "{ordinary}");
    let inner = lines
        .iter()
        .find(|line| line.ends_with("text ::error not at the start"))
        .expect("a line");
    assert!(inner.starts_with('['), "{inner}");
}

#[test]
fn the_compose_variables_of_the_caller_never_reach_a_compose_call() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("COMPOSE_PROJECT_NAME", "dev-stack")
        .env("COMPOSE_FILE", "other.yml")
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
    let env = fs::read_to_string(fixture.dir.join("calls.env")).expect("the calls");
    let calls: Vec<&str> = env
        .lines()
        .filter(|line| line.contains("for compose -p"))
        .collect();
    assert!(!calls.is_empty(), "{env}");
    for call in calls {
        assert!(call.starts_with("compose-env [] "), "{call}");
    }
}

#[test]
fn an_early_failure_exports_the_password_and_collects_no_logs_when_the_project_does_not_parse() {
    // The image is not loaded, so `up` fails before the images are exported: the compose files do not interpolate.
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("ORG_E2E_PREBUILT", "1")
        .env("ORG_E2E_SERVICE_IMAGE", "svc:missing")
        .env("ORG_E2E_GATEWAY_IMAGE", "gw:missing")
        .env("FAKE_INSPECT", "1")
        .env("FAKE_CONFIG_FAIL", "1")
        .env("COMPOSE_PROJECT_NAME", "dev-stack")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let dir = fixture.base().join("run").join(&fixture.runs()[0]);
    assert!(!dir.join("logs/svc-a.log").exists());
    assert!(!fixture.log().contains(" logs "), "{}", fixture.log());
}

#[test]
fn the_password_is_exported_before_the_images_are_checked() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("ORG_E2E_PREBUILT", "1")
        .env("ORG_E2E_SERVICE_IMAGE", "svc:missing")
        .env("ORG_E2E_GATEWAY_IMAGE", "gw:missing")
        .env("FAKE_INSPECT", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    // The config check of collect_logs saw the run's password, not an empty one.
    let config = fixture
        .log()
        .lines()
        .find(|line| line.starts_with("env RUN=") && line.contains("UID="))
        .map(str::to_owned)
        .expect("a config call");
    assert!(!config.contains("PW= "), "{config}");
    assert!(config.contains("PW="), "{config}");
}

#[test]
fn a_container_that_the_daemon_could_not_start_is_named_with_its_reason() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["up"])
        .env("FAKE_UP_FAIL", "1")
        .env(
            "FAKE_UP_ERROR",
            " Container notification-org-e2e-iam-migrate-1 Error response from daemon: exec: \"migrate\": executable file not found in $PATH",
        )
        .env("FAKE_PS", "iam-control|created||0")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let text = stderr(&output);
    assert!(
        text.contains(
            "e2e-org: iam: iam-migrate did not start: exec: \"migrate\": executable file not found"
        ),
        "{text}"
    );
}

#[test]
fn the_plan_is_checked_before_any_container_is_touched() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("FAKE_PLAN", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let log = fixture.log();
    assert!(!log.contains("up --detach"), "{log}");
    assert!(!log.contains("image inspect"), "{log}");
    // Without a run the plan is the second call of cargo, after the compile.
    let calls: Vec<&str> = log
        .lines()
        .filter(|line| line.starts_with("cargo "))
        .collect();
    assert_eq!(calls.len(), 2, "{log}");
    assert!(calls[0].contains("--no-run"), "{log}");
}

#[test]
fn a_failed_plan_writes_its_report_into_a_new_run_directory_and_leaves_the_previous_one_alone() {
    let fixture = Fixture::new();
    fixture.tool(
        "cargo",
        "#!/usr/bin/env bash\necho \"cargo $*\" >> \"$FAKE_LOG\"\ncase \"$*\" in *--no-run*) exit 0 ;; esac\nif [ -n \"$ORG_E2E_PLAN_ONLY\" ]; then\n  echo plan failed > \"$ORG_E2E_RUN_DIR/report.md\"\n  exit 1\nfi\nexit 0\n",
    );
    let previous = fixture.base().join("run/20200101T000000Z-1");
    fs::create_dir_all(&previous).expect("a previous run");
    fs::write(previous.join("report.md"), "the previous report\n").expect("a report");
    fs::write(
        fixture.base().join("current"),
        format!("{}\n", previous.display()),
    )
    .expect("current");
    let output = fixture.command(&["run"]).output().expect("runs");
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert_eq!(
        fs::read_to_string(previous.join("report.md")).expect("kept"),
        "the previous report\n"
    );
    let current = fs::read_to_string(fixture.base().join("current")).expect("current");
    let current = Path::new(current.trim());
    assert_ne!(current, previous);
    assert_eq!(
        fs::read_to_string(current.join("report.md")).expect("a report"),
        "plan failed\n"
    );
    let log = fixture.log();
    assert!(!log.contains("up --detach"), "{log}");
}

#[test]
fn the_run_directory_of_the_plan_is_the_one_that_up_uses() {
    let fixture = Fixture::new();
    let output = fixture.run(&["run"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let runs: Vec<_> = fs::read_dir(fixture.base().join("run"))
        .expect("runs")
        .collect();
    assert_eq!(runs.len(), 1, "one directory for plan and stack");
}

#[test]
fn the_plan_runs_between_the_compile_and_the_start() {
    let fixture = Fixture::new();
    let output = fixture.run(&["run"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let log = fixture.log();
    let compile = log.find("--no-run").expect("a compile");
    let start = log.find("up --detach").expect("a start");
    let calls = log
        .lines()
        .filter(|line| line.starts_with("cargo "))
        .count();
    assert_eq!(calls, 3, "{log}");
    assert!(compile < start, "{log}");
}

#[test]
fn a_signal_saves_the_logs_exits_non_zero_and_removes_the_project() {
    for (signal, status) in [("INT", 130), ("TERM", 143)] {
        let fixture = Fixture::new();
        fixture.tool(
            "cargo",
            &format!("#!/usr/bin/env bash\necho \"cargo $*\" >> \"$FAKE_LOG\"\ncase \"$*\" in *--no-run*) exit 0 ;; esac\n[ -z \"$ORG_E2E_PLAN_ONLY\" ] || exit 0\nkill -{signal} \"$PPID\"\nsleep 1\n"),
        );
        let output = fixture.run(&["run"]);
        assert_eq!(
            output.status.code(),
            Some(status),
            "{signal}: {}",
            stderr(&output)
        );
        let dir = fixture.base().join("run").join(&fixture.runs()[0]);
        assert!(dir.join("logs/svc-a.log").exists(), "{signal}");
        assert!(
            fixture.log().contains("down --volumes --remove-orphans"),
            "{signal}"
        );
    }
}

#[test]
fn a_signal_under_keep_unpauses_the_broker_and_keeps_the_project() {
    let fixture = Fixture::new();
    fixture.tool(
        "cargo",
        "#!/usr/bin/env bash\necho \"cargo $*\" >> \"$FAKE_LOG\"\ncase \"$*\" in *--no-run*) exit 0 ;; esac\n[ -z \"$ORG_E2E_PLAN_ONLY\" ] || exit 0\nkill -INT \"$PPID\"\nsleep 1\n",
    );
    let output = fixture
        .command(&["run"])
        .env("ORG_E2E_KEEP", "1")
        .env("FAKE_PAUSED", "kafka-tls\n")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(130), "{}", stderr(&output));
    let log = fixture.log();
    assert!(log.contains("unpause kafka-tls"), "{log}");
    assert!(!log.contains("down --volumes"), "{log}");
}

#[test]
fn a_kept_stack_is_unpaused_after_an_ordinary_failure_too() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("ORG_E2E_KEEP", "1")
        .env("FAKE_CARGO", "1")
        .env("FAKE_PAUSED", "kafka-tls\n")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        fixture.log().contains("unpause kafka-tls"),
        "{}",
        fixture.log()
    );
}

#[test]
fn a_base_outside_a_target_directory_is_refused_before_a_run_directory_is_made() {
    let fixture = Fixture::new();
    for base in [
        PathBuf::from("/nonexistent-org-e2e/base"),
        PathBuf::from("target/e2e-org"),
    ] {
        let output = fixture
            .command(&["up"])
            .env("ORG_E2E_BASE", &base)
            .output()
            .expect("runs");
        assert_eq!(output.status.code(), Some(1), "{}", base.display());
        let text = stderr(&output);
        assert!(text.contains("harness: ORG_E2E_BASE must be"), "{text}");
        assert!(!base.exists() || base.is_relative(), "no directory is made");
    }
    assert_eq!(fixture.log(), "");
}

#[test]
fn up_prints_and_exports_the_ids_of_the_images_for_the_report() {
    let fixture = Fixture::new();
    let output = fixture.run(&["up"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains(" sha256:abc123"), "{text}");
    assert_eq!(text.matches("image: ").count(), 2, "{text}");
}

#[test]
fn run_saves_redacted_logs_after_a_failure_and_removes_the_project() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("FAKE_CARGO", "3")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(3));
    let dir = fixture.base().join("run").join(&fixture.runs()[0]);
    let saved = fs::read_to_string(dir.join("logs/svc-a.log")).expect("a saved log");
    // The password of the run is deleted with its stack; the fake docker logged it as it saw it.
    let log = fixture.log();
    let password = log
        .split("PW=")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .expect("the password in the log");
    assert!(!dir.join("kafka-password").exists());
    assert!(
        saved.contains("[redacted-token]") && saved.contains("[redacted-password]"),
        "{saved}"
    );
    assert!(
        !saved.contains("eyJ") && !saved.contains(password),
        "{saved}"
    );
    assert!(log.contains("down --volumes --remove-orphans"));
}

#[test]
fn run_keeps_the_project_when_asked() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("ORG_E2E_KEEP", "1")
        .env("FAKE_CARGO", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        !fixture.log().contains("down --volumes"),
        "{}",
        fixture.log()
    );
}

#[test]
fn run_removes_the_project_when_the_start_fails() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("FAKE_UP_FAIL", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    let log = fixture.log();
    assert!(log.contains("down --volumes --remove-orphans"), "{log}");
    // The runner is built before the stack starts and run once, for its plan alone.
    assert!(log.contains("--test e2e_org --no-run"), "{log}");
    assert_eq!(log.matches("--test e2e_org\n").count(), 1, "{log}");
}

#[test]
fn the_runner_is_built_before_the_stack_starts() {
    let fixture = Fixture::new();
    let output = fixture.run(&["run"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let log = fixture.log();
    let build = log.find("--test e2e_org --no-run").expect("a build");
    let start = log.find(" up --detach").expect("a start");
    assert!(build < start, "{log}");
}

#[test]
fn a_runner_that_does_not_build_starts_no_container() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("FAKE_CARGO_BUILD", "101")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(101));
    assert!(!fixture.log().contains(" up --detach"), "{}", fixture.log());
}

#[test]
fn check_runs_the_harness_tests_and_the_compose_check_when_docker_is_there() {
    let fixture = Fixture::new();
    let output = fixture.run(&["check"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let log = fixture.log();
    assert!(
        log.contains("cargo test --locked -p e2e-tests --features org --test org_harness"),
        "{log}"
    );
    assert!(log.contains("compose version"), "{log}");
    assert!(
        log.contains("-f compose.base.yml -f compose.kafka.yml -f compose.service.yml -f compose.iam.yml config --quiet"),
        "{log}"
    );
    let env_line = log
        .lines()
        .find(|line| line.starts_with("env RUN="))
        .expect("the environment");
    assert!(
        env_line.contains("RUN=")
            && env_line.contains("/target/e2e-org/run/check")
            && env_line.contains("PW=check"),
        "{env_line}"
    );
}

#[test]
fn check_skips_the_compose_check_with_a_notice_without_the_docker_cli() {
    let fixture = Fixture::new();
    let bin = fixture.dir.join("only");
    fs::create_dir_all(&bin).expect("a directory");
    for tool in ["id", "dirname", "bash"] {
        let found = Command::new("bash")
            .args(["-c", &format!("command -v {tool}")])
            .output()
            .expect("which");
        let target = String::from_utf8_lossy(&found.stdout).trim().to_owned();
        symlink(&target, bin.join(tool)).expect("a link");
    }
    symlink(fixture.dir.join("bin/cargo"), bin.join("cargo")).expect("a link");
    let output = Command::new("/usr/bin/env")
        .args([
            "-i",
            &format!("PATH={}", bin.display()),
            &format!("FAKE_LOG={}", fixture.dir.join("calls").display()),
        ])
        .args(["bash"])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/e2e-org.sh"))
        .arg("check")
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("notice: the docker CLI or its compose plugin is absent"),
        "{}",
        stderr(&output)
    );
    assert!(
        fixture.log().contains("cargo test"),
        "the harness tests still run"
    );
}

#[test]
fn check_fails_when_the_harness_tests_fail() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["check"])
        .env("FAKE_CARGO", "101")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(101));
    assert!(!fixture.log().contains("config --quiet"));
}

// ---------------------------------------------------------------------------------------------------------------
// The guard.

fn guard(fixture: &Fixture, args: &[&str]) -> Output {
    let mut all = vec!["guard"];
    all.extend_from_slice(args);
    fixture
        .command(&all)
        .env("FAKE_LSREMOTE", REMOTE_COMMIT)
        .output()
        .expect("runs")
}

fn decision(output: &Output) -> (String, String) {
    let text = stdout(output);
    let line = |key: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap_or_default()
            .to_owned()
    };
    (line("decision="), line("gateway_commit="))
}

#[test]
fn the_guard_decides_by_the_table_of_the_cost_rule() {
    let fixture = Fixture::new();
    for (args, want) in [
        (["schedule", "lock", "aaa", "aaa"], "skip"),
        (["schedule", "lock", "aaa", "bbb"], "run"),
        (["schedule", "lock", "aaa", ""], "run"),
        (["schedule", "heads", "aaa", "aaa"], "run"),
        (["workflow_dispatch", "lock", "aaa", "aaa"], "run"),
        (["dispatch", "heads", "aaa", "aaa"], "run"),
        (["pull_request", "lock", "aaa", "aaa"], "run"),
    ] {
        let output = guard(&fixture, &args);
        assert!(output.status.success(), "{args:?}: {}", stderr(&output));
        assert_eq!(decision(&output).0, want, "{args:?}");
    }
}

#[test]
fn the_guard_prints_the_commit_of_the_lock_for_the_lock_leg_and_of_the_remote_for_the_heads_leg() {
    let fixture = Fixture::new();
    let lock = guard(&fixture, &["schedule", "lock", "a", "b"]);
    assert_eq!(decision(&lock).1, LOCK_COMMIT);
    assert_eq!(stdout(&lock).matches("gateway_commit=").count(), 1);
    assert!(
        !fixture.log().contains("ls-remote"),
        "the lock leg reads no remote"
    );
    let heads = guard(&fixture, &["schedule", "heads", "a", "b"]);
    assert_eq!(decision(&heads).1, REMOTE_COMMIT);
    assert!(fixture.log().contains(
        "ls-remote https://github.com/VilnaCRM-Org/api-gateway-service.git refs/heads/main"
    ));
}

#[test]
fn a_failed_ls_remote_fails_the_guard_and_never_falls_back_to_the_lock() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["guard", "schedule", "heads", "a", "b"])
        .env("FAKE_LSREMOTE_FAIL", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr(&output).contains("e2e-org: harness:"),
        "{}",
        stderr(&output)
    );
    assert!(!stdout(&output).contains(LOCK_COMMIT));
    let empty = fixture
        .command(&["guard", "schedule", "heads", "a", "b"])
        .env("FAKE_LSREMOTE", "")
        .output()
        .expect("runs");
    assert_eq!(empty.status.code(), Some(1));
    assert!(
        stderr(&empty).contains("answered no commit"),
        "{}",
        stderr(&empty)
    );
}

#[test]
fn the_guard_refuses_an_unknown_event_or_leg() {
    let fixture = Fixture::new();
    for args in [["push", "lock", "a", "b"], ["schedule", "other", "a", "b"]] {
        let output = guard(&fixture, &args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(stderr(&output).contains("unknown"), "{args:?}");
        assert_eq!(stdout(&output), "");
    }
}

// ---------------------------------------------------------------------------------------------------------------
// The scope.

fn scope(fixture: &Fixture, files: &str) -> String {
    let output = fixture
        .command(&["scope"])
        .env("BASE_SHA", "base")
        .env("HEAD_SHA", "head")
        .env("FAKE_DIFF", files)
        .output()
        .expect("runs");
    assert!(output.status.success(), "{}", stderr(&output));
    stdout(&output).trim().to_owned()
}

#[test]
fn a_path_of_the_harness_job_is_relevant_and_a_documentation_only_change_is_not() {
    let fixture = Fixture::new();
    for path in [
        "tests/e2e/org/recorder.rs",
        "scripts/e2e-org.sh",
        "scripts/e2e-org-build.sh",
        ".github/workflows/org-e2e.yml",
        "make/service.mk",
        "event-types.yaml",
        "Cargo.lock",
        "crates/domain/src/lib.rs",
        "docs/org-e2e.md",
        "producer-kit/samples/order.json",
        ".github/openapi-spec/spec.yaml",
        ".github/graphql-spec/spec",
        "docker-compose.yml",
        "Makefile",
        "scripts/kafka-tls-setup.sh",
        "scripts/valkey-cluster-node.sh",
        "xtask/src/main.rs",
        "specs/25-org-e2e-suite/cross-repo-dependencies.md",
        "rust-toolchain.toml",
        "Cargo.toml",
        ".cargo/config.toml",
    ] {
        assert_eq!(
            scope(&fixture, &format!("README.md\n{path}")),
            "relevant=true",
            "{path}"
        );
    }
    assert_eq!(
        scope(&fixture, "README.md\ndocs/operations.md\nspecs/26/epics.md"),
        "relevant=false"
    );
    assert_eq!(scope(&fixture, ""), "relevant=false");
    assert_eq!(
        scope(
            &fixture,
            "scripts/other.sh\ntests/Load/a.js\n.github/workflows/tests.yml"
        ),
        "relevant=false"
    );
}

#[test]
fn an_unreadable_change_counts_as_relevant() {
    let fixture = Fixture::new();
    let failed = fixture
        .command(&["scope"])
        .env("BASE_SHA", "b")
        .env("HEAD_SHA", "h")
        .env("FAKE_DIFF_FAIL", "1")
        .output()
        .expect("runs");
    assert_eq!(stdout(&failed).trim(), "relevant=true");
    let unset = fixture.run(&["scope"]);
    assert_eq!(stdout(&unset).trim(), "relevant=true");
}

// ---------------------------------------------------------------------------------------------------------------
// The redaction.

fn redact(input: &str, password: &str) -> String {
    use std::io::Write as _;
    use std::process::Stdio;
    let fixture = Fixture::new();
    let mut child = fixture
        .command(&["redact"])
        .env("ORG_E2E_KAFKA_PASSWORD", password)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("the script starts");
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(input.as_bytes())
        .expect("input");
    let output = child.wait_with_output().expect("the script ends");
    assert!(output.status.success());
    stdout(&output)
}

/// A password made for one test, so that no password literal is in the file.
fn generated_password() -> String {
    use std::hash::{BuildHasher as _, Hasher as _, RandomState};
    let random = RandomState::new().build_hasher().finish();
    format!("pw{random:016x}")
}

/// The empty password of a run that has none.
fn none() -> String {
    String::new()
}

#[test]
fn redact_replaces_a_token_and_nothing_else() {
    let text = "Authorization: Bearer eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ4In0.c2ln-_x done\nuser 0192e0d0 event e1 data {\"a\":1}\neyJabc.only.two\n";
    let out = redact(text, &none());
    assert_eq!(
        out,
        "Authorization: Bearer [redacted-token] done\nuser 0192e0d0 event e1 data {\"a\":1}\n[redacted-token]\n"
    );
    assert_eq!(
        redact("eyJa.b\nnot a token eyJ\n", &none()),
        "eyJa.b\nnot a token eyJ\n"
    );
}

#[test]
fn redact_reads_the_password_file_of_the_current_run_when_the_environment_has_none() {
    use std::io::Write as _;
    use std::process::Stdio;
    let fixture = Fixture::new();
    let run = fixture.base().join("run/r1");
    fs::create_dir_all(&run).expect("a run directory");
    let secret = generated_password();
    fs::write(run.join("kafka-password"), format!("{secret}\n")).expect("a password");
    fs::write(
        fixture.base().join("current"),
        format!("{}\n", run.display()),
    )
    .expect("current");
    let mut child = fixture
        .command(&["redact"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("starts");
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(format!("pw {secret} none\n").as_bytes())
        .expect("input");
    let output = child.wait_with_output().expect("ends");
    assert_eq!(stdout(&output), "pw [redacted-password] none\n");
}

#[test]
fn redact_replaces_the_password_of_the_run_everywhere_in_a_line() {
    let secret = generated_password();
    let near = secret.strip_suffix(|_| true).unwrap_or(&secret);
    let out = redact(
        &format!("pw={secret} and again {secret}, other {near}\n"),
        &secret,
    );
    assert_eq!(
        out,
        format!("pw=[redacted-password] and again [redacted-password], other {near}\n")
    );
    let special = [".", "*", "[", "]"].concat();
    let special = format!("{special}{}", generated_password());
    assert_eq!(
        redact(&format!("{special} x\n"), &special),
        "[redacted-password] x\n"
    );
    assert_eq!(redact("unchanged\n", &none()), "unchanged\n");
}

/// O6: a plan that fails runs before `up`, so no container is its own: it must not remove (or unpause) the stack
/// that `ORG_E2E_KEEP=1` kept from an earlier run of the same project, with or without KEEP itself.
#[test]
fn a_failed_plan_never_removes_or_unpauses_a_kept_stack() {
    for keep in [None, Some("1")] {
        let fixture = Fixture::new();
        let mut command = fixture.command(&["run"]);
        command.env("FAKE_PLAN", "1");
        if let Some(keep) = keep {
            command.env("ORG_E2E_KEEP", keep);
        }
        let output = command.output().expect("runs");
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        let log = fixture.log();
        for forbidden in ["down", "unpause", " ps ", " logs "] {
            assert!(!log.contains(forbidden), "{keep:?}: {forbidden}: {log}");
        }
        let current = fs::read_to_string(fixture.base().join("current")).expect("current");
        assert!(Path::new(current.trim()).join("logs").is_dir(), "{current}");
    }
}

/// B30: the internal flags of the script are its own: an exported `stack_touched` or `run_dir_ready` does not make a
/// failed plan remove a kept stack (nor `up` reuse a run directory that was not made).
#[test]
fn an_exported_internal_flag_cannot_make_a_failed_plan_remove_a_kept_stack() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("FAKE_PLAN", "1")
        .env("stack_touched", "1")
        .env("run_dir_ready", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let log = fixture.log();
    for forbidden in ["down", "unpause", " ps ", " logs "] {
        assert!(!log.contains(forbidden), "{forbidden}: {log}");
    }
}

/// QA5 O10: once the stack is removed the run directory keeps its logs and report but not the key and the password.
#[test]
fn the_secrets_of_a_run_are_deleted_when_its_stack_is_removed_and_kept_with_a_kept_stack() {
    for (keep, secrets_stay) in [(None, false), (Some("1"), true)] {
        let fixture = Fixture::new();
        let mut command = fixture.command(&["run"]);
        if let Some(keep) = keep {
            command.env("ORG_E2E_KEEP", keep);
        }
        let output = command.output().expect("runs");
        assert!(output.status.success(), "{}", stderr(&output));
        let dir = fixture.base().join("run").join(&fixture.runs()[0]);
        assert_eq!(
            dir.join("kafka-password").exists(),
            secrets_stay,
            "{keep:?}"
        );
        assert_eq!(
            dir.join("jwt-private.pem").exists(),
            secrets_stay,
            "{keep:?}"
        );
        // What a reader of the run needs stays.
        assert!(
            dir.join("logs/svc-a.log").exists() || keep.is_some(),
            "{keep:?}"
        );
        assert!(dir.join("completed").exists(), "{keep:?}");
        assert!(dir.join("jwt-public-keys.pem").exists(), "{keep:?}");
        if keep.is_some() {
            // A later run that fails its plan moves `current`; `down` of the kept stack still deletes them.
            let typo = fixture
                .command(&["run"])
                .env("FAKE_PLAN", "1")
                .output()
                .expect("runs");
            assert_eq!(typo.status.code(), Some(1), "{}", stderr(&typo));
            let output = fixture.run(&["down"]);
            assert!(output.status.success(), "{}", stderr(&output));
            assert!(!dir.join("kafka-password").exists());
            assert!(!dir.join("jwt-private.pem").exists());
        }
    }
}

/// A start that fails still removes the project: only the plan is before `up`.
#[test]
fn a_run_that_got_as_far_as_up_still_removes_the_project_when_the_runner_fails() {
    let fixture = Fixture::new();
    let output = fixture
        .command(&["run"])
        .env("FAKE_CARGO", "1")
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    assert!(fixture.log().contains("down --volumes --remove-orphans"));
}

fn completed_runs(fixture: &Fixture, names: &[&str]) {
    for name in names {
        fs::create_dir_all(fixture.base().join("run").join(name)).expect("a run");
    }
}

/// QA4 O7: plan-only failures take slots; the newest run whose scenarios ran to their end is never pruned.
#[test]
fn failed_plans_never_delete_the_newest_run_that_ran_its_scenarios() {
    let fixture = Fixture::new();
    completed_runs(
        &fixture,
        &[
            "20200101T000000Z-1",
            "20200102T000000Z-1",
            "20200103T000000Z-1",
            "20200104T000000Z-1",
        ],
    );
    let green = fixture.base().join("run/20200101T000000Z-1");
    fs::write(green.join("completed"), "").expect("a marker");
    let older = fixture.base().join("run/20200102T000000Z-1");
    fs::write(older.join("completed"), "").expect("a marker");
    // Four typos in a row: each makes a directory, none may take the newest completed run (the 2nd).
    for _typo in 0..4 {
        let output = fixture
            .command(&["run"])
            .env("FAKE_PLAN", "1")
            .output()
            .expect("runs");
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        std::thread::sleep(std::time::Duration::from_millis(1100));
    }
    let runs = fixture.runs();
    assert!(runs.contains(&"20200102T000000Z-1".to_owned()), "{runs:?}");
    assert!(!runs.contains(&"20200101T000000Z-1".to_owned()), "{runs:?}");
    // The three newest plus the protected one.
    assert_eq!(runs.len(), 4, "{runs:?}");
}

/// A green run writes the marker; a run that stops in its plan does not.
#[test]
fn a_run_that_finished_its_scenarios_leaves_the_marker_and_a_failed_plan_does_not() {
    let fixture = Fixture::new();
    assert!(fixture.run(&["run"]).status.success());
    let current = fs::read_to_string(fixture.base().join("current")).expect("current");
    assert!(Path::new(current.trim()).join("completed").is_file());
    let red = fixture
        .command(&["run"])
        .env("FAKE_CARGO", "1")
        .output()
        .expect("runs");
    assert_eq!(red.status.code(), Some(1));
    let current = fs::read_to_string(fixture.base().join("current")).expect("current");
    assert!(Path::new(current.trim()).join("completed").is_file());
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let plan = fixture
        .command(&["run"])
        .env("FAKE_PLAN", "1")
        .output()
        .expect("runs");
    assert_eq!(plan.status.code(), Some(1));
    let current = fs::read_to_string(fixture.base().join("current")).expect("current");
    assert!(!Path::new(current.trim()).join("completed").exists());
}
