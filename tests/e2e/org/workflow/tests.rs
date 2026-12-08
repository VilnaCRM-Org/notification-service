//! The text tests of `.github/workflows/org-e2e.yml` (story 5.2, D17, D18): the file is read as data, so a change of a
//! trigger, a timeout, a pin or a condition that the architecture fixes fails here and not in the first nightly run.
//! Only the target `org_harness` includes this file.

use std::path::PathBuf;
use std::process::Command;

use yaml_serde::Value;

const WORKFLOW: &str = include_str!("../../../../.github/workflows/org-e2e.yml");
const HEADS_SCHEDULE: &str = "47 3 * * 1";
const JOBS: [(&str, u64); 5] = [
    ("harness", 15),
    ("guard", 5),
    ("build-gateway", 45),
    ("build-service", 30),
    ("suite", 45),
];

fn document() -> Value {
    yaml_serde::from_str(WORKFLOW).expect("org-e2e.yml is YAML")
}

/// The `on:` mapping; a YAML 1.1 reader would read the key `on` as a boolean.
fn triggers() -> Value {
    let document = document();
    document
        .get("on")
        .or_else(|| document.get(Value::Bool(true)))
        .cloned()
        .expect("the workflow has triggers")
}

fn job(name: &str) -> Value {
    let value = document()["jobs"][name].clone();
    assert!(value.is_mapping(), "no job {name}");
    value
}

fn steps(name: &str) -> Vec<Value> {
    job(name)["steps"]
        .as_sequence()
        .unwrap_or_else(|| panic!("{name} has no steps"))
        .clone()
}

fn text(value: &Value) -> &str {
    value.as_str().expect("a string")
}

#[test]
fn the_top_level_has_read_only_permissions_and_the_concurrency_of_d17() {
    let document = document();
    assert_eq!(document["permissions"]["contents"].as_str(), Some("read"));
    assert_eq!(
        document["permissions"]
            .as_mapping()
            .map(yaml_serde::Mapping::len),
        Some(1)
    );
    let group = text(&document["concurrency"]["group"]);
    assert_eq!(
        group,
        "${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}-${{ github.event.action == 'labeled' && (github.event.label.name == 'org-e2e' && 'stack' || github.run_id) || 'ci' }}"
    );
    assert_eq!(
        text(&document["concurrency"]["cancel-in-progress"]),
        "${{ github.event_name == 'pull_request' }}"
    );
    for name in JOBS.map(|(name, _)| name) {
        assert!(
            job(name).get("concurrency").is_none(),
            "{name} has its own concurrency"
        );
    }
}

#[test]
fn the_triggers_are_the_nightly_the_weekly_the_dispatch_and_the_pull_request() {
    let triggers = triggers();
    let crons: Vec<&str> = triggers["schedule"]
        .as_sequence()
        .expect("schedule")
        .iter()
        .map(|entry| text(&entry["cron"]))
        .collect();
    assert_eq!(crons, ["17 2 * * *", HEADS_SCHEDULE]);
    let inputs = triggers["workflow_dispatch"]["inputs"]
        .as_mapping()
        .expect("inputs");
    let mut names: Vec<&str> = inputs.keys().filter_map(Value::as_str).collect();
    names.sort_unstable();
    assert_eq!(names, ["pins", "tags"]);
    let pull_request = &triggers["pull_request"];
    assert_eq!(pull_request["branches"][0].as_str(), Some("main"));
    let types: Vec<&str> = pull_request["types"]
        .as_sequence()
        .expect("types")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(types, ["opened", "synchronize", "reopened", "labeled"]);
    assert!(triggers.get("push").is_none() && triggers.get("pull_request_target").is_none());
}

/// Evaluates the one expression shape of the `run-name`: `a == 'S' && 'x' || input || 'y'`, for a given schedule and
/// `pins` input. This is the only expression the test needs, and a different shape fails loudly here.
fn leg(expression: &str, schedule: &str, pins: &str) -> String {
    let body = expression
        .trim()
        .strip_prefix("${{")
        .and_then(|rest| rest.strip_suffix("}}"))
        .expect("an expression")
        .trim();
    for alternative in body.split("||").map(str::trim) {
        let value = if let Some((condition, literal)) = alternative.split_once("&&") {
            let (_, wanted) = condition
                .split_once("==")
                .expect("a comparison with the schedule");
            assert!(condition.contains("github.event.schedule"), "{condition}");
            (schedule == wanted.trim().trim_matches('\''))
                .then(|| literal.trim().trim_matches('\'').to_owned())
        } else if alternative == "inputs.pins" {
            (!pins.is_empty()).then(|| pins.to_owned())
        } else {
            Some(alternative.trim_matches('\'').to_owned())
        };
        if let Some(value) = value {
            return value;
        }
    }
    panic!("no alternative matched in {body}");
}

fn run_name_leg_expression() -> String {
    let name = text(&document()["run-name"]).to_owned();
    let (head, expression) = name
        .split_once("${{ github.event_name }} ")
        .expect("the run name");
    assert_eq!(head, "org-e2e ");
    expression.to_owned()
}

#[test]
fn the_run_name_ends_with_the_leg_that_the_guard_matches_for_each_of_the_three_branches() {
    let expression = run_name_leg_expression();
    // The suffix that the guard looks for in `display_title`, read from the workflow and not repeated here.
    let guard_text = text(&steps("guard")[1]["run"]).to_owned();
    let suffix = guard_text
        .split("endswith(\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .expect("the guard matches a display_title suffix");
    assert_eq!(suffix, "lock");
    for (schedule, pins, want) in [
        (HEADS_SCHEDULE, "", "heads"),
        ("17 2 * * *", "", "lock"),
        ("", "heads", "heads"),
        ("", "lock", "lock"),
        ("", "", "lock"),
    ] {
        let got = leg(&expression, schedule, pins);
        assert_eq!(got, want, "schedule {schedule:?} pins {pins:?}");
        let title = format!("org-e2e schedule {got}");
        assert_eq!(title.ends_with(suffix), want == "lock", "{title}");
    }
}

#[test]
fn the_leg_of_the_guard_is_the_same_expression_as_the_run_name() {
    let guard = job("guard");
    let decide = steps("guard")
        .into_iter()
        .filter_map(|step| step["env"]["LEG"].as_str().map(str::to_owned))
        .collect::<Vec<_>>();
    assert_eq!(decide.len(), 2, "both guard steps read the leg");
    for expression in decide {
        assert_eq!(expression, run_name_leg_expression());
    }
    assert_eq!(guard["permissions"]["actions"].as_str(), Some("read"));
}

#[test]
fn the_gateway_repository_of_the_build_comes_from_the_lock_through_the_guard() {
    let guard = job("guard");
    assert_eq!(
        text(&guard["outputs"]["gateway_repository"]),
        "${{ steps.decide.outputs.gateway_repository }}"
    );
    let decide = steps("guard")
        .into_iter()
        .find(|step| step["id"].as_str() == Some("decide"))
        .expect("the decide step");
    assert!(
        text(&decide["run"]).contains("scripts/e2e-org-pins.sh --repository gateway"),
        "the repository is read from the lock"
    );
    // The lookup is its own assignment: inside the argument of `echo` its failure would not stop the step (B29).
    let script = text(&decide["run"]);
    assert!(
        script.contains("repository=\"$(scripts/e2e-org-pins.sh --repository gateway)\"\n"),
        "the lookup is assigned on its own line"
    );
    assert!(
        script
            .lines()
            .filter(|line| line.contains("e2e-org-pins.sh --repository"))
            .all(|line| !line.contains("echo")),
        "the lookup is not an argument of echo"
    );
    assert!(
        !WORKFLOW.contains("https://github.com/"),
        "no literal repository URL in the workflow"
    );
}

#[test]
fn the_guard_decision_matches_the_script_for_the_three_events() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let script = root.join("scripts/e2e-org.sh");
    for (event, leg, head, last, want) in [
        ("schedule", "lock", "a", "a", "skip"),
        ("workflow_dispatch", "lock", "a", "a", "run"),
        ("pull_request", "lock", "a", "a", "run"),
    ] {
        let output = Command::new("bash")
            .arg(&script)
            .args(["guard", event, leg, head, last])
            .output()
            .expect("the guard runs");
        assert!(output.status.success(), "{event}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains(&format!("decision={want}")),
            "{event}: {stdout}"
        );
    }
}

#[test]
fn the_five_jobs_have_the_runner_the_timeout_and_the_permissions_of_d17() {
    let document = document();
    let mut names: Vec<&str> = document["jobs"]
        .as_mapping()
        .expect("jobs")
        .keys()
        .filter_map(Value::as_str)
        .collect();
    names.sort_unstable();
    let mut wanted: Vec<&str> = JOBS.map(|(name, _)| name).to_vec();
    wanted.sort_unstable();
    assert_eq!(names, wanted);
    for (name, minutes) in JOBS {
        let job = job(name);
        assert_eq!(job["runs-on"].as_str(), Some("ubuntu-24.04"), "{name}");
        assert_eq!(job["timeout-minutes"].as_u64(), Some(minutes), "{name}");
    }
    assert!(job("harness").get("permissions").is_none());
    assert_eq!(
        job("suite")["permissions"]["actions"].as_str(),
        Some("read")
    );
    assert_eq!(
        job("suite")["permissions"]["pull-requests"].as_str(),
        Some("read")
    );
    assert_eq!(job("suite")["permissions"]["issues"].as_str(), Some("read"));
    assert_eq!(
        job("suite")["permissions"]["contents"].as_str(),
        Some("read")
    );
}

#[test]
fn every_action_is_pinned_by_a_full_sha_and_no_expression_reaches_a_run_line() {
    let document = document();
    let jobs = document["jobs"].as_mapping().expect("jobs");
    for (name, job) in jobs {
        for step in job["steps"].as_sequence().expect("steps") {
            if let Some(uses) = step.get("uses").and_then(Value::as_str) {
                let (action, sha) = uses.split_once('@').expect("a pinned action");
                assert!(
                    sha.len() == 40 && sha.chars().all(|c| c.is_ascii_hexdigit()),
                    "{name:?}: {action} is not pinned by a SHA"
                );
            }
            if let Some(run) = step.get("run").and_then(Value::as_str) {
                assert!(
                    !run.contains("${{"),
                    "{}: a run line interpolates an expression: {run}",
                    name.as_str().unwrap_or("?")
                );
            }
        }
    }
}

#[test]
fn the_conditions_start_only_what_d17_names() {
    assert_eq!(
        text(&job("harness")["if"]),
        "${{ github.event_name == 'pull_request' }}"
    );
    // A skipped required job reads as a pass, so the harness never skips on an event of the pull request, `labeled`
    // included (FR-20, review S1 of the FR/NFR gate).
    assert!(
        !text(&job("harness")["if"]).contains("labeled"),
        "the harness must run on every action of the pull request"
    );
    let guard = text(&job("guard")["if"]).to_owned();
    for part in [
        "github.event_name == 'schedule'",
        "github.event_name == 'workflow_dispatch'",
        "github.event.action == 'labeled'",
        "github.event.label.name == 'org-e2e'",
    ] {
        assert!(guard.contains(part), "{part}");
    }
    for name in ["build-gateway", "build-service", "suite"] {
        assert_eq!(
            text(&job(name)["if"]),
            "${{ needs.guard.outputs.run == 'true' }}",
            "{name}"
        );
    }
    assert_eq!(job("suite")["needs"].as_sequence().map(Vec::len), Some(3));
}

#[test]
fn the_harness_job_scopes_first_and_gates_every_later_step_on_the_scope() {
    let steps = steps("harness");
    assert_eq!(steps[0]["with"]["fetch-depth"].as_u64(), Some(0));
    assert_eq!(
        steps[0]["with"]["persist-credentials"].as_bool(),
        Some(false)
    );
    assert_eq!(steps[1]["id"].as_str(), Some("scope"));
    assert_eq!(
        text(&steps[1]["run"]),
        "scripts/e2e-org.sh scope >> \"$GITHUB_OUTPUT\""
    );
    assert!(steps[1]["env"]["BASE_SHA"].is_string() && steps[1]["env"]["HEAD_SHA"].is_string());
    for step in &steps[2..] {
        assert_eq!(
            text(&step["if"]),
            "${{ steps.scope.outputs.relevant == 'true' }}"
        );
    }
    assert_eq!(
        steps.last().expect("a step")["run"].as_str(),
        Some("scripts/e2e-org.sh check")
    );
}

#[test]
fn the_build_jobs_write_the_cache_on_main_only_and_upload_one_day_artifacts() {
    for (name, scope, context) in [
        ("build-gateway", "org-gateway", None),
        ("build-service", "prod-image", Some(".")),
    ] {
        let build = steps(name)
            .into_iter()
            .find(|step| {
                step["uses"]
                    .as_str()
                    .is_some_and(|uses| uses.starts_with("docker/build-push-action@"))
            })
            .expect("a build step");
        let with = &build["with"];
        assert_eq!(with["target"].as_str(), Some("prod"), "{name}");
        assert_eq!(text(&with["cache-from"]), format!("type=gha,scope={scope}"));
        assert_eq!(
            text(&with["cache-to"]),
            format!(
                "${{{{ github.ref == 'refs/heads/main' && 'type=gha,scope={scope},mode=max' || '' }}}}"
            )
        );
        assert!(
            text(&with["outputs"]).starts_with("type=docker,dest="),
            "{name}"
        );
        match context {
            Some(context) => assert_eq!(with["context"].as_str(), Some(context)),
            None => assert_eq!(
                text(&with["context"]),
                "${{ needs.guard.outputs.gateway_repository }}#${{ needs.guard.outputs.gateway_commit }}"
            ),
        }
        let upload = steps(name)
            .into_iter()
            .find(|step| {
                step["uses"]
                    .as_str()
                    .is_some_and(|uses| uses.starts_with("actions/upload-artifact@"))
            })
            .expect("an upload");
        assert_eq!(upload["with"]["retention-days"].as_u64(), Some(1), "{name}");
        let script = text(
            &steps(name)
                .iter()
                .map(|step| step["run"].clone())
                .find(Value::is_string)
                .unwrap_or(Value::String(String::new())),
        )
        .to_owned();
        assert!(!script.contains("e2e-org"), "{name} calls the entry script");
    }
}

#[test]
fn the_docker_hub_login_is_conditional_on_the_secret_in_every_job_that_pulls() {
    for name in ["build-gateway", "build-service", "suite"] {
        assert_eq!(
            text(&job(name)["env"]["HAS_DOCKERHUB"]),
            "${{ secrets.DOCKERHUB_TOKEN != '' }}",
            "{name}"
        );
        // The token itself is in no job environment: only the login step receives it, through `with`.
        assert!(job(name)["env"]["DOCKERHUB_TOKEN"].is_null(), "{name}");
        let login = steps(name)
            .into_iter()
            .find(|step| {
                step["uses"]
                    .as_str()
                    .is_some_and(|uses| uses.starts_with("docker/login-action@"))
            })
            .unwrap_or_else(|| panic!("{name} has no login"));
        assert_eq!(text(&login["if"]), "${{ env.HAS_DOCKERHUB == 'true' }}");
        assert_eq!(
            text(&login["with"]["password"]),
            "${{ secrets.DOCKERHUB_TOKEN }}",
            "{name}"
        );
    }
}

#[test]
fn the_suite_runs_prebuilt_with_the_loaded_images_and_uploads_an_allowlist() {
    let steps = steps("suite");
    let run = steps
        .iter()
        .find(|step| step["id"].as_str() == Some("run"))
        .expect("the run step");
    assert_eq!(text(&run["run"]), "scripts/e2e-org.sh run");
    let env = &run["env"];
    assert_eq!(env["ORG_E2E_PREBUILT"].as_str(), Some("1"));
    assert_eq!(
        env["ORG_E2E_SERVICE_IMAGE"].as_str(),
        Some("notification-org-e2e:ci")
    );
    assert_eq!(
        env["ORG_E2E_GATEWAY_IMAGE"].as_str(),
        Some("org-gateway:ci")
    );
    assert_eq!(
        text(&env["ORG_E2E_GATEWAY_COMMIT"]),
        "${{ needs.guard.outputs.gateway_commit }}"
    );
    assert_eq!(text(&env["GH_TOKEN"]), "${{ github.token }}");
    // The tags that the build jobs apply are the names the suite loads.
    for (name, tag) in [
        ("build-gateway", "org-gateway:ci"),
        ("build-service", "notification-org-e2e:ci"),
    ] {
        let build = self::steps(name)
            .into_iter()
            .find(|step| {
                step["uses"]
                    .as_str()
                    .is_some_and(|uses| uses.starts_with("docker/build-push-action@"))
            })
            .expect("a build step");
        assert_eq!(build["with"]["tags"].as_str(), Some(tag));
    }
    let stage = steps
        .iter()
        .find(|step| step["id"].as_str() == Some("stage"))
        .expect("the staging step");
    let script = text(&stage["run"]);
    for allowed in ["report.json", "report.md", "logs"] {
        assert!(script.contains(allowed), "{allowed}");
    }
    for forbidden in [
        "kafka-tls",
        "kafka-ca",
        "kafka-password",
        "cp -R \"${run_dir}\"",
    ] {
        assert!(!script.contains(forbidden), "{forbidden}");
    }
    let upload = steps.last().expect("the last step");
    assert_eq!(text(&upload["if"]), "${{ always() }}");
    assert_eq!(upload["with"]["retention-days"].as_u64(), Some(14));
    assert_eq!(
        text(&upload["with"]["path"]),
        "${{ steps.stage.outputs.dir }}"
    );
}

#[test]
fn every_step_that_calls_gh_through_the_script_gets_the_token_of_the_job() {
    for (name, id) in [("guard", "last"), ("guard", "decide"), ("suite", "run")] {
        let step = steps(name)
            .into_iter()
            .find(|step| step["id"].as_str() == Some(id))
            .unwrap_or_else(|| panic!("{name} has no step {id}"));
        assert_eq!(
            text(&step["env"]["GH_TOKEN"]),
            "${{ github.token }}",
            "{name} {id}"
        );
    }
    // The token is the one of the job and reads only what the report and the guard ask for.
    let permissions = |name: &str| -> Vec<String> {
        let mut keys: Vec<String> = job(name)["permissions"]
            .as_mapping()
            .expect("permissions")
            .iter()
            .map(|(key, value)| {
                format!(
                    "{}:{}",
                    key.as_str().unwrap_or("?"),
                    value.as_str().unwrap_or("?")
                )
            })
            .collect();
        keys.sort();
        keys
    };
    assert_eq!(permissions("guard"), ["actions:read", "contents:read"]);
    assert_eq!(
        permissions("suite"),
        [
            "actions:read",
            "contents:read",
            "issues:read",
            "pull-requests:read"
        ]
    );
}
