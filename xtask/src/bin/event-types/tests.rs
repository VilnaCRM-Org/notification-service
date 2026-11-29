//! Unit tests of the registry rules and of the command.

use std::fs;
use std::process::ExitCode;

use super::registry::{self, Scope};
use super::run;

const VALID: &str = "\
version: 1
types:
  - name: crm.broadcast
    owner: core-service
    scope: none
    description: A message for every subscriber
    data:
      type: object
      additionalProperties: false
  - name: user.created
    owner: user-service
    scope: user
    description: A user | account was created
    data:
      type: object
      additionalProperties: true
";

fn valid() -> registry::Registry {
    registry::parse(VALID).unwrap()
}

#[test]
fn a_valid_registry_has_no_problem_and_generates_sorted_output() {
    let registry = valid();
    assert_eq!(registry::check(&registry), Vec::<String>::new());
    assert_eq!(
        registry::event_types_value(&registry),
        "crm.broadcast,user.created"
    );
    assert_eq!(
        registry.types.first().map(|entry| entry.scope),
        Some(Scope::None)
    );
    let table = registry::table(&registry);
    assert!(table.starts_with("| Type | Owner | Scope | Meaning |\n| --- | --- | --- | --- |\n"));
    assert!(
        table.contains(
            "| `user.created` | `user-service` | user | A user \\| account was created |\n"
        )
    );
}

#[test]
fn type_names_follow_the_service_rule() {
    for good in [
        "a",
        "user.created",
        "order-paid",
        "crm.customer.v2",
        "a1.b_2",
        "x9",
    ] {
        assert!(registry::is_type_name(good), "{good}");
    }
    let long = "a".repeat(129);
    for bad in [
        "",
        "1a",
        "A",
        "a..b",
        "a.",
        ".a",
        "a b",
        "a-",
        "a__b",
        "a.-b",
        "é",
        long.as_str(),
    ] {
        assert!(!registry::is_type_name(bad), "{bad}");
    }
    assert!(registry::is_type_name(&"a".repeat(128)));
}

#[test]
fn every_rule_of_the_registry_reports_a_problem() {
    let broken = "\
version: 2
types:
  - name: Bad
    owner: Core_Service
    scope: both
    description: ' '
    data: []
  - name: dup
    owner: core-service
    scope: project
    description: ok
    data: {type: string}
  - name: dup
    owner: core-service
    scope: project
    description: ok
    data: {type: object, additionalProperties: true}
";
    let problems = registry::check(&registry::parse(broken).unwrap()).join("\n");
    for expected in [
        "version is 2",
        "`Bad` is not an event type name",
        "owner `Core_Service`",
        "description is empty",
        "not a JSON Schema object",
        "must have `type: object`",
        "must say `additionalProperties`",
        "`dup` is listed more than once",
    ] {
        assert!(problems.contains(expected), "{expected} in {problems}");
    }
}

#[test]
fn an_empty_or_oversized_registry_is_refused() {
    let empty = registry::parse("version: 1\ntypes: []\n").unwrap();
    assert_eq!(registry::check(&empty), ["the registry lists no type"]);
    let rows: Vec<String> = (0..1_001)
        .map(|index| {
            format!("  - {{name: t{index}, owner: svc, scope: none, description: d, data: {{type: object, additionalProperties: true}}}}")
        })
        .collect();
    let big = format!("version: 1\ntypes:\n{}\n", rows.join("\n"));
    let problems = registry::check(&registry::parse(&big).unwrap());
    assert!(problems.iter().any(|p| p.contains("more than 1000")));
}

#[test]
fn owners_are_lowercase_words_joined_by_single_hyphens() {
    let owner_problems = |owner: &str| {
        registry::check(
            &registry::parse(&VALID.replace("owner: core-service", &format!("owner: {owner}")))
                .unwrap(),
        )
        .into_iter()
        .filter(|problem| problem.contains("is not a service name"))
        .count()
    };
    for good in ["core-service", "svc", "a1", "user-service-2"] {
        assert_eq!(owner_problems(good), 0, "{good}");
    }
    for bad in [
        "core_Service",
        "9svc",
        "core--service",
        "a_b",
        "-core",
        "core-",
        "Core",
    ] {
        assert_eq!(owner_problems(bad), 1, "{bad}");
    }
}

#[test]
fn a_registry_with_exactly_the_most_types_is_accepted() {
    let rows = |count: usize| -> String {
        let rows: Vec<String> = (0..count)
            .map(|index| {
                format!("  - {{name: t{index}, owner: svc, scope: none, description: d, data: {{type: object, additionalProperties: true}}}}")
            })
            .collect();
        format!("version: 1\ntypes:\n{}\n", rows.join("\n"))
    };
    let at_the_limit = registry::check(&registry::parse(&rows(1_000)).unwrap());
    assert_eq!(at_the_limit, Vec::<String>::new());
    let over = registry::check(&registry::parse(&rows(1_001)).unwrap());
    assert_eq!(over, ["more than 1000 types"]);
}

#[test]
fn unknown_members_and_scopes_do_not_parse() {
    assert!(registry::parse("version: 1\ntypes: []\nextra: 1\n").is_err());
    assert!(registry::parse(&VALID.replace("scope: none", "scope: team")).is_err());
}

#[test]
fn markers_delimit_the_table() {
    let document = format!(
        "intro\n{}\n\n| a |\n\n{}\noutro",
        registry::TABLE_START,
        registry::TABLE_END
    );
    assert_eq!(registry::between_markers(&document), Some("| a |"));
    assert_eq!(registry::between_markers("no markers"), None);
    assert_eq!(registry::between_markers(registry::TABLE_START), None);
}

#[test]
fn configured_event_types_must_be_registered() {
    let registry = valid();
    let text = "\
EVENT_TYPES=crm.broadcast, other.type
export EVENT_TYPES=\"user.created,other.type\"
  - EVENT_TYPES=third
EVENT_TYPES: fourth
EVENT_TYPES=${FROM_OUTSIDE}
EVENT_TYPES_OTHER=ignored
OTHER=EVENT_TYPES=x
";
    assert_eq!(
        registry::unregistered(&registry, text),
        ["other.type", "third", "fourth"]
    );
    assert_eq!(
        registry::unregistered(&registry, "EVENT_TYPES=\n"),
        Vec::<String>::new()
    );
}

fn command(args: &[&str]) -> (ExitCode, String, String) {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(
        std::iter::once("event-types").chain(args.iter().copied()),
        &mut out,
        &mut err,
    );
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

#[test]
fn the_command_checks_prints_and_reports() {
    let dir = std::env::temp_dir().join(format!("event-types-test-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let registry_path = dir.join("event-types.yaml");
    let contract_path = dir.join("contract.md");
    let config_path = dir.join("env");
    fs::write(&registry_path, VALID).unwrap();
    let table = registry::table(&valid());
    fs::write(
        &contract_path,
        format!(
            "{}\n{}{}\n",
            registry::TABLE_START,
            table,
            registry::TABLE_END
        ),
    )
    .unwrap();
    fs::write(&config_path, "EVENT_TYPES=user.created\n").unwrap();
    let registry_arg = registry_path.to_str().unwrap();
    let contract_arg = contract_path.to_str().unwrap();
    let config_arg = config_path.to_str().unwrap();

    let ok = [
        "check",
        "--registry",
        registry_arg,
        "--contract",
        contract_arg,
        "--config-file",
        config_arg,
    ];
    let (code, out, _) = command(&ok);
    assert_eq!(code, ExitCode::SUCCESS);
    assert!(out.contains("event type registry valid: 2 type(s)"));

    let (code, out, _) = command(&["value", "--registry", registry_arg]);
    assert_eq!(
        (code, out.as_str()),
        (ExitCode::SUCCESS, "crm.broadcast,user.created\n")
    );
    let (code, out, _) = command(&["table", "--registry", registry_arg]);
    assert_eq!(code, ExitCode::SUCCESS);
    assert!(out.starts_with("| Type |"));

    fs::write(&config_path, "EVENT_TYPES=nope\n").unwrap();
    let (code, out, _) = command(&ok);
    assert_eq!(code, ExitCode::FAILURE);
    assert!(out.contains("error:") && out.contains("`nope`"));

    fs::write(
        &contract_path,
        format!(
            "{}\nstale\n{}\n",
            registry::TABLE_START,
            registry::TABLE_END
        ),
    )
    .unwrap();
    let (code, out, _) = command(&[
        "check",
        "--registry",
        registry_arg,
        "--contract",
        contract_arg,
    ]);
    assert_eq!(code, ExitCode::FAILURE);
    assert!(out.contains("differs from the registry"));

    fs::write(&contract_path, "no markers").unwrap();
    let (code, out, _) = command(&[
        "check",
        "--registry",
        registry_arg,
        "--contract",
        contract_arg,
    ]);
    assert_eq!(code, ExitCode::FAILURE);
    assert!(out.contains("lacks the markers"));

    fs::write(&registry_path, VALID.replace("scope: none", "scope: team")).unwrap();
    let (code, out, err) = command(&[
        "check",
        "--registry",
        registry_arg,
        "--contract",
        contract_arg,
    ]);
    assert_eq!(code, ExitCode::FAILURE);
    assert!(out.starts_with("error: event-types.yaml is not valid") && out.contains("team"));
    assert_eq!(err, "");

    let missing = dir.join("missing");
    let (code, _, err) = command(&["value", "--registry", missing.to_str().unwrap()]);
    assert_eq!(code, ExitCode::from(2));
    assert!(err.contains("could not run: cannot read"));
    let (code, _, err) = command(&["check", "--registry", missing.to_str().unwrap()]);
    assert_eq!(code, ExitCode::from(2));
    assert!(err.contains("could not run: cannot read"));
    fs::write(&registry_path, "not: [valid").unwrap();
    let (code, _, err) = command(&["value", "--registry", registry_arg]);
    assert_eq!(code, ExitCode::from(2));
    assert!(err.contains("is not valid"));

    let (code, _, err) = command(&["bogus"]);
    assert_eq!(code, ExitCode::from(2));
    assert!(err.contains("bogus"));
    let (code, out, _) = command(&["--help"]);
    assert_eq!(code, ExitCode::SUCCESS);
    assert!(out.contains("Validate the registry"));
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn every_scope_is_written_by_its_registry_name_in_the_table() {
    let registry = registry::parse(
        "\
version: 1
types:
  - {name: a.none, owner: svc, scope: none, description: d, data: {type: object, additionalProperties: true}}
  - {name: b.user, owner: svc, scope: user, description: d, data: {type: object, additionalProperties: true}}
  - {name: c.project, owner: svc, scope: project, description: d, data: {type: object, additionalProperties: true}}
  - {name: d.both, owner: svc, scope: both, description: d, data: {type: object, additionalProperties: true}}
",
    )
    .unwrap();
    let table = registry::table(&registry);
    for row in [
        "| `a.none` | `svc` | none | d |",
        "| `b.user` | `svc` | user | d |",
        "| `c.project` | `svc` | project | d |",
        "| `d.both` | `svc` | both | d |",
    ] {
        assert!(table.contains(row), "{row} in {table}");
    }
}

/// A writer that refuses every write, like a closed pipe.
struct Closed;

impl std::io::Write for Closed {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn output_that_cannot_be_written_is_a_could_not_run_status() {
    let dir = std::env::temp_dir().join(format!("event-types-closed-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let registry_path = dir.join("event-types.yaml");
    fs::write(&registry_path, VALID).unwrap();
    let mut err = Vec::new();
    let code = run(
        [
            "event-types",
            "value",
            "--registry",
            registry_path.to_str().unwrap(),
        ],
        &mut Closed,
        &mut err,
    );
    assert_eq!(code, ExitCode::from(2));
    let code = run(["event-types", "bogus"], &mut Vec::new(), &mut Closed);
    assert_eq!(code, ExitCode::from(2));
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn main_reads_the_process_arguments_and_refuses_those_of_the_test_harness() {
    // The test harness passes its own arguments (a test name, `--exact`, or none), which name no
    // command of this tool: `main` reports a usage error with the could-not-run status.
    assert_eq!(super::main(), ExitCode::from(2));
}
