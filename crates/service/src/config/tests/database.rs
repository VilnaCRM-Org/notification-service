//! The database variables of `serve` and `migrate`: the URL, the pool bounds, the timeouts and the
//! wait of `migrate`, each at both sides of its range, and never an echoed value.

use rstest::rstest;

use super::*;

fn with_database(mutate: impl FnOnce(&mut DatabaseArgs)) -> ServeArgs {
    let mut args = valid();
    mutate(&mut args.database);
    args
}

fn migrate_args() -> MigrateArgs {
    MigrateArgs {
        database: DatabaseArgs {
            url: some("postgres://app:secret@db:5432/app"),
            ..DatabaseArgs::default()
        },
        wait_timeout: None,
        action: None,
    }
}

#[rstest]
#[case("postgres://app:secret@db:5432/app")]
#[case("postgresql://app@localhost/app")]
#[case("postgres://app:secret@db/app?sslmode=require")]
fn the_database_url_accepts_the_postgres_schemes(#[case] raw: &str) {
    let args = with_database(|database| database.url = some(raw));

    assert_eq!(Config::from_args(args).unwrap().database.unwrap().url, raw);
}

#[rstest]
#[case(None)]
#[case(Some(""))]
#[case(Some("   "))]
fn an_unset_or_blank_database_url_disables_the_history(#[case] raw: Option<&str>) {
    let args = with_database(|database| database.url = raw.map(str::to_owned));

    assert!(Config::from_args(args).unwrap().database.is_none());
}

#[test]
fn the_other_database_variables_are_checked_while_the_history_is_disabled() {
    let args = with_database(|database| {
        database.url = None;
        database.max_connections = some("0");
    });

    assert_eq!(variables(args), ["DATABASE_MAX_CONNECTIONS"]);
}

#[test]
fn migrate_needs_a_database_url() {
    for raw in [None, some(""), some("  ")] {
        let args = MigrateArgs {
            database: DatabaseArgs {
                url: raw.clone(),
                ..DatabaseArgs::default()
            },
            ..migrate_args()
        };

        let errors = MigrateSettings::from_args(&args).unwrap_err();

        let reason = if raw.is_none() {
            "is required"
        } else {
            "must not be empty"
        };
        assert_eq!(
            errors.problems(),
            [ConfigProblem {
                variable: "DATABASE_URL",
                reason: reason.to_owned()
            }]
        );
    }
}

#[rstest]
#[case("mysql://app:hunter2@db/app")]
#[case("http://app:hunter2@db/app")]
#[case("hunter2")]
#[case("postgres://app:hunter2@db:notaport/app")]
#[case("postgres://hunter2@db:99999999/app")]
fn a_database_url_that_is_not_a_postgres_url_is_refused_without_echoing_it(#[case] raw: &str) {
    let args = with_database(|database| database.url = some(raw));

    let problems = problems(args);

    assert_eq!(
        problems,
        [(
            "DATABASE_URL",
            "must be a postgres:// or postgresql:// URL".to_owned()
        )]
    );
}

#[rstest]
#[case("1", 1)]
#[case("10", 10)]
#[case("100", 100)]
fn the_pool_size_accepts_its_bounds(#[case] raw: &str, #[case] expected: u32) {
    let args = with_database(|database| database.max_connections = some(raw));

    assert_eq!(
        Config::from_args(args)
            .unwrap()
            .database
            .unwrap()
            .max_connections,
        expected
    );
}

#[rstest]
#[case("0")]
#[case("101")]
#[case("-1")]
#[case("many")]
#[case("")]
fn the_pool_size_rejects_the_rest(#[case] raw: &str) {
    let args = with_database(|database| database.max_connections = some(raw));

    assert_eq!(
        problems(args),
        [(
            "DATABASE_MAX_CONNECTIONS",
            "must be an integer from 1 to 100".to_owned()
        )]
    );
}

#[rstest]
#[case("500ms", Duration::from_millis(500))]
#[case("30s", Duration::from_secs(30))]
#[case("0", Duration::ZERO)]
fn the_acquire_timeout_reads_as_a_duration(#[case] raw: &str, #[case] expected: Duration) {
    let args = with_database(|database| database.acquire_timeout = some(raw));

    assert_eq!(
        Config::from_args(args)
            .unwrap()
            .database
            .unwrap()
            .acquire_timeout,
        expected
    );
}

#[rstest]
#[case("soon")]
#[case("-2s")]
#[case("1d")]
fn the_acquire_timeout_rejects_what_is_not_a_duration(#[case] raw: &str) {
    let args = with_database(|database| database.acquire_timeout = some(raw));

    assert_eq!(
        problems(args),
        [(
            "DATABASE_ACQUIRE_TIMEOUT",
            "must be a duration such as 500ms, 2s or 1m".to_owned()
        )]
    );
}

#[rstest]
#[case("1ms", MIN_STATEMENT_TIMEOUT)]
#[case("5s", Duration::from_secs(5))]
#[case("576h", MAX_STATEMENT_TIMEOUT)]
fn the_statement_timeout_accepts_both_ends_of_its_range(
    #[case] raw: &str,
    #[case] expected: Duration,
) {
    let args = with_database(|database| database.statement_timeout = some(raw));

    assert_eq!(
        Config::from_args(args)
            .unwrap()
            .database
            .unwrap()
            .statement_timeout,
        expected
    );
}

#[rstest]
#[case("0")]
#[case("999us")]
#[case("577h")]
#[case("soon")]
fn the_statement_timeout_rejects_the_rest(#[case] raw: &str) {
    let args = with_database(|database| database.statement_timeout = some(raw));

    let reason = if raw == "soon" {
        "must be a duration such as 500ms, 2s or 1m"
    } else {
        "must be a duration from 1ms to 24d"
    };
    assert_eq!(
        problems(args),
        [("DATABASE_STATEMENT_TIMEOUT", reason.to_owned())]
    );
}

#[test]
fn the_database_problems_come_after_the_server_and_before_the_limits() {
    let args = ServeArgs {
        app_port: some("x"),
        health_probe_timeout: some("x"),
        database: DatabaseArgs {
            url: some("x"),
            max_connections: some("0"),
            acquire_timeout: some("x"),
            statement_timeout: some("0"),
        },
        ..valid()
    };

    assert_eq!(
        variables(args),
        [
            "APP_PORT",
            "DATABASE_URL",
            "DATABASE_MAX_CONNECTIONS",
            "DATABASE_ACQUIRE_TIMEOUT",
            "DATABASE_STATEMENT_TIMEOUT",
            "HEALTH_PROBE_TIMEOUT",
        ]
    );
}

#[test]
fn migrate_settings_default_to_the_documented_values() {
    let settings = MigrateSettings::from_args(&migrate_args()).unwrap();

    assert_eq!(settings.database.url, "postgres://app:secret@db:5432/app");
    assert_eq!(settings.database.max_connections, 10);
    assert_eq!(settings.database.acquire_timeout, Duration::from_secs(2));
    assert_eq!(settings.database.statement_timeout, Duration::from_secs(5));
    assert_eq!(settings.wait_timeout, Duration::from_secs(30));
}

#[test]
fn migrate_settings_take_every_variable() {
    let args = MigrateArgs {
        database: DatabaseArgs {
            url: some("postgres://u@h/d"),
            max_connections: some("3"),
            acquire_timeout: some("1s"),
            statement_timeout: some("7s"),
        },
        wait_timeout: some("45s"),
        action: None,
    };

    let settings = MigrateSettings::from_args(&args).unwrap();

    assert_eq!(settings.database.url, "postgres://u@h/d");
    assert_eq!(settings.database.max_connections, 3);
    assert_eq!(settings.database.acquire_timeout, Duration::from_secs(1));
    assert_eq!(settings.database.statement_timeout, Duration::from_secs(7));
    assert_eq!(settings.wait_timeout, Duration::from_secs(45));
}

#[test]
fn migrate_settings_report_every_problem_in_the_order_of_the_variables() {
    let args = MigrateArgs {
        database: DatabaseArgs {
            url: None,
            max_connections: some("0"),
            acquire_timeout: some("x"),
            statement_timeout: some("0"),
        },
        wait_timeout: some("x"),
        action: None,
    };

    let errors = MigrateSettings::from_args(&args).unwrap_err();

    assert_eq!(
        errors
            .problems()
            .iter()
            .map(|problem| problem.variable)
            .collect::<Vec<_>>(),
        [
            "DATABASE_URL",
            "DATABASE_MAX_CONNECTIONS",
            "DATABASE_ACQUIRE_TIMEOUT",
            "DATABASE_STATEMENT_TIMEOUT",
            "--wait-timeout",
        ]
    );
}

#[test]
fn an_unparsable_wait_timeout_names_its_variable_and_not_its_value() {
    let args = MigrateArgs {
        wait_timeout: some("soon"),
        ..migrate_args()
    };

    let errors = MigrateSettings::from_args(&args).unwrap_err();

    assert_eq!(
        errors.problems(),
        [ConfigProblem {
            variable: "--wait-timeout",
            reason: "must be a duration such as 500ms, 2s or 1m".to_owned(),
        }]
    );
}
