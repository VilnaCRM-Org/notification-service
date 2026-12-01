//! `service migrate` and `service migrate revert` against a database of its own.

use std::fs::File;
use std::process::{ExitCode, Stdio};
use std::time::Duration;

use service::cli::{DatabaseArgs, MigrateAction, MigrateArgs};
use service::command::migrate;
use sqlx::PgPool;
use sqlx::SqlSafeStr as _;
use sqlx::migrate::{Migration, MigrationType, Migrator};
use tokio::time::Instant;

use crate::support::{DEAD_DATABASE_URL, Scratch, database_url, silent_listener, stderr, stdout};

const TABLE_EXISTS: &str = "SELECT to_regclass('migrate_probe') IS NOT NULL";
const HISTORY_TABLE_EXISTS: &str = "SELECT to_regclass('notifications') IS NOT NULL";
const VERSION: i64 = 20_261_201_000_000;
/// What a process start and the output handling may add to a wait that is bounded by its timeout.
const MARGIN: Duration = Duration::from_millis(700);

/// A migrator with one reversible migration of its own, so that the tests of the command do not
/// depend on the migrations the binary embeds.
fn probe_migrator() -> Migrator {
    let migration = |migration_type, sql: &'static str| {
        Migration::new(
            VERSION,
            "create the migrate probe".into(),
            migration_type,
            sql.into_sql_str(),
            false,
        )
    };
    Migrator::with_migrations(vec![
        migration(
            MigrationType::ReversibleUp,
            "CREATE TABLE migrate_probe (id INT PRIMARY KEY)",
        ),
        migration(MigrationType::ReversibleDown, "DROP TABLE migrate_probe"),
    ])
}

async fn exists(pool: &PgPool, query: &'static str) -> bool {
    sqlx::query_scalar(query).fetch_one(pool).await.unwrap()
}

/// What `run_with` reported: its status, its standard output and its standard error.
struct Report {
    status: ExitCode,
    stdout: String,
    stderr: String,
}

/// Runs `service migrate [revert]` in this process against the database at `url`, with the
/// migrations of `probe_migrator`, on a thread of its own because the command drives a runtime.
async fn migrate_in_process(url: &str, action: Option<MigrateAction>) -> Report {
    let args = MigrateArgs {
        database: DatabaseArgs {
            url: Some(url.to_owned()),
            ..DatabaseArgs::default()
        },
        wait_timeout: None,
        action,
    };
    tokio::task::spawn_blocking(move || {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let status = migrate::run_with(&probe_migrator(), &args, &mut out, &mut err);
        Report {
            status,
            stdout: String::from_utf8(out).unwrap(),
            stderr: String::from_utf8(err).unwrap(),
        }
    })
    .await
    .unwrap()
}

fn succeeded(status: ExitCode) -> bool {
    format!("{status:?}") == format!("{:?}", ExitCode::SUCCESS)
}

#[sqlx::test(migrations = false)]
async fn migrate_applies_once_and_changes_nothing_the_second_time(pool: PgPool) {
    let url = database_url(&pool).await;

    let first = migrate_in_process(&url, None).await;
    let table_after_first = exists(&pool, TABLE_EXISTS).await;
    let second = migrate_in_process(&url, None).await;

    assert!(succeeded(first.status));
    assert_eq!(first.stdout, "applied 1 migration(s)\n");
    assert_eq!(first.stderr, "");
    assert!(table_after_first);
    assert!(succeeded(second.status));
    assert_eq!(second.stdout, "applied 0 migration(s)\n");
    assert_eq!(second.stderr, "");
    assert!(exists(&pool, TABLE_EXISTS).await);
}

#[sqlx::test(migrations = false)]
async fn revert_removes_the_table_and_migrate_creates_it_again(pool: PgPool) {
    let url = database_url(&pool).await;
    assert!(succeeded(migrate_in_process(&url, None).await.status));

    let first = migrate_in_process(&url, Some(MigrateAction::Revert)).await;
    let table_after_first = exists(&pool, TABLE_EXISTS).await;
    let second = migrate_in_process(&url, Some(MigrateAction::Revert)).await;
    let again = migrate_in_process(&url, None).await;

    assert!(succeeded(first.status));
    assert_eq!(first.stdout, format!("reverted {VERSION}\n"));
    assert_eq!(first.stderr, "");
    assert!(!table_after_first);
    assert!(succeeded(second.status));
    assert_eq!(second.stdout, "nothing to revert\n");
    assert!(succeeded(again.status));
    assert_eq!(again.stdout, "applied 1 migration(s)\n");
    assert!(exists(&pool, TABLE_EXISTS).await);
}

#[sqlx::test(migrations = false)]
async fn revert_on_a_database_that_was_never_migrated_has_nothing_to_revert(pool: PgPool) {
    let url = database_url(&pool).await;

    let report = migrate_in_process(&url, Some(MigrateAction::Revert)).await;

    assert!(succeeded(report.status));
    assert_eq!(report.stdout, "nothing to revert\n");
    assert!(!exists(&pool, TABLE_EXISTS).await);
}

#[sqlx::test(migrations = false)]
async fn the_binary_applies_its_embedded_migrations_and_reverts_them_one_by_one(pool: PgPool) {
    let url = database_url(&pool).await;
    let scratch = Scratch::new();
    let variables = [("DATABASE_URL", url.as_str())];

    let apply = scratch.run(&["migrate"], &variables);
    let history_table = exists(&pool, HISTORY_TABLE_EXISTS).await;
    let again = scratch.run(&["migrate"], &variables);
    let revert = scratch.run(&["migrate", "revert"], &variables);
    let history_table_after_revert = exists(&pool, HISTORY_TABLE_EXISTS).await;
    let nothing = scratch.run(&["migrate", "revert"], &variables);

    assert!(apply.status.success());
    assert_eq!(stdout(&apply), "applied 1 migration(s)\n");
    assert_eq!(stderr(&apply), "");
    assert!(history_table);
    assert_eq!(stdout(&again), "applied 0 migration(s)\n");
    assert!(revert.status.success());
    assert_eq!(stdout(&revert), "reverted 20261201120000\n");
    assert_eq!(stderr(&revert), "");
    assert!(!history_table_after_revert);
    assert_eq!(stdout(&nothing), "nothing to revert\n");
}

#[test]
fn an_unreachable_database_is_retried_once_per_second_and_then_fails() {
    let scratch = Scratch::new();
    let started = Instant::now();

    let output = scratch.run(
        &["migrate", "--wait-timeout", "2s"],
        &[("DATABASE_URL", DEAD_DATABASE_URL)],
    );

    let elapsed = started.elapsed();
    let log = stderr(&output);
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(stdout(&output), "");
    assert_eq!(lines.len(), 3, "{log}");
    assert!(
        lines[0].starts_with("waiting for database (attempt 1): "),
        "{log}"
    );
    assert!(
        lines[1].starts_with("waiting for database (attempt 2): "),
        "{log}"
    );
    assert!(lines[2].starts_with("error: "), "{log}");
    assert!(
        !log.contains("unused"),
        "the password is not printed: {log}"
    );
    assert!(elapsed >= Duration::from_secs(1), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(2) + MARGIN, "{elapsed:?}");
}

#[test]
fn a_wait_shorter_than_a_second_still_makes_one_attempt() {
    let output = Scratch::new().run(
        &["migrate", "--wait-timeout", "100ms", "revert"],
        &[("DATABASE_URL", DEAD_DATABASE_URL)],
    );

    let log = stderr(&output);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(log.lines().count(), 2, "{log}");
    assert!(
        log.starts_with("waiting for database (attempt 1): "),
        "{log}"
    );
}

#[test]
fn a_database_that_accepts_but_never_answers_is_a_failed_attempt_after_the_acquire_timeout() {
    let (log, status, _elapsed) = migrate_against_a_silent_database("1s", "300ms");

    assert_eq!(status, Some(1));
    assert_eq!(log.lines().count(), 2, "{log}");
    assert!(
        log.starts_with("waiting for database (attempt 1): "),
        "{log}"
    );
    assert!(
        log.contains("the connection attempt timed out\nerror: "),
        "{log}"
    );
}

/// Runs `service migrate` against a listener that never answers, and returns the log, the status
/// and the time the whole command took.
fn migrate_against_a_silent_database(wait: &str, acquire: &str) -> (String, Option<i32>, Duration) {
    let listener = silent_listener();
    let url = format!(
        "postgres://app:unused@127.0.0.1:{}/app",
        listener.local_addr().unwrap().port()
    );
    let started = Instant::now();

    let output = Scratch::new().run(
        &["migrate", "--wait-timeout", wait],
        &[
            ("DATABASE_URL", &url),
            ("DATABASE_ACQUIRE_TIMEOUT", acquire),
        ],
    );

    (stderr(&output), output.status.code(), started.elapsed())
}

#[test]
fn an_attempt_is_cut_at_the_time_left_of_the_wait() {
    // An attempt that is not cut would last the whole acquire timeout of 10 s, far past the bound.
    let (log, status, elapsed) = migrate_against_a_silent_database("1500ms", "10s");

    assert_eq!(status, Some(1));
    assert_eq!(log.lines().count(), 2, "{log}");
    assert!(
        log.starts_with("waiting for database (attempt 1): "),
        "{log}"
    );
    assert!(elapsed >= Duration::from_millis(1500), "{elapsed:?}");
    assert!(
        elapsed < Duration::from_millis(1500) + MARGIN,
        "the attempt ran past the timeout: {elapsed:?}"
    );
}

#[test]
fn the_whole_wait_ends_within_the_timeout_and_no_attempt_starts_after_it() {
    let (log, status, elapsed) = migrate_against_a_silent_database("2500ms", "2s");

    assert_eq!(status, Some(1));
    assert_eq!(log.lines().count(), 2, "{log}");
    assert!(log.contains("timed out\nerror: "), "{log}");
    assert!(elapsed >= Duration::from_millis(2500), "{elapsed:?}");
    assert!(
        elapsed < Duration::from_millis(2500) + MARGIN,
        "the wait ran past the timeout: {elapsed:?}"
    );
}

#[test]
fn a_silent_database_is_attempted_again_while_time_is_left() {
    let (log, status, elapsed) = migrate_against_a_silent_database("3s", "1s");

    assert_eq!(status, Some(1));
    assert_eq!(log.lines().count(), 3, "{log}");
    assert!(log.contains("(attempt 2): "), "{log}");
    assert!(log.contains("timed out\nerror: "), "{log}");
    assert!(
        elapsed < Duration::from_secs(3) + MARGIN,
        "the wait ran past the timeout: {elapsed:?}"
    );
}

#[test]
fn a_missing_database_url_is_named_and_rejected() {
    let output = Scratch::new().run(&["migrate"], &[]);

    assert_eq!(output.status.code(), Some(2));
    assert_eq!(stdout(&output), "");
    assert_eq!(stderr(&output), "DATABASE_URL: is required\n");
}

#[test]
fn an_invalid_wait_timeout_is_named_and_rejected() {
    let output = Scratch::new().run(
        &["migrate", "--wait-timeout", "soon", "revert"],
        &[("DATABASE_URL", DEAD_DATABASE_URL)],
    );

    assert_eq!(output.status.code(), Some(2));
    let log = stderr(&output);
    assert!(log.starts_with("--wait-timeout: "), "{log}");
    assert!(!log.contains("soon"), "the value is not echoed: {log}");
}

#[test]
fn a_report_that_cannot_be_written_fails_with_status_1() {
    let scratch = Scratch::new();
    let mut command = scratch.service(&["migrate"], &[]);
    command.stderr(Stdio::from(
        File::options().write(true).open("/dev/full").unwrap(),
    ));

    let status = command.status().unwrap();

    assert_eq!(status.code(), Some(1));
}
