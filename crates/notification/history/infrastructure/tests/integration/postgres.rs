//! The PostgreSQL store against the test database. `#[sqlx::test]` gives every test a database of
//! its own, in which the tests run the migrations of the workspace.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use history_domain::{
    HistoryCursor, HistoryError, NotificationRepository as _, ParameterKind, Parameters,
    StoreOutcome, UnreadCount,
};
use history_infrastructure::postgres::statement;
use shared_infrastructure::persistence::MIGRATOR;
use sqlx::error::DatabaseError;
use sqlx::{PgPool, Row as _};
use test_support::history::HistoryMetricCall;
use test_support::log::LogRecorder;
use tokio::time::Instant;

use crate::support::{TEST_LIMIT, id, notification, owner, repository, unreachable_repository};

const NOON: &str = "2026-11-14T12:00:00Z";

/// The retention cutoff of the tests: 2026-11-01T00:00:00Z.
/// The entries of the adapter; the driver logs too.
fn failures(recorder: &LogRecorder) -> Vec<test_support::log::LogLine> {
    recorder
        .lines()
        .into_iter()
        .filter(|line| line.target.starts_with("history_infrastructure"))
        .collect()
}

fn cutoff() -> SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::from_hours(498_192))
        .unwrap()
}

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TEST_LIMIT, future)
        .await
        .expect("the call must end on its own")
}

async fn texts(pool: &PgPool, sql: &'static str) -> Vec<String> {
    sqlx::query_scalar::<_, String>(sql)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn count(pool: &PgPool, sql: &'static str) -> i64 {
    sqlx::query_scalar::<_, i64>(sql)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn rejected_by_a_check(pool: &PgPool, sql: &'static str) -> bool {
    let error = sqlx::query(sql).execute(pool).await.unwrap_err();
    error
        .as_database_error()
        .and_then(DatabaseError::code)
        .is_some_and(|code| code == "23514")
}

// ---- the migration ----------------------------------------------------------------------------

#[sqlx::test(migrations = false)]
async fn the_migration_makes_the_table_its_keys_and_its_three_indexes(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();

    let columns = texts(
        &pool,
        "SELECT column_name || ' ' || data_type || ' ' || is_nullable FROM information_schema.columns \
         WHERE table_name = 'notifications' ORDER BY ordinal_position",
    )
    .await;
    let indexes = texts(
        &pool,
        "SELECT indexdef FROM pg_indexes WHERE tablename = 'notifications' ORDER BY indexname",
    )
    .await;
    let constraints = texts(
        &pool,
        "SELECT conname || ' ' || contype::text FROM pg_constraint \
         WHERE conrelid = 'notifications'::regclass ORDER BY conname",
    )
    .await;
    let identity = texts(
        &pool,
        "SELECT attidentity::text FROM pg_attribute \
         WHERE attrelid = 'notifications'::regclass AND attname = 'seq'",
    )
    .await;

    assert_eq!(
        columns,
        [
            "seq bigint NO",
            "owner_id text NO",
            "id uuid NO",
            "type text NO",
            "occurred_at timestamp with time zone NO",
            "parameters jsonb NO",
            "read_at timestamp with time zone YES",
            "deleted_at timestamp with time zone YES",
        ]
    );
    assert_eq!(identity, ["a"]);
    assert_eq!(
        constraints,
        [
            "notifications_owner_id_check c",
            "notifications_parameters_check c",
            "notifications_pkey p",
            "notifications_seq_key u",
            "notifications_tombstone_check c",
            "notifications_type_check c",
        ]
    );
    assert_eq!(indexes.len(), 5);
    assert!(indexes[0].contains("(occurred_at)"));
    assert!(indexes[1].contains("(owner_id, seq DESC)"));
    assert!(indexes[2].contains("(owner_id) WHERE ((read_at IS NULL) AND (deleted_at IS NULL))"));
    assert!(
        indexes[3].contains("UNIQUE INDEX notifications_pkey")
            && indexes[3].contains("(owner_id, id)")
    );
    assert!(
        indexes[4].contains("UNIQUE INDEX notifications_seq_key") && indexes[4].contains("(seq)")
    );
}

#[sqlx::test(migrations = false)]
async fn the_check_constraints_refuse_what_the_domain_refuses(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    let valid = "INSERT INTO notifications (owner_id, id, type, occurred_at, parameters, deleted_at) \
        VALUES ('{owner}', gen_random_uuid(), '{type}', now(), '{parameters}', {deleted})";
    let long = "x".repeat(129);
    let statements = [
        valid
            .replace("{owner}", "")
            .replace("{type}", "a.b")
            .replace("{parameters}", "{}")
            .replace("{deleted}", "NULL"),
        valid
            .replace("{owner}", &long)
            .replace("{type}", "a.b")
            .replace("{parameters}", "{}")
            .replace("{deleted}", "NULL"),
        valid
            .replace("{owner}", "o")
            .replace("{type}", "")
            .replace("{parameters}", "{}")
            .replace("{deleted}", "NULL"),
        valid
            .replace("{owner}", "o")
            .replace("{type}", &long)
            .replace("{parameters}", "{}")
            .replace("{deleted}", "NULL"),
        valid
            .replace("{owner}", "o")
            .replace("{type}", "a.b")
            .replace("{parameters}", "[]")
            .replace("{deleted}", "NULL"),
        valid
            .replace("{owner}", "o")
            .replace("{type}", "a.b")
            .replace("{parameters}", "{\"a\": 1}")
            .replace("{deleted}", "now()"),
    ];

    for statement in statements {
        let error = sqlx::query(sqlx::AssertSqlSafe(statement.clone()))
            .execute(&pool)
            .await
            .unwrap_err();
        let code = error.as_database_error().and_then(DatabaseError::code);
        assert_eq!(code.as_deref(), Some("23514"), "{statement}");
    }
    let accepted = valid
        .replace("{owner}", &"o".repeat(128))
        .replace("{type}", &"t".repeat(128))
        .replace("{parameters}", "{}")
        .replace("{deleted}", "now()");
    sqlx::query(sqlx::AssertSqlSafe(accepted))
        .execute(&pool)
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
async fn the_down_migration_removes_the_table_and_the_up_migration_makes_it_again(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    assert!(rejected_by_a_check(&pool, "INSERT INTO notifications (owner_id, id, type, occurred_at) VALUES ('', gen_random_uuid(), 'a', now())").await);

    MIGRATOR.undo(&pool, 0).await.unwrap();
    let after_revert = count(
        &pool,
        "SELECT count(*) FROM pg_class WHERE relname LIKE 'notifications%'",
    )
    .await;
    MIGRATOR.run(&pool).await.unwrap();
    let after_apply = count(
        &pool,
        "SELECT count(*) FROM pg_class WHERE relname = 'notifications'",
    )
    .await;

    assert_eq!(after_revert, 0);
    assert_eq!(after_apply, 1);
}

// ---- store ------------------------------------------------------------------------------------

#[sqlx::test(migrations = false)]
async fn a_batch_is_stored_in_order_and_a_replay_stores_nothing(pool: PgPool) {
    let (store, metrics) = repository(pool.clone()).await;
    let batch = [
        notification("owner-a", 1, NOON),
        notification("owner-b", 2, NOON),
        notification("owner-a", 3, NOON),
    ];

    let first = bounded(store.store(&batch, cutoff())).await.unwrap();
    let replay = bounded(store.store(&batch, cutoff())).await.unwrap();

    assert_eq!(first, [StoreOutcome::Stored; 3]);
    assert_eq!(replay, [StoreOutcome::Duplicate; 3]);
    assert_eq!(count(&pool, "SELECT count(*) FROM notifications").await, 3);
    let order = texts(&pool, "SELECT id::text FROM notifications ORDER BY seq").await;
    assert_eq!(
        order,
        [
            "00000000-0000-0000-0000-000000000001",
            "00000000-0000-0000-0000-000000000002",
            "00000000-0000-0000-0000-000000000003",
        ]
    );
    assert_eq!(
        metrics.calls(),
        [
            HistoryMetricCall::DatabaseUp(true),
            HistoryMetricCall::DatabaseUp(true)
        ]
    );
}

#[sqlx::test(migrations = false)]
async fn a_later_batch_is_numbered_above_every_older_row(pool: PgPool) {
    let (store, _) = repository(pool.clone()).await;

    bounded(store.store(
        &[
            notification("owner-a", 9, NOON),
            notification("owner-a", 8, NOON),
        ],
        cutoff(),
    ))
    .await
    .unwrap();
    bounded(store.store(&[notification("owner-a", 1, NOON)], cutoff()))
        .await
        .unwrap();

    let order = texts(
        &pool,
        "SELECT right(id::text, 1) FROM notifications ORDER BY seq",
    )
    .await;
    assert_eq!(order, ["9", "8", "1"]);
}

#[sqlx::test(migrations = false)]
async fn a_record_older_than_the_cutoff_inserts_nothing_and_the_cutoff_itself_is_kept(
    pool: PgPool,
) {
    let (store, _) = repository(pool.clone()).await;
    let batch = [
        notification("owner-a", 1, "2026-10-31T23:59:59.999Z"),
        notification("owner-a", 2, "2026-11-01T00:00:00Z"),
        notification("owner-a", 3, "2026-11-01T00:00:00.001Z"),
    ];

    let outcomes = bounded(store.store(&batch, cutoff())).await.unwrap();

    assert_eq!(
        outcomes,
        [
            StoreOutcome::Expired,
            StoreOutcome::Stored,
            StoreOutcome::Stored
        ]
    );
    assert_eq!(count(&pool, "SELECT count(*) FROM notifications").await, 2);
}

#[sqlx::test(migrations = false)]
async fn a_pair_that_occurs_twice_in_a_batch_is_stored_once(pool: PgPool) {
    let (store, _) = repository(pool.clone()).await;
    let batch = [
        notification("owner-a", 1, NOON),
        notification("owner-a", 1, NOON),
        notification("owner-b", 1, NOON),
    ];

    let outcomes = bounded(store.store(&batch, cutoff())).await.unwrap();

    assert_eq!(
        outcomes,
        [
            StoreOutcome::Stored,
            StoreOutcome::Duplicate,
            StoreOutcome::Stored
        ]
    );
    assert_eq!(count(&pool, "SELECT count(*) FROM notifications").await, 2);
}

#[sqlx::test(migrations = false)]
async fn a_replayed_event_does_not_bring_a_deleted_notification_back(pool: PgPool) {
    let (store, _) = repository(pool.clone()).await;
    let original = notification("owner-a", 1, NOON);
    bounded(store.store(std::slice::from_ref(&original), cutoff()))
        .await
        .unwrap();
    bounded(store.delete(&owner("owner-a"), id(1)))
        .await
        .unwrap();

    let replay = bounded(store.store(&[original], cutoff())).await.unwrap();
    let listed = bounded(store.list(&owner("owner-a"), None, 10))
        .await
        .unwrap();

    assert_eq!(replay, [StoreOutcome::Duplicate]);
    assert_eq!(listed.len(), 0);
    assert_eq!(count(&pool, "SELECT count(*) FROM notifications").await, 1);
}

#[sqlx::test(migrations = false)]
async fn a_read_notification_is_stored_read_and_an_unread_one_is_not(pool: PgPool) {
    let (store, _) = repository(pool.clone()).await;
    let mut read = notification("owner-a", 1, NOON);
    read.read = true;

    bounded(store.store(&[read, notification("owner-a", 2, NOON)], cutoff()))
        .await
        .unwrap();

    let flags = texts(
        &pool,
        "SELECT (read_at IS NOT NULL)::text FROM notifications ORDER BY seq",
    )
    .await;
    assert_eq!(flags, ["true", "false"]);
}

// ---- list -------------------------------------------------------------------------------------

#[sqlx::test(migrations = false)]
async fn the_list_returns_what_was_stored_newest_first_with_its_cursor_and_parameters(
    pool: PgPool,
) {
    let (store, _) = repository(pool.clone()).await;
    let mut first = notification("owner-a", 1, "2026-11-14T10:00:00.250Z");
    first.read = true;
    let members = [
        ("amount", ParameterKind::Number("-0.5")),
        ("name", ParameterKind::Text("Zoë \"quoted\" \\ back'slash")),
        ("paid", ParameterKind::Flag(true)),
        ("unpaid", ParameterKind::Flag(false)),
    ];
    first.parameters = parameters(&members);
    bounded(store.store(&[first.clone(), notification("owner-a", 2, NOON)], cutoff()))
        .await
        .unwrap();

    let listed = bounded(store.list(&owner("owner-a"), None, 10))
        .await
        .unwrap();

    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].notification.id, id(2));
    assert_eq!(listed[1].notification.id, id(1));
    assert!(listed[0].cursor.value() > listed[1].cursor.value());
    let got = &listed[1].notification;
    assert_eq!(got.owner, owner("owner-a"));
    assert_eq!(got.type_code.as_str(), "order.paid");
    assert_eq!(
        got.occurred_at.unix_seconds(),
        first.occurred_at.unix_seconds()
    );
    assert_eq!(got.occurred_at.nanos(), 250_000_000);
    assert!(got.read);
    assert!(!listed[0].notification.read);
    let read_back: Vec<_> = got
        .parameters
        .members()
        .map(|(name, value)| (name.to_owned(), value.kind()))
        .collect();
    let expected: Vec<_> = members
        .iter()
        .map(|(name, kind)| ((*name).to_owned(), *kind))
        .collect();
    assert_eq!(read_back, expected);
    assert_eq!(
        listed[0].notification.parameters.to_json(),
        r#"{"orderNumber":2}"#
    );
}

fn parameters(members: &[(&str, ParameterKind<'_>)]) -> Parameters {
    use history_domain::ParameterValue;
    Parameters::new(
        members
            .iter()
            .map(|(name, kind)| {
                let value = match kind {
                    ParameterKind::Text(text) => ParameterValue::text((*text).to_owned()).unwrap(),
                    ParameterKind::Number(text) => {
                        ParameterValue::number((*text).to_owned()).unwrap()
                    }
                    ParameterKind::Flag(flag) => ParameterValue::flag(*flag),
                };
                ((*name).to_owned(), value)
            })
            .collect(),
    )
    .unwrap()
}

#[sqlx::test(migrations = false)]
async fn a_notification_without_parameters_reads_back_without_parameters(pool: PgPool) {
    let (store, _) = repository(pool).await;
    let mut bare = notification("owner-a", 1, NOON);
    bare.parameters = Parameters::default();
    bounded(store.store(&[bare], cutoff())).await.unwrap();

    let listed = bounded(store.list(&owner("owner-a"), None, 10))
        .await
        .unwrap();

    assert!(listed[0].notification.parameters.is_empty());
}

#[sqlx::test(migrations = false)]
async fn the_cursor_selects_the_rows_below_it_and_tombstones_and_other_owners_are_absent(
    pool: PgPool,
) {
    let (store, _) = repository(pool).await;
    let batch: Vec<_> = (1..=6)
        .map(|number| {
            notification(
                if number == 4 { "owner-b" } else { "owner-a" },
                number,
                NOON,
            )
        })
        .collect();
    bounded(store.store(&batch, cutoff())).await.unwrap();
    bounded(store.delete(&owner("owner-a"), id(5)))
        .await
        .unwrap();
    let a = owner("owner-a");

    let all = bounded(store.list(&a, None, 100)).await.unwrap();
    let ids: Vec<_> = all.iter().map(|stored| stored.notification.id).collect();
    let below = bounded(store.list(&a, Some(all[1].cursor), 100))
        .await
        .unwrap();
    let limited = bounded(store.list(&a, None, 2)).await.unwrap();
    let nothing = bounded(store.list(&a, Some(HistoryCursor::new(0).unwrap()), 100))
        .await
        .unwrap();
    let everything = bounded(store.list(&a, Some(HistoryCursor::new(i64::MAX).unwrap()), 100))
        .await
        .unwrap();

    assert_eq!(ids, [id(6), id(3), id(2), id(1)]);
    assert_eq!(
        below
            .iter()
            .map(|stored| stored.notification.id)
            .collect::<Vec<_>>(),
        [id(2), id(1)]
    );
    assert_eq!(
        limited
            .iter()
            .map(|stored| stored.notification.id)
            .collect::<Vec<_>>(),
        [id(6), id(3)]
    );
    assert_eq!(nothing.len(), 0);
    assert_eq!(everything.len(), 4);
}

#[sqlx::test(migrations = false)]
async fn the_pages_of_a_history_of_250_rows_hold_every_row_once(pool: PgPool) {
    let (store, _) = repository(pool).await;
    let batch: Vec<_> = (1..=250)
        .map(|number| notification("owner-a", number, NOON))
        .collect();
    bounded(store.store(&batch, cutoff())).await.unwrap();
    let a = owner("owner-a");

    let mut seen = Vec::new();
    let mut cursor = None;
    let mut sizes = Vec::new();
    loop {
        let page = bounded(store.list(&a, cursor, 100)).await.unwrap();
        sizes.push(page.len());
        if page.is_empty() {
            break;
        }
        cursor = page.last().map(|stored| stored.cursor);
        seen.extend(
            page.iter()
                .map(|stored| stored.notification.id.as_uuid().as_u128()),
        );
    }

    assert_eq!(sizes, [100, 100, 50, 0]);
    assert_eq!(seen, (1..=250).rev().collect::<Vec<u128>>());
}

#[sqlx::test(migrations = false)]
async fn a_row_the_domain_refuses_makes_the_list_unavailable_and_the_gauge_down(pool: PgPool) {
    let (store, metrics) = repository(pool.clone()).await;
    let rows = [
        ("Bad Type", "{}"),
        ("order.paid", r#"{"Bad": 1}"#),
        ("order.paid", r#"{"gone": null}"#),
        ("order.paid", r#"{"list": [1]}"#),
        (
            "order.paid",
            &format!(r#"{{"long": "{}"}}"#, "x".repeat(257)),
        ),
    ];

    for (kind, parameters) in rows {
        sqlx::query("DELETE FROM notifications")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO notifications (owner_id, id, type, occurred_at, parameters) \
             VALUES ('owner-a', gen_random_uuid(), $1, now(), $2::jsonb)",
        )
        .bind(kind)
        .bind(parameters)
        .execute(&pool)
        .await
        .unwrap();

        let result = bounded(store.list(&owner("owner-a"), None, 10)).await;

        assert_eq!(
            result.unwrap_err(),
            HistoryError::Unavailable,
            "{kind} {parameters}"
        );
    }
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 5);
}

// ---- unread count, mark and delete -------------------------------------------------------------

async fn seeded(pool: PgPool) -> history_infrastructure::PgNotificationRepository {
    let (store, _) = repository(pool).await;
    let batch = [
        notification("owner-a", 1, NOON),
        notification("owner-a", 2, NOON),
        notification("owner-a", 3, NOON),
        notification("owner-b", 4, NOON),
    ];
    bounded(store.store(&batch, cutoff())).await.unwrap();
    store
}

#[sqlx::test(migrations = false)]
async fn the_unread_count_is_exact_per_owner_and_ignores_read_and_deleted_rows(pool: PgPool) {
    let store = seeded(pool).await;
    let a = owner("owner-a");

    let start = bounded(store.unread_count(&a)).await.unwrap();
    bounded(store.mark_read(&a, id(1))).await.unwrap();
    let after_read = bounded(store.unread_count(&a)).await.unwrap();
    bounded(store.delete(&a, id(2))).await.unwrap();
    let after_delete = bounded(store.unread_count(&a)).await.unwrap();
    let other = bounded(store.unread_count(&owner("owner-b")))
        .await
        .unwrap();
    let unknown = bounded(store.unread_count(&owner("nobody"))).await.unwrap();

    assert_eq!(start, UnreadCount::new(3));
    assert_eq!(after_read, UnreadCount::new(2));
    assert_eq!(after_delete, UnreadCount::new(1));
    assert_eq!(other, UnreadCount::new(1));
    assert_eq!(unknown, UnreadCount::new(0));
}

#[sqlx::test(migrations = false)]
async fn mark_read_matches_one_row_keeps_the_first_read_time_and_misses_a_foreign_unknown_or_deleted_id(
    pool: PgPool,
) {
    let store = seeded(pool.clone()).await;
    let a = owner("owner-a");
    bounded(store.delete(&a, id(3))).await.unwrap();

    let marked = bounded(store.mark_read(&a, id(1))).await.unwrap();
    let first_time = texts(
        &pool,
        "SELECT read_at::text FROM notifications WHERE id = '00000000-0000-0000-0000-000000000001'",
    )
    .await;
    let again = bounded(store.mark_read(&a, id(1))).await.unwrap();
    let second_time = texts(
        &pool,
        "SELECT read_at::text FROM notifications WHERE id = '00000000-0000-0000-0000-000000000001'",
    )
    .await;
    let foreign = bounded(store.mark_read(&a, id(4))).await.unwrap();
    let unknown = bounded(store.mark_read(&a, id(99))).await.unwrap();
    let deleted = bounded(store.mark_read(&a, id(3))).await.unwrap();

    assert_eq!((marked, again, foreign, unknown, deleted), (1, 1, 0, 0, 0));
    assert_eq!(first_time, second_time);
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM notifications WHERE read_at IS NOT NULL"
        )
        .await,
        1
    );
}

#[sqlx::test(migrations = false)]
async fn mark_all_read_marks_the_unread_rows_of_the_owner_only(pool: PgPool) {
    let store = seeded(pool.clone()).await;
    let a = owner("owner-a");
    bounded(store.delete(&a, id(3))).await.unwrap();
    bounded(store.mark_read(&a, id(1))).await.unwrap();
    let before = texts(
        &pool,
        "SELECT read_at::text FROM notifications WHERE id = '00000000-0000-0000-0000-000000000001'",
    )
    .await;

    bounded(store.mark_all_read(&a)).await.unwrap();

    let after = texts(
        &pool,
        "SELECT read_at::text FROM notifications WHERE id = '00000000-0000-0000-0000-000000000001'",
    )
    .await;
    assert_eq!(before, after);
    assert_eq!(
        bounded(store.unread_count(&a)).await.unwrap(),
        UnreadCount::new(0)
    );
    assert_eq!(
        bounded(store.unread_count(&owner("owner-b")))
            .await
            .unwrap(),
        UnreadCount::new(1)
    );
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM notifications WHERE read_at IS NOT NULL"
        )
        .await,
        2,
        "the tombstone and the other owner's row stay unread"
    );
}

#[sqlx::test(migrations = false)]
async fn delete_clears_the_parameters_sets_the_tombstone_and_keeps_the_key(pool: PgPool) {
    let store = seeded(pool.clone()).await;
    let a = owner("owner-a");

    let deleted = bounded(store.delete(&a, id(1))).await.unwrap();
    let again = bounded(store.delete(&a, id(1))).await.unwrap();
    let foreign = bounded(store.delete(&a, id(4))).await.unwrap();
    let unknown = bounded(store.delete(&a, id(99))).await.unwrap();

    assert_eq!((deleted, again, foreign, unknown), (1, 0, 0, 0));
    let row = sqlx::query("SELECT parameters::text AS parameters, (deleted_at IS NOT NULL) AS deleted FROM notifications WHERE id = '00000000-0000-0000-0000-000000000001'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>("parameters"), "{}");
    assert!(row.get::<bool, _>("deleted"));
    let untouched = texts(&pool, "SELECT parameters::text FROM notifications WHERE id = '00000000-0000-0000-0000-000000000004'").await;
    assert_eq!(untouched, [r#"{"orderNumber": 4}"#]);
}

// ---- the sweep --------------------------------------------------------------------------------

#[sqlx::test(migrations = false)]
async fn the_sweep_removes_at_most_the_batch_of_old_rows_oldest_first_tombstones_included(
    pool: PgPool,
) {
    let (store, _) = repository(pool.clone()).await;
    let batch = [
        notification("owner-a", 1, "2026-09-01T00:00:00Z"),
        notification("owner-a", 2, "2026-09-02T00:00:00Z"),
        notification("owner-b", 3, "2026-09-03T00:00:00Z"),
        notification("owner-a", 4, "2026-11-01T00:00:00Z"),
        notification("owner-a", 5, NOON),
    ];
    bounded(store.store(&batch, UNIX_EPOCH)).await.unwrap();
    bounded(store.delete(&owner("owner-a"), id(2)))
        .await
        .unwrap();

    let first = bounded(store.delete_expired(cutoff(), 2)).await.unwrap();
    let remaining_after_first = texts(
        &pool,
        "SELECT right(id::text, 1) FROM notifications ORDER BY seq",
    )
    .await;
    let second = bounded(store.delete_expired(cutoff(), 2)).await.unwrap();
    let third = bounded(store.delete_expired(cutoff(), 2)).await.unwrap();
    let remaining = texts(
        &pool,
        "SELECT right(id::text, 1) FROM notifications ORDER BY seq",
    )
    .await;

    assert_eq!((first, second, third), (2, 1, 0));
    assert_eq!(remaining_after_first, ["3", "4", "5"]);
    assert_eq!(remaining, ["4", "5"], "the row at the cutoff is kept");
}

#[sqlx::test(migrations = false)]
async fn the_sweep_with_a_cutoff_before_the_epoch_removes_nothing(pool: PgPool) {
    let (store, _) = repository(pool).await;
    bounded(store.store(
        &[notification("owner-a", 1, "1970-01-01T00:00:00Z")],
        UNIX_EPOCH,
    ))
    .await
    .unwrap();

    let removed =
        bounded(store.delete_expired(UNIX_EPOCH.checked_sub(Duration::from_secs(5)).unwrap(), 10))
            .await
            .unwrap();

    assert_eq!(removed, 0);
}

// ---- the plans --------------------------------------------------------------------------------

async fn plan(
    pool: &PgPool,
    statement: &'static str,
    binds: impl FnOnce(
        sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments>,
    ) -> sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments>,
) -> String {
    let explained = sqlx::AssertSqlSafe(format!("EXPLAIN {statement}"));
    let rows = binds(sqlx::query(explained)).fetch_all(pool).await.unwrap();
    rows.iter()
        .map(|row| row.get::<String, _>(0))
        .collect::<Vec<_>>()
        .join("\n")
}

#[sqlx::test(migrations = false)]
async fn the_list_the_count_and_the_sweep_use_their_indexes_on_a_seeded_table(pool: PgPool) {
    MIGRATOR.run(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO notifications (owner_id, id, type, occurred_at, parameters) \
         SELECT 'owner-' || (n % 300), gen_random_uuid(), 'order.paid', \
         TIMESTAMPTZ '2026-01-01' + n * INTERVAL '1 minute', '{}'::jsonb \
         FROM generate_series(1, 60000) AS n",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE notifications")
        .execute(&pool)
        .await
        .unwrap();

    let list = plan(&pool, statement::LIST, |query| {
        query.bind("owner-7").bind(i64::MAX).bind(31_i64)
    })
    .await;
    let unread = plan(&pool, statement::UNREAD_COUNT, |query| {
        query.bind("owner-7")
    })
    .await;
    let sweep = plan(&pool, statement::SWEEP, |query| {
        query.bind(1_767_225_600_000_000_i64).bind(1000_i64)
    })
    .await;

    assert!(list.contains("notifications_owner_seq_idx"), "{list}");
    assert!(
        !list.contains("Seq Scan on notifications notification"),
        "{list}"
    );
    assert!(
        unread.contains("notifications_owner_unread_idx"),
        "{unread}"
    );
    assert!(sweep.contains("notifications_occurred_at_idx"), "{sweep}");
}

// ---- failures ---------------------------------------------------------------------------------

#[tokio::test]
async fn every_method_fails_unavailable_within_the_acquire_timeout_when_the_database_is_down() {
    let (store, metrics) = unreachable_repository();
    let a = owner("owner-a");
    let batch = [notification("owner-a", 1, NOON)];
    let started = Instant::now();

    let results = bounded(async {
        [
            store.store(&batch, cutoff()).await.map(drop),
            store.list(&a, None, 10).await.map(drop),
            store.unread_count(&a).await.map(drop),
            store.mark_read(&a, id(1)).await.map(drop),
            store.mark_all_read(&a).await,
            store.delete(&a, id(1)).await.map(drop),
            store.delete_expired(cutoff(), 10).await.map(drop),
        ]
    })
    .await;

    assert_eq!(results, [Err(HistoryError::Unavailable); 7]);
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 7);
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(true)), 0);
}

#[tokio::test]
async fn a_failed_call_logs_the_reason_and_no_message_of_the_driver() {
    let (recorder, _guard) = LogRecorder::install();
    let (store, _) = unreachable_repository();

    let result = bounded(store.unread_count(&owner("owner-secret"))).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].message, "history database call failed");
    assert_eq!(lines[0].field("operation"), Some("unread_count"));
    assert!(matches!(
        lines[0].field("reason"),
        Some("connection" | "pool_timeout")
    ));
    assert!(!format!("{lines:?}").contains("owner-secret"));
}

#[sqlx::test(migrations = false)]
async fn a_statement_the_database_refuses_logs_its_sqlstate_and_not_its_message(pool: PgPool) {
    let (recorder, _guard) = LogRecorder::install();
    let (store, metrics) = repository(pool.clone()).await;
    sqlx::query("DROP TABLE notifications")
        .execute(&pool)
        .await
        .unwrap();

    let result = bounded(store.unread_count(&owner("owner-secret"))).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert_eq!(metrics.calls(), [HistoryMetricCall::DatabaseUp(false)]);
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("reason"), Some("database"));
    assert_eq!(lines[0].field("sqlstate"), Some("42P01"));
}

#[sqlx::test(migrations = false)]
async fn a_commit_the_database_refuses_stores_nothing_of_the_batch(pool: PgPool) {
    let (store, metrics) = repository(pool.clone()).await;
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_at_commit() RETURNS trigger AS $$ BEGIN \
         RAISE EXCEPTION 'refused at commit'; END $$ LANGUAGE plpgsql; \
         CREATE CONSTRAINT TRIGGER refuse AFTER INSERT ON notifications \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_at_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();

    let result = bounded(store.store(&[notification("owner-a", 1, NOON)], cutoff())).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert_eq!(count(&pool, "SELECT count(*) FROM notifications").await, 0);
    assert_eq!(metrics.calls(), [HistoryMetricCall::DatabaseUp(false)]);
}

/// Makes the table refuse every row of `owner-bad` with the SQLSTATE `code`.
async fn refuse_owner_bad_with(pool: &PgPool, code: &'static str) {
    // `code` is one of the two literals of the callers, so the statement holds no foreign text.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION refuse() RETURNS trigger AS $$ BEGIN \
         IF NEW.owner_id = 'owner-bad' THEN RAISE EXCEPTION 'refused' USING ERRCODE = '{code}'; END IF; \
         RETURN NEW; END $$ LANGUAGE plpgsql; \
         CREATE TRIGGER refuse BEFORE INSERT ON notifications FOR EACH ROW EXECUTE FUNCTION refuse();"
    )))
    .execute(pool)
    .await
    .unwrap();
}

/// A batch with a row that the table refuses as data commits without it, and the next batch goes on.
async fn a_refused_row_is_rejected_and_the_rest_is_committed(pool: PgPool, code: &'static str) {
    let (recorder, _guard) = LogRecorder::install();
    let (store, metrics) = repository(pool.clone()).await;
    refuse_owner_bad_with(&pool, code).await;

    let first = bounded(store.store(
        &[
            notification("owner-a", 1, NOON),
            notification("owner-bad", 2, NOON),
            notification("owner-c", 3, NOON),
        ],
        cutoff(),
    ))
    .await;
    let next = bounded(store.store(&[notification("owner-a", 4, NOON)], cutoff())).await;
    let replay = bounded(store.store(
        &[
            notification("owner-a", 1, NOON),
            notification("owner-bad", 2, NOON),
        ],
        cutoff(),
    ))
    .await;

    assert_eq!(
        first,
        Ok(vec![
            StoreOutcome::Stored,
            StoreOutcome::Rejected,
            StoreOutcome::Stored
        ])
    );
    assert_eq!(next, Ok(vec![StoreOutcome::Stored]));
    assert_eq!(
        replay,
        Ok(vec![StoreOutcome::Duplicate, StoreOutcome::Rejected])
    );
    let order = texts(&pool, "SELECT owner_id FROM notifications ORDER BY seq").await;
    assert_eq!(order, ["owner-a", "owner-c", "owner-a"]);
    assert!(
        metrics
            .calls()
            .iter()
            .all(|call| *call == HistoryMetricCall::DatabaseUp(true)),
        "the database answered every statement"
    );
    let refused: Vec<_> = failures(&recorder)
        .into_iter()
        .filter(|line| line.message == "history database refused a row as data")
        .collect();
    assert_eq!(refused.len(), 4, "the batch, then its row, twice");
    assert!(
        refused
            .iter()
            .all(|line| line.field("sqlstate") == Some(code))
    );
}

#[sqlx::test(migrations = false)]
async fn a_row_the_database_refuses_as_a_data_exception_is_rejected_and_the_batch_commits(
    pool: PgPool,
) {
    a_refused_row_is_rejected_and_the_rest_is_committed(pool, "22023").await;
}

#[sqlx::test(migrations = false)]
async fn a_row_the_database_refuses_as_an_integrity_violation_is_rejected_and_the_batch_commits(
    pool: PgPool,
) {
    a_refused_row_is_rejected_and_the_rest_is_committed(pool, "23514").await;
}

#[sqlx::test(migrations = false)]
async fn a_nul_character_in_a_text_is_the_data_error_22p05_that_the_store_falls_back_on(
    pool: PgPool,
) {
    let (_store, _metrics) = repository(pool.clone()).await;

    let error = sqlx::query(statement::STORE)
        .bind(vec!["owner-a".to_owned()])
        .bind(vec![uuid::Uuid::from_u128(1)])
        .bind(vec!["order.paid".to_owned()])
        .bind(vec![0_i64])
        .bind(vec![r#"{"note":"a\u0000b"}"#.to_owned()])
        .bind(vec![false])
        .fetch_all(&pool)
        .await
        .unwrap_err();

    let code = error
        .as_database_error()
        .and_then(DatabaseError::code)
        .map(std::borrow::Cow::into_owned);
    assert_eq!(code.as_deref(), Some("22P05"));
    assert_eq!(count(&pool, "SELECT count(*) FROM notifications").await, 0);
}

#[sqlx::test(migrations = false)]
async fn an_availability_error_during_the_row_by_row_fallback_fails_the_batch(pool: PgPool) {
    let (store, metrics) = repository(pool.clone()).await;
    sqlx::raw_sql(
        "CREATE FUNCTION refuse() RETURNS trigger AS $$ BEGIN \
         IF NEW.owner_id = 'owner-data' THEN RAISE EXCEPTION 'data' USING ERRCODE = '22023'; END IF; \
         IF NEW.owner_id = 'owner-bad' THEN RAISE EXCEPTION 'refused'; END IF; \
         RETURN NEW; END $$ LANGUAGE plpgsql; \
         CREATE TRIGGER refuse BEFORE INSERT ON notifications FOR EACH ROW EXECUTE FUNCTION refuse();",
    )
    .execute(&pool)
    .await
    .unwrap();

    let result = bounded(store.store(
        &[
            notification("owner-a", 1, NOON),
            notification("owner-data", 2, NOON),
            notification("owner-bad", 3, NOON),
        ],
        cutoff(),
    ))
    .await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    let stored = texts(&pool, "SELECT owner_id FROM notifications ORDER BY seq").await;
    assert_eq!(
        stored,
        ["owner-a"],
        "the rows before the failure stay, and a replay skips them"
    );
    assert_eq!(
        metrics.calls().last(),
        Some(&HistoryMetricCall::DatabaseUp(false))
    );
}

#[sqlx::test(migrations = false)]
async fn a_batch_that_fails_midway_stores_nothing_of_it(pool: PgPool) {
    let (store, _) = repository(pool.clone()).await;
    sqlx::raw_sql(
        "CREATE FUNCTION refuse() RETURNS trigger AS $$ BEGIN \
         IF NEW.owner_id = 'owner-bad' THEN RAISE EXCEPTION 'refused'; END IF; RETURN NEW; END $$ \
         LANGUAGE plpgsql; \
         CREATE TRIGGER refuse BEFORE INSERT ON notifications FOR EACH ROW EXECUTE FUNCTION refuse();",
    )
    .execute(&pool)
    .await
    .unwrap();

    let result = bounded(store.store(
        &[
            notification("owner-a", 1, NOON),
            notification("owner-bad", 2, NOON),
        ],
        cutoff(),
    ))
    .await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert_eq!(count(&pool, "SELECT count(*) FROM notifications").await, 0);
}
