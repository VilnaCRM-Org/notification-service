//! The history of `service serve` against the broker and the database of the stack: the consumer
//! group stores the scoped records of the configured type, a replay stores nothing twice, the
//! status route reports it and the node leaves cleanly (ADR 0030, decisions D2, D8 and D12).

use serde_json::{Value, json};
use shared_infrastructure::persistence::MIGRATOR;
use sqlx::PgPool;

use crate::broker::{TYPE, TestTopic, bootstrap_servers, envelope_id, unique_name};
use crate::client::{get, local, wait_for};
use crate::limit::LIMIT;
use crate::support::{Scratch, database_url, serve};

/// A valid envelope of [`TYPE`] numbered `number` for the user `owner`, with the parameter `n` and
/// a member that the allow-list does not name.
fn scoped(number: u64, owner: &str) -> Vec<u8> {
    let id = envelope_id(number);
    format!(
        r#"{{"id":"{id}","type":"{TYPE}","occurredAt":"2026-12-01T10:00:00Z","userId":"{owner}","data":{{"n":{number},"private":"not stored"}}}}"#
    )
    .into_bytes()
}

/// How many rows of `owner` the table holds, tombstones included.
async fn rows(pool: &PgPool, owner: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM notifications WHERE owner_id = $1")
        .bind(owner)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Waits until the table holds `expected` rows of `owner`, within [`LIMIT`].
async fn wait_for_rows(pool: &PgPool, owner: &str, expected: i64) {
    let waited = tokio::time::timeout(LIMIT, async {
        while rows(pool, owner).await != expected {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await;
    waited.unwrap_or_else(|_elapsed| panic!("the table never held {expected} rows"));
}

#[sqlx::test(migrations = false)]
async fn the_consumer_group_stores_the_scoped_records_once_and_the_node_leaves_cleanly(
    pool: PgPool,
) {
    MIGRATOR.run(&pool).await.unwrap();
    let url = database_url(&pool).await;
    let mut topic = TestTopic::create("history-runtime", 1).await;
    let group = unique_name("history-group");
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let types = format!("{TYPE}:n");
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", bootstrap.as_str()),
            ("KAFKA_TOPIC", topic.name.as_str()),
            ("EVENT_TYPES", TYPE),
            ("KAFKA_RETRY_DELAY", "100ms"),
            ("DATABASE_URL", url.as_str()),
            ("HISTORY_EVENT_TYPES", types.as_str()),
            ("HISTORY_CONSUMER_GROUP", group.as_str()),
        ],
    );
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;

    topic
        .produce(&[
            scoped(1, "owner-a"),
            scoped(1, "owner-a"),
            scoped(2, "owner-a"),
            scoped(3, "owner-b"),
        ])
        .await;
    wait_for_rows(&pool, "owner-a", 2).await;
    wait_for_rows(&pool, "owner-b", 1).await;
    let parameters: Value = sqlx::query_scalar(
        "SELECT parameters FROM notifications WHERE owner_id = $1 AND id = $2::uuid",
    )
    .bind("owner-a")
    .bind(envelope_id(1))
    .fetch_one(&pool)
    .await
    .unwrap();
    let status = get(address, "/api/notifications/status").await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(parameters, json!({"n": 1}), "only the allow-listed member");
    assert_eq!(status.status, 200, "{}", status.body);
    let body: Value = serde_json::from_str(&status.body).unwrap();
    assert_eq!(body["state"], "ready", "{body}");
    assert_eq!(body["databaseReachable"], true);
    assert_eq!(body["consumerRunning"], true);
    assert_eq!(finished.code, Some(0));
    assert_eq!(finished.stderr, "");
}
