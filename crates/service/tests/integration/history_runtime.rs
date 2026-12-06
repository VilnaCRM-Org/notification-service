//! The history of `service serve` against the broker and the Valkey Cluster of the stack: the
//! consumer group stores the scoped records of the configured type, a replay stores nothing twice,
//! the owner operations of the REST routes read and change them, the status route reports it and
//! the node leaves cleanly (ADR 0030, decisions D2, D8 and D12). Every owner is fresh, so a test
//! never meets the notifications of an earlier run and never flushes the cluster.

use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

use crate::broker::{TYPE, TestTopic, bootstrap_servers, envelope_id, unique_name};
use crate::client::{get, local, post_json, send, wait_for};
use crate::limit::LIMIT;
use crate::support::{Scratch, serve, valkey_urls};

/// The time of the event numbered `number`: a moment of the last two minutes, later for a higher
/// number, so the order of the page follows the numbers.
fn occurred_at(number: u64) -> String {
    let earlier = Timestamp::now()
        .checked_sub(SignedDuration::from_mins(2))
        .unwrap();
    let then = earlier
        .checked_add(SignedDuration::from_secs(i64::try_from(number).unwrap()))
        .unwrap();
    then.strftime("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// A valid envelope of [`TYPE`] numbered `number` for the user `owner`, with the parameter `n` and
/// a member that the allow-list does not name.
pub(crate) fn scoped(number: u64, owner: &str) -> Vec<u8> {
    let id = envelope_id(number);
    let at = occurred_at(number);
    format!(
        r#"{{"id":"{id}","type":"{TYPE}","occurredAt":"{at}","userId":"{owner}","data":{{"n":{number},"private":"not stored"}}}}"#
    )
    .into_bytes()
}

/// Waits until the unread count of `owner` is `expected`, within [`LIMIT`]. A stored notification
/// is unread, so the count is the number of notifications that the consumer stored.
pub(crate) async fn wait_for_unread(address: std::net::SocketAddr, owner: &str, expected: u64) {
    let waited = tokio::time::timeout(LIMIT, async {
        loop {
            let path = format!("/api/notifications/unread-count?userId={owner}");
            let answer = get(address, &path).await;
            let count = serde_json::from_str::<Value>(&answer.body)
                .ok()
                .and_then(|body| body["unread"].as_u64());
            if count == Some(expected) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    waited.unwrap_or_else(|_elapsed| panic!("{owner} never had {expected} unread"));
}

/// Waits until the status route of the history says `ready`, within [`LIMIT`]: the consumer
/// reports itself running once a round, the commit included, has ended, which can be a moment
/// after its store step made the notifications visible.
async fn wait_for_ready(address: std::net::SocketAddr) -> crate::support::Answer {
    let waited = tokio::time::timeout(LIMIT, async {
        loop {
            let answer = get(address, "/api/notifications/status").await;
            let body = serde_json::from_str::<Value>(&answer.body).unwrap_or(Value::Null);
            if body["state"] == "ready" {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    waited.unwrap_or_else(|_elapsed| panic!("the history never became ready"))
}

#[tokio::test]
async fn the_consumer_stores_the_records_once_the_owner_operations_work_and_the_node_leaves_cleanly()
 {
    let urls = valkey_urls();
    let (owner_a, owner_b) = (unique_name("owner-a"), unique_name("owner-b"));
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
            ("VALKEY_URLS", urls.as_str()),
            ("HISTORY_EVENT_TYPES", types.as_str()),
            ("HISTORY_CONSUMER_GROUP", group.as_str()),
        ],
    );
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;

    topic
        .produce(&[
            scoped(1, &owner_a),
            scoped(1, &owner_a),
            scoped(2, &owner_a),
            scoped(3, &owner_b),
        ])
        .await;
    wait_for_unread(address, &owner_a, 2).await;
    wait_for_unread(address, &owner_b, 1).await;
    let status = wait_for_ready(address).await;
    let owner = Owner {
        address,
        a: owner_a.clone(),
    };
    let listed = owner
        .get(&format!("/api/notifications?userId={owner_a}"))
        .await;
    let before = owner.unread().await;
    let before_b = owner.unread_of(&owner_b).await;
    let foreign = owner.send("PUT", &read_path(&owner_a, 3)).await;
    let after_foreign_read = owner.unread_of(&owner_b).await;
    let foreign_delete = owner
        .send(
            "DELETE",
            &format!("/api/notifications/{}?userId={owner_a}", envelope_id(3)),
        )
        .await;
    let after_foreign_delete = owner.unread_of(&owner_b).await;
    let listed_b = owner
        .get(&format!("/api/notifications?userId={owner_b}"))
        .await;
    let unknown = owner.send("PUT", &read_path(&owner_a, 99)).await;
    let marked = owner.send("PUT", &read_path(&owner_a, 1)).await;
    let after_one = owner.unread().await;
    let deleted = owner
        .send(
            "DELETE",
            &format!("/api/notifications/{}?userId={owner_a}", envelope_id(2)),
        )
        .await;
    let after_delete = owner.unread().await;
    let marked_all = owner
        .send(
            "POST",
            &format!("/api/notifications/mark-all-read?userId={owner_b}"),
        )
        .await;
    let other_owner = owner
        .get(&format!("/api/notifications/unread-count?userId={owner_b}"))
        .await;
    let last_page = owner
        .get(&format!("/api/notifications?userId={owner_a}"))
        .await;
    let graphql_page = owner
        .graphql(&format!(
            r#"{{ notifications(userId: "{owner_a}") {{ items {{ id parameters }} nextCursor }} }}"#
        ))
        .await;
    let graphql_mark = owner
        .graphql(&format!(
            r#"mutation {{ markAllNotificationsRead(userId: "{owner_a}") }}"#
        ))
        .await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(status.status, 200, "{}", status.body);
    let body: Value = serde_json::from_str(&status.body).unwrap();
    assert_eq!(body["state"], "ready", "{body}");
    assert_eq!(body["databaseReachable"], true);
    assert_eq!(body["consumerRunning"], true);
    assert_eq!(listed.status, 200, "{}", listed.body);
    let page: Value = serde_json::from_str(&listed.body).unwrap();
    let ids: Vec<&str> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [envelope_id(2), envelope_id(1)], "newest first");
    assert_eq!(page["items"][0]["parameters"], json!({"n": 2}));
    assert_eq!(
        page["items"][1]["parameters"],
        json!({"n": 1}),
        "only the allow-listed member"
    );
    assert_eq!(page["nextCursor"], Value::Null);
    assert_eq!(before, 2);
    assert_eq!(foreign.status, 404, "{}", foreign.body);
    assert_eq!(unknown.status, 404);
    assert_eq!(
        foreign.body, unknown.body,
        "no oracle on the owner of an id"
    );
    assert_eq!(before_b, 1);
    assert_eq!(
        after_foreign_read, before_b,
        "a foreign read does not mark the notification of its owner"
    );
    assert_eq!(foreign_delete.status, 404, "{}", foreign_delete.body);
    assert_eq!(
        foreign_delete.body, unknown.body,
        "no oracle on delete either"
    );
    assert_eq!(
        after_foreign_delete, before_b,
        "a foreign delete leaves the unread count of its owner"
    );
    let listed_b: Value = serde_json::from_str(&listed_b.body).unwrap();
    let ids_b: Vec<&str> = listed_b["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids_b, [envelope_id(3)], "the notification is still listed");
    assert_eq!(marked.status, 204, "{}", marked.body);
    assert_eq!(after_one, 1);
    assert_eq!(deleted.status, 204, "{}", deleted.body);
    assert_eq!(after_delete, 0);
    assert_eq!(marked_all.status, 204, "{}", marked_all.body);
    assert_eq!(other_owner.body, r#"{"unread":0}"#);
    let remaining: Value = serde_json::from_str(&last_page.body).unwrap();
    assert_eq!(remaining["items"].as_array().unwrap().len(), 1);
    let graphql: Value = serde_json::from_str(&graphql_page.body).unwrap();
    let rest_item = &remaining["items"][0];
    let graphql_item = &graphql["data"]["notifications"]["items"][0];
    assert_eq!(graphql_item["id"], rest_item["id"]);
    assert_eq!(graphql_item["parameters"], rest_item["parameters"]);
    assert_eq!(
        graphql["data"]["notifications"]["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(graphql["data"]["notifications"]["nextCursor"], Value::Null);
    assert_eq!(
        serde_json::from_str::<Value>(&graphql_mark.body).unwrap(),
        json!({"data": {"markAllNotificationsRead": true}})
    );
    assert_eq!(finished.code, Some(0));
    assert_eq!(finished.stderr, "");
}

/// The path that marks the notification of the envelope `number` read for `owner`.
fn read_path(owner: &str, number: u64) -> String {
    format!(
        "/api/notifications/{}/read?userId={owner}",
        envelope_id(number)
    )
}

/// The REST routes of the history of the served node.
struct Owner {
    address: std::net::SocketAddr,
    a: String,
}

impl Owner {
    async fn get(&self, path: &str) -> crate::support::Answer {
        get(self.address, path).await
    }

    async fn send(&self, method: &str, path: &str) -> crate::support::Answer {
        send(self.address, method, path).await
    }

    /// The answer of the GraphQL endpoint to `query` on the JSON transport.
    async fn graphql(&self, query: &str) -> crate::support::Answer {
        post_json(
            self.address,
            "/api/graphql",
            &json!({ "query": query }).to_string(),
        )
        .await
    }

    /// The unread count of the first owner.
    async fn unread(&self) -> u64 {
        self.unread_of(&self.a).await
    }

    /// The unread count of `owner`.
    async fn unread_of(&self, owner: &str) -> u64 {
        let answer = self
            .get(&format!("/api/notifications/unread-count?userId={owner}"))
            .await;
        assert_eq!(answer.status, 200, "{}", answer.body);
        serde_json::from_str::<Value>(&answer.body).unwrap()["unread"]
            .as_u64()
            .unwrap()
    }
}
