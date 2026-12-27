//! A consumer group of two members of the notification history against the broker and the Valkey
//! Cluster of the stack (story 4.4): the active member is killed so that the other takes the
//! partition while a producer keeps writing, and a third member then replaces the second. The
//! records are stored once, the arrival keys of the owner are in increasing order (the unread
//! counts that the nodes publish share the topic, so the keys have gaps), and the progress mark
//! reaches the last id. Only exactly-once is asserted: which member is active is the broker's
//! choice, and how long a takeover takes is not.

use std::time::Duration;

use history_domain::{
    CatchUpOutcome, CatchUpQuery, HistoryProgress as _, NotificationRepository as _,
};
use history_infrastructure::kafka::ConsumerGroup;
use history_infrastructure::{ValkeyLink, ValkeyNotificationRepository, ValkeyProgress};
use serde_json::json;
use shared_infrastructure::clock::SystemClock;

use crate::broker::{TYPE, TestTopic, bootstrap_servers, envelope_id, unique_name};
use crate::client::{local, wait_for};
use crate::history_runtime::{scoped, wait_for_unread};
use crate::limit::LIMIT;
use crate::support::{Scratch, Server, serve, valkey_urls};

/// The records of one phase of the test: the envelopes `from` to `to`, all of `owner`.
fn envelopes(owner: &str, from: u64, to: u64) -> Vec<Vec<u8>> {
    (from..=to).map(|number| scoped(number, owner)).collect()
}

/// A node of the group `group` on `topic`, ready to read.
async fn member(scratch: &Scratch, topic: &str, group: &str) -> Server {
    let (urls, bootstrap) = (valkey_urls(), bootstrap_servers());
    let types = format!("{TYPE}:n");
    let server = serve(
        scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", bootstrap.as_str()),
            ("KAFKA_TOPIC", topic),
            ("EVENT_TYPES", TYPE),
            ("KAFKA_RETRY_DELAY", "100ms"),
            ("VALKEY_URLS", urls.as_str()),
            ("HISTORY_EVENT_TYPES", types.as_str()),
            ("HISTORY_CONSUMER_GROUP", group),
            ("HISTORY_SESSION_TIMEOUT", "6s"),
            ("HISTORY_PROGRESS_REFRESH", "200ms"),
        ],
    );
    wait_for(local(server.port), "state", &json!("ready")).await;
    server
}

/// Kills the process of `server`, as a node that is lost does not leave its group.
fn kill(server: Server) {
    server.signal("KILL");
    drop(server.finish());
}

/// The seeds of the cluster of the stack as the adapters take them.
fn seeds() -> Vec<String> {
    valkey_urls().split(',').map(str::to_owned).collect()
}

fn link() -> ValkeyLink {
    ValkeyLink::new(&seeds(), Duration::from_secs(5), Duration::from_secs(5)).unwrap()
}

/// The arrival keys of `owner` with the id of each notification, oldest key first, and the
/// retention floor.
async fn stored_of(owner: &str) -> (Vec<(u64, String)>, u64) {
    let repository = ValkeyNotificationRepository::new(
        link(),
        Duration::from_hours(24),
        100,
        std::sync::Arc::new(SystemClock),
        std::sync::Arc::new(history_domain::NoMetrics),
    );
    let owner = history_domain::OwnerId::new(owner.to_owned()).unwrap();
    let query = CatchUpQuery {
        start: None,
        since: None,
        limit: 100,
        ensure_epoch: false,
    };
    let CatchUpOutcome::Page(page) = repository.catch_up(&owner, query).await.unwrap() else {
        panic!("a page was expected");
    };
    let floor = repository.digest(&owner).await.unwrap().floor;
    let stored = page
        .items
        .iter()
        .filter_map(|item| {
            let id = item
                .stored
                .notification
                .id
                .as_uuid()
                .hyphenated()
                .to_string();
            item.key.map(|key| (key, id))
        })
        .collect();
    (stored, floor)
}

/// Waits until the progress mark of `group` reaches `last`, within [`LIMIT`].
pub(crate) async fn wait_for_mark(group: &str, last: u64) {
    let progress = ValkeyProgress::new(
        link(),
        &ConsumerGroup::new(group.to_owned()).unwrap(),
        Duration::from_millis(200),
        Duration::from_millis(500),
    );
    let waited = tokio::time::timeout(LIMIT, async {
        loop {
            if progress.processed().await.ok().flatten() >= Some(last) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    waited.unwrap_or_else(|_elapsed| panic!("the progress mark never reached {last}"));
}

#[tokio::test]
async fn two_members_of_the_group_store_each_record_once_across_the_loss_of_the_active_one() {
    let owner = unique_name("owner");
    let topic = TestTopic::create("history-two-members", 1).await;
    let group = unique_name("history-group");
    let scratch = Scratch::new();
    let first = member(&scratch, &topic.name, &group).await;
    let second = member(&scratch, &topic.name, &group).await;
    let address = local(second.port);

    topic.produce(&envelopes(&owner, 1, 10)).await;
    wait_for_unread(address, &owner, 10).await;
    kill(first);
    topic.produce(&envelopes(&owner, 11, 20)).await;
    wait_for_unread(address, &owner, 20).await;
    let third = member(&scratch, &topic.name, &group).await;
    topic.produce(&envelopes(&owner, 21, 30)).await;
    wait_for_unread(local(third.port), &owner, 30).await;
    kill(second);
    topic.produce(&envelopes(&owner, 31, 40)).await;
    wait_for_unread(local(third.port), &owner, 40).await;

    let (stored, floor) = stored_of(&owner).await;
    let keys: Vec<u64> = stored.iter().map(|(key, _id)| *key).collect();
    let ids: Vec<&str> = stored.iter().map(|(_key, id)| id.as_str()).collect();
    let expected: Vec<String> = (1..=40).map(envelope_id).collect();
    assert_eq!(floor, 0, "nothing was trimmed");
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]), "{keys:?}");
    assert_eq!(
        ids, expected,
        "each record once, in the order it was produced"
    );
    // The unread counts that the nodes publish share the topic, so the keys have gaps.
    wait_for_mark(&group, keys[keys.len() - 1]).await;
    drop(topic);
    let finished = third.terminate();
    assert_eq!(finished.code, Some(0));
}
