//! The notification history in a scenario: the users of the scenario, the notifications it writes
//! to its topic or straight into the table, the REST requests of an owner and the unread count
//! that reaches the stream of its owner.
//!
//! The suite shares one database, so every name that a scenario gives a user is made unique with
//! a suffix of its own, and every scenario reads its topic with a consumer group of its own.

use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use super::{AppWorld, STATUS_POLL, STREAM_TIMEOUT, percent_encoded};

/// Counter that makes the users and the consumer groups of the scenarios of one process unique.
static SCENARIOS: AtomicUsize = AtomicUsize::new(0);

/// The type of the record that the history writes for the stream of its owner.
const UNREAD_COUNT: &str = "notification.unread-count";

/// The largest number of events a step reads while it looks for an unread count.
const UNREAD_SEARCH: usize = 20;

/// What the scenario keeps about the history.
#[derive(Debug, Default)]
pub(super) struct HistoryWorld {
    /// The connection to the database of the stack, opened by the first step that needs it.
    pool: Option<PgPool>,
    /// The suffix of the users and the consumer group of the scenario.
    suffix: Option<String>,
    /// The ids that the collecting step read from the pages so far.
    collected: Vec<String>,
    /// The body of the response before the last one.
    previous: Option<String>,
}

/// The id of the notification numbered `number` in a record that a scenario writes.
fn notification_id(number: u64) -> String {
    format!("00000000-0000-4000-8000-{number:012x}")
}

/// `path` with its `<id:N>` token replaced by the id of the notification numbered `N`.
fn resolve_ids(path: &str) -> String {
    let Some((head, rest)) = path.split_once("<id:") else {
        return path.to_owned();
    };
    let (number, tail) = rest.split_once('>').expect("the token <id:N> is closed");
    let number = number.parse().expect("the token <id:N> holds a number");
    format!("{head}{}{tail}", notification_id(number))
}

/// The database of the stack, as the environment of the run names it.
#[expect(
    clippy::disallowed_methods,
    reason = "the end-to-end suite runs against the database that the environment of the stack names"
)]
fn stack_database() -> String {
    std::env::var("DATABASE_URL")
        .expect("DATABASE_URL is not set; run the suite through `make e2e-tests`")
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the history steps of the world live in their own file"
)]
impl AppWorld {
    /// The suffix that makes the names of the scenario unique.
    fn history_suffix(&mut self) -> String {
        self.history
            .suffix
            .get_or_insert_with(|| {
                format!(
                    "{}-{}",
                    std::process::id(),
                    SCENARIOS.fetch_add(1, Ordering::SeqCst)
                )
            })
            .clone()
    }

    /// The user the scenario calls `name`: unique to the scenario.
    pub(crate) fn history_user(&mut self, name: &str) -> String {
        format!("{name}-{}", self.history_suffix())
    }

    /// The connection to the database of the stack.
    async fn database(&mut self) -> &PgPool {
        if self.history.pool.is_none() {
            let pool = PgPoolOptions::new()
                .max_connections(2)
                .acquire_timeout(STREAM_TIMEOUT)
                .connect(&stack_database())
                .await
                .expect("the database of the stack is reachable");
            self.history.pool = Some(pool);
        }
        self.history.pool.as_ref().expect("a pool")
    }

    /// The time of the database now, as the `occurredAt` of a record.
    async fn database_now(&mut self) -> String {
        sqlx::query_scalar(
            r#"SELECT to_char(now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')"#,
        )
        .fetch_one(self.database().await)
        .await
        .expect("the database tells the time")
    }

    /// Lets the history keep `event_type` with the allow-listed `members`, and read the topic with
    /// a consumer group of the scenario.
    pub(crate) fn keep_in_history(&mut self, event_type: &str, members: &str) {
        let group = format!("e2e-history-{}", self.history_suffix());
        self.set_variable("HISTORY_EVENT_TYPES", &format!("{event_type}:{members}"));
        self.set_variable("HISTORY_CONSUMER_GROUP", &group);
    }

    /// Writes the record numbered `number` of `event_type` for the user `user` of the scenario,
    /// with the data `data`, a JSON object.
    pub(crate) async fn produce_notification(
        &mut self,
        number: u64,
        event_type: &str,
        user: &str,
        data: &str,
    ) {
        let user = self.history_user(user);
        let id = notification_id(number);
        let occurred_at = self.database_now().await;
        self.write(format!(
            r#"{{"id":"{id}","type":"{event_type}","occurredAt":"{occurred_at}","userId":"{user}","data":{data}}}"#
        ))
        .await;
    }

    /// Stores the notification numbered `number` of `user` in the table, as if it had occurred
    /// `days` days ago.
    pub(crate) async fn insert_notification(
        &mut self,
        number: u64,
        event_type: &str,
        user: &str,
        days: i32,
    ) {
        let user = self.history_user(user);
        sqlx::query(
            "INSERT INTO notifications (owner_id, id, type, occurred_at) \
             VALUES ($1, $2::uuid, $3, now() - make_interval(days => $4))",
        )
        .bind(user)
        .bind(notification_id(number))
        .bind(event_type)
        .bind(days)
        .execute(self.database().await)
        .await
        .expect("the notification is stored");
    }

    /// Sends `method` `path` as the user `user`: the `userId` parameter is added, and the token
    /// `<id:N>` stands for the id of the notification numbered `N`.
    pub(crate) async fn send_as(&mut self, user: &str, method: &str, path: &str) {
        let user = self.history_user(user);
        let path = resolve_ids(path);
        let separator = if path.contains('?') { '&' } else { '?' };
        self.history.previous = self.reply.as_ref().map(|reply| reply.body.clone());
        self.send(method, &format!("{path}{separator}userId={user}"), None, "")
            .await;
    }

    /// Reads the page that the cursor of the last answer names, `limit` notifications at most.
    pub(crate) async fn read_next_page(&mut self, user: &str, limit: u32) {
        let json = self.reply().json();
        let cursor = json["nextCursor"]
            .as_str()
            .unwrap_or_else(|| panic!("the last page has no next cursor: {json}"));
        let path = format!(
            "/api/notifications?limit={limit}&cursor={}",
            percent_encoded(cursor)
        );
        self.send_as(user, "GET", &path).await;
    }

    /// The ids of the notifications that the last answer lists, in order.
    pub(crate) fn listed_ids(&self) -> Vec<String> {
        let json = self.reply().json();
        json["items"]
            .as_array()
            .unwrap_or_else(|| panic!("no items in {}", self.reply().body))
            .iter()
            .map(|item| item["id"].as_str().expect("an item has an id").to_owned())
            .collect()
    }

    /// Reads the history of `user` until it lists exactly `count` notifications, at most
    /// [`STREAM_TIMEOUT`].
    pub(crate) async fn wait_for_listed(&mut self, user: &str, count: usize) {
        let reached = tokio::time::timeout(STREAM_TIMEOUT, async {
            loop {
                self.send_as(user, "GET", "/api/notifications?limit=100")
                    .await;
                if self.reply().json()["items"].as_array().map(Vec::len) == Some(count) {
                    return;
                }
                tokio::time::sleep(STATUS_POLL).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "the history never listed {count} notifications: {}",
            self.reply().body
        );
    }

    /// Reads the history of `user` until it lists exactly the notifications `numbers`, in that
    /// order, at most [`STREAM_TIMEOUT`].
    pub(crate) async fn wait_for_listed_numbers(&mut self, user: &str, numbers: &[u64]) {
        let expected = Self::ids_of(numbers.iter().copied());
        let reached = tokio::time::timeout(STREAM_TIMEOUT, async {
            loop {
                self.send_as(user, "GET", "/api/notifications?limit=100")
                    .await;
                if self.listed_ids() == expected {
                    return;
                }
                tokio::time::sleep(STATUS_POLL).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "the history never listed exactly {numbers:?}: {}",
            self.reply().body
        );
    }

    /// Adds the ids that the last answer lists to the collected ones.
    pub(crate) fn collect_listed(&mut self) {
        let ids = self.listed_ids();
        self.history.collected.extend(ids);
    }

    /// The ids collected so far, in the order they were read.
    pub(crate) fn collected(&self) -> &[String] {
        &self.history.collected
    }

    /// The ids of the notifications numbered `numbers`, in that order.
    pub(crate) fn ids_of(numbers: impl IntoIterator<Item = u64>) -> Vec<String> {
        numbers.into_iter().map(notification_id).collect()
    }

    /// The unread count that the history reports for `user` now.
    pub(crate) async fn unread_count_of(&mut self, user: &str) -> u64 {
        self.send_as(user, "GET", "/api/notifications/unread-count")
            .await;
        assert_eq!(self.reply().status, 200, "body: {}", self.reply().body);
        self.reply().json()["unread"]
            .as_u64()
            .unwrap_or_else(|| panic!("no unread count in {}", self.reply().body))
    }

    /// The body of the answer before the last one.
    pub(crate) fn previous_body(&self) -> &str {
        self.history
            .previous
            .as_deref()
            .expect("two requests were sent")
    }

    /// Opens an SSE stream of `event_type` for the user `user` of the scenario.
    pub(crate) async fn open_user_sse(&mut self, event_type: &str, user: &str) {
        let user = self.history_user(user);
        self.open_sse(
            &format!("/api/events/stream?types={event_type}&userId={user}"),
            None,
        )
        .await;
    }

    /// Reads the SSE stream until an unread count of `unread` arrives; the counts that the
    /// consumer wrote for the earlier notifications may come first.
    pub(crate) async fn expect_unread_event(&mut self, unread: u64) {
        let mut seen = Vec::new();
        for _ in 0..UNREAD_SEARCH {
            let event = self.next_sse_event().await;
            let data: Value = event
                .data
                .as_deref()
                .and_then(|data| serde_json::from_str(data).ok())
                .unwrap_or(Value::Null);
            if event.event.as_deref() == Some(UNREAD_COUNT) && data["data"]["unread"] == unread {
                return;
            }
            seen.push(data);
        }
        panic!("no unread count of {unread} reached the stream; it saw {seen:?}");
    }
}
