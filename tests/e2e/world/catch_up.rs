//! The catch-up of a notification client in a scenario: the cursors, tags and pages a scenario
//! keeps by name, the tokens of a request path that stand for them, the notifications of a
//! project, the GraphQL pages and the notification-cursor streams.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

use super::history::{notification_id, occurred_at, resolve_ids};
use super::{AppWorld, GRAPHQL_PATH, percent_encoded};

/// The type of the signal that a notification-cursor stream writes after its replay.
const CATCH_UP: &str = "CatchUp";

/// How long a step waits to be sure that nothing else arrives on a stream.
const QUIET: Duration = Duration::from_secs(1);

/// The largest number of events a step reads while it looks for the notifications of a stream.
const SEARCH: usize = 50;

/// The characters that open and close a token of a request path.
const OPEN: char = '{';
const CLOSE: char = '}';

/// A notification a step writes for a project.
#[derive(Debug)]
pub(crate) struct InProject<'a> {
    pub(crate) number: u64,
    pub(crate) event_type: &'a str,
    pub(crate) user: &'a str,
    pub(crate) project: &'a str,
    pub(crate) data: &'a str,
}

/// What the scenario keeps by name for its catch-up requests.
#[derive(Debug, Default)]
pub(super) struct CatchUpWorld {
    /// The cursors that the steps stored: name to cursor.
    cursors: HashMap<String, String>,
    /// The tag of the state route that a step remembered.
    tag: Option<String>,
    /// The page of the REST answer that a step remembered.
    page: Option<Value>,
}

/// The members of a page that REST and GraphQL must report equally.
fn page_of(json: &Value) -> Value {
    let ids: Vec<&Value> = json["items"].as_array().map_or_else(Vec::new, |items| {
        items.iter().map(|item| &item["id"]).collect()
    });
    json!({
        "ids": ids,
        "nextCursor": json["nextCursor"],
        "resumeCursor": json["resumeCursor"],
        "retentionGap": json["retentionGap"],
    })
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the catch-up steps of the world live in their own file"
)]
impl AppWorld {
    /// `path` with its tokens resolved: `{cursor:name}` is the stored cursor of that name,
    /// `{since:N}` the time N seconds ago, `{user}` the user and `<id:N>` the id of a notification.
    pub(crate) fn resolve_tokens(&self, path: &str, user: &str) -> String {
        let mut text = path.replace(&format!("{OPEN}user{CLOSE}"), user);
        let cursor_token = format!("{OPEN}cursor:");
        while let Some((head, rest)) = text.split_once(&cursor_token) {
            let (name, tail) = rest.split_once(CLOSE).expect("a cursor token is closed");
            let cursor = self
                .catch_up
                .cursors
                .get(name)
                .unwrap_or_else(|| panic!("no cursor is stored as {name:?}"));
            text = format!("{head}{}{tail}", percent_encoded(cursor));
        }
        let since_token = format!("{OPEN}since:");
        while let Some((head, rest)) = text.split_once(&since_token) {
            let (seconds, tail) = rest.split_once(CLOSE).expect("a since token is closed");
            let seconds = seconds.parse().expect("a since token holds a number");
            let then = Timestamp::now()
                .checked_sub(SignedDuration::from_secs(seconds))
                .expect("the time lies in the range of a timestamp");
            text = format!("{head}{}{tail}", occurred_at(then));
        }
        resolve_ids(&text)
    }

    /// Stores the `resumeCursor` of the last answer as `name`.
    pub(crate) fn store_resume_cursor(&mut self, name: &str) {
        let json = self.reply().json();
        let cursor = json["resumeCursor"]
            .as_str()
            .unwrap_or_else(|| panic!("the answer has no resume cursor: {json}"))
            .to_owned();
        self.catch_up.cursors.insert(name.to_owned(), cursor);
    }

    /// Stores `cursor` as `name`.
    pub(crate) fn store_cursor(&mut self, name: &str, cursor: &str) {
        self.catch_up
            .cursors
            .insert(name.to_owned(), cursor.to_owned());
    }

    /// The tag that the last answer carries.
    fn reply_tag(&self) -> String {
        self.reply()
            .headers
            .get("etag")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_else(|| panic!("the answer has no ETag: {:?}", self.reply().headers))
            .to_owned()
    }

    /// Remembers the tag of the last answer.
    pub(crate) fn remember_tag(&mut self) {
        self.catch_up.tag = Some(self.reply_tag());
    }

    /// Asserts that the tag of the last answer differs from the remembered one, then remembers it.
    pub(crate) fn tag_differs_and_remember(&mut self) {
        let tag = self.reply_tag();
        assert_ne!(
            self.catch_up.tag.as_deref(),
            Some(tag.as_str()),
            "the tag did not change"
        );
        self.catch_up.tag = Some(tag);
    }

    /// The remembered tag.
    pub(crate) fn remembered_tag(&self) -> String {
        self.catch_up.tag.clone().expect("a step remembered a tag")
    }

    /// Remembers the page of the last REST answer.
    pub(crate) fn remember_page(&mut self) {
        self.catch_up.page = Some(page_of(&self.reply().json()));
    }

    /// Asserts that the page of the last GraphQL answer equals the remembered REST page.
    pub(crate) fn assert_graphql_page_is_remembered(&self, name: &str) {
        let json = self.reply().json();
        assert!(json["errors"].is_null(), "GraphQL failed: {json}");
        let page = page_of(&json["data"][name]);
        assert_eq!(
            Some(&page),
            self.catch_up.page.as_ref(),
            "the GraphQL page differs from the REST page"
        );
    }

    /// Sends `document` as a GraphQL query of the scenario user `user`, its tokens resolved.
    pub(crate) async fn send_graphql_as(&mut self, user: &str, document: &str) {
        let user = self.history_user(user);
        let document = self.resolve_tokens(document, &user);
        let body = json!({ "query": document }).to_string();
        self.send("POST", GRAPHQL_PATH, Some("application/json"), &body)
            .await;
    }

    /// Writes the record of `notification`.
    pub(crate) async fn produce_notification_in_project(&mut self, notification: &InProject<'_>) {
        let user = self.history_user(notification.user);
        let id = notification_id(notification.number);
        let occurred_at = occurred_at(Timestamp::now());
        let InProject {
            event_type,
            project,
            data,
            ..
        } = notification;
        self.write(format!(
            r#"{{"id":"{id}","type":"{event_type}","occurredAt":"{occurred_at}","userId":"{user}","projectId":"{project}","data":{data}}}"#
        ))
        .await;
    }

    /// Opens an SSE stream on `path` for `user`: the tokens are resolved and `userId` added.
    pub(crate) async fn open_user_sse_at(&mut self, user: &str, path: &str) {
        let user = self.history_user(user);
        let path = self.resolve_tokens(path, &user);
        let separator = if path.contains('?') { '&' } else { '?' };
        self.open_sse(&format!("{path}{separator}userId={user}"), None)
            .await;
    }

    /// Reads the stream until the signal `CatchUp` arrives and returns its data; the events before
    /// it are the replayed notifications, which the caller named by `seen`.
    pub(crate) async fn expect_signal(&mut self, status: &str) -> Value {
        for _ in 0..SEARCH {
            let event = self.next_sse_event().await;
            if event.event.as_deref() != Some(CATCH_UP) {
                continue;
            }
            let data: Value = serde_json::from_str(event.data.as_deref().unwrap_or("null"))
                .expect("the signal carries JSON");
            assert_eq!(data["status"], status, "signal: {data}");
            if let Some(cursor) = data["cursor"].as_str() {
                self.store_cursor("stream", cursor);
            }
            return data;
        }
        panic!("no CatchUp signal reached the stream");
    }

    /// Reads the stream until `count` notifications arrived, then waits [`QUIET`] and returns the
    /// ids of all of them, in the order they arrived; the signal is passed over.
    pub(crate) async fn read_notifications(&mut self, count: usize) -> Vec<String> {
        let mut ids = Vec::new();
        for _ in 0..SEARCH {
            if ids.len() == count {
                break;
            }
            let event = self.next_sse_event().await;
            if event.event.as_deref() == Some(CATCH_UP) {
                continue;
            }
            ids.push(Self::envelope_id(event.data.as_deref()));
        }
        while let Some(event) = self.next_sse_event_within(QUIET).await {
            if event.event.as_deref() != Some(CATCH_UP) {
                ids.push(Self::envelope_id(event.data.as_deref()));
            }
        }
        ids
    }

    /// The `id` of the event object in `data`.
    fn envelope_id(data: Option<&str>) -> String {
        let value: Value =
            serde_json::from_str(data.unwrap_or("null")).expect("an event carries JSON");
        value["id"]
            .as_str()
            .unwrap_or_else(|| panic!("an event without an id: {value}"))
            .to_owned()
    }

    /// Asserts that `ids` hold exactly the notifications `numbers`, each once, whatever the order.
    pub(crate) fn assert_once(ids: &[String], numbers: &[u64]) {
        let distinct: HashSet<&String> = ids.iter().collect();
        assert_eq!(distinct.len(), ids.len(), "an id arrived twice: {ids:?}");
        let expected: HashSet<String> = numbers.iter().copied().map(notification_id).collect();
        let found: HashSet<String> = ids.iter().cloned().collect();
        assert_eq!(found, expected, "the stream delivered {ids:?}");
    }

    /// Waits until the memory window of the first node no longer holds the first `floor`
    /// records, once the node has read everything the scenario wrote.
    pub(crate) async fn expect_window_past(&self, floor: u64) {
        self.wait_until_read().await;
        let first = self.window_floor().await;
        assert!(first >= floor, "the window floor is {first}, below {floor}");
    }
}
