use std::fmt::Write as _;
use std::time::Duration;

use async_graphql::{Request, Response};

use super::*;

const EXPECTED_SDL: &str = r#""An event of a subscribed type: the same object as a WebSocket frame. With a `notificationCursor`, one event has the type `CatchUp` (never an event type): after the missed notifications, with the data `{\"status\":\"live\",\"retentionGap\":false,\"cursor\":\"...\"}` (`retentionGap` is true when a notification the client has not seen was removed), or, when the store is behind, with the data `{\"status\":\"behind\",\"cursor\":\"...\"}`. Its `id` is the id of the last event written, the floor of the connection or `0`, and a client may send it back as `lastEventId` or `Last-Event-ID`: a catch-up reconnect repeats at worst and never drops a stored notification because of it."
type Event {
  "The event object the producer wrote: envelope id, type, occurredAt and data."
  data: JSON!
  "Event id: the Kafka offset of the event plus one, in decimal; the cursor of a resume."
  id: String!
  "Event type name."
  type: String!
}

"The status of the event stream on the answering instance; 64-bit values are decimal strings."
type EventStreamStatus {
  "Whether the last read of the topic watermarks succeeded."
  brokerReachable: Boolean!
  "End of the topic at the last successful watermark read."
  endOffset: String
  "The tail of the IAM topic, which ends the streams whose access was revoked."
  iamEvents: IamEventsStatus!
  "Events between the position and the end of the topic."
  lag: String
  "Id of the last event read from the topic; null before the first read."
  position: String
  "Why the stream is not ready yet, only while starting."
  reason: String
  "Invalid records skipped by the reader."
  rejectedRecords: String!
  "Replays that reached their cap."
  replayCapped: String!
  "Jumps to the start of the topic because retention removed unread events."
  retentionLosses: String!
  "Life stage: starting, ready or shutting-down."
  state: String!
  "Number of open subscriptions served here."
  subscribers: Int!
  "Floor of the memory window."
  windowFirst: String
  "Id of the newest event held in the memory window."
  windowLast: String
}

"A subscribable event type."
type EventType {
  "Name of the event type."
  name: String!
}

"The status of the IAM tail; it names no user, session or record content."
type IamEventsStatus {
  "Streams ended by a revocation, those a remembered revocation ended at registration included."
  closedStreams: String!
  "End of the IAM topic at the last successful watermark read."
  endOffset: String
  "Records between the position and the end of the IAM topic; it may overstate the records left to read."
  lag: String
  "The next offset the tail reads; null before its first lookup."
  position: String
  "Why the tail is not plainly running, a fixed text; null when it runs."
  reason: String
  "Records of the IAM topic skipped as invalid."
  rejectedRecords: String!
  "Where the tail stands: disabled, starting, running or down."
  state: String!
}

"A scalar that can represent any JSON value."
scalar JSON

"Mutation root: the owner operations of the notification history."
type Mutation {
  "Deletes a notification of a user; a replay of its event does not bring it back."
  deleteNotification(id: ID!, userId: String!): Boolean!
  "Marks every notification of a user read."
  markAllNotificationsRead(userId: String!): Boolean!
  "Marks a notification of a user read; marking one that is read already succeeds."
  markNotificationRead(id: ID!, userId: String!): Boolean!
}

"A notification of the history: a stable type code and allow-listed parameters, never a sentence."
type Notification {
  "The id of the notification: the id of the event that made it."
  id: ID!
  "When the event occurred, RFC 3339 in UTC."
  occurredAt: String!
  "The allow-listed members of the event data: texts, numbers and booleans."
  parameters: JSON!
  "Whether the owner marked the notification read."
  read: Boolean!
  "The arrival cursor, valid as `after` for the view it was read in; null without a key."
  syncCursor: String
  "The stable type code of the event."
  type: String!
}

"One page of the history: newest first, or oldest arrival first in a catch-up."
type NotificationPage {
  "The notifications of the page."
  items: [Notification!]!
  "The cursor of the next page, null on the last page; in a catch-up the `after` of the next call."
  nextCursor: String
  "The cursor to store: the newest of the owner for a list, the one to resume from for a catch-up."
  resumeCursor: String
  "Whether a notification the client has not seen may be gone; always false for a list."
  retentionGap: Boolean!
}

"What a client can see of an owner: the tag of the state, the newest cursor and the unread count."
type NotificationState {
  "The strong tag of the state, quotes included; it changes whenever what a client can see changes."
  etag: String!
  "The cursor of the newest stored notification, null for a user who has none."
  newestCursor: String
  "Whether `ifNoneMatch` held the current tag; false when it is absent."
  unchanged: Boolean!
  "The exact number of the unread, not deleted notifications."
  unread: Int!
}

"Query root."
type Query {
  "Retrieves the status of the event stream on the answering instance."
  eventStreamStatus: EventStreamStatus!
  "Retrieves one page of the subscribable event types, in byte order of their names."
  eventTypes(itemsPerPage: Int! = 30, page: Int! = 1): [EventType!]!
  "Retrieves the state digest of a user; `unchanged` says whether `ifNoneMatch` holds the current tag."
  notificationState(ifNoneMatch: String, userId: String!): NotificationState!
  "Retrieves one page of the notifications of a user, newest first; with `after` or `since` a catch-up. An `after` is `0` or `n1.<16 hexadecimal digits>.<key>`, the key at most 9007199254740991."
  notifications(after: String, cursor: String, limit: Int! = 30, projectId: String, since: String, types: [String!], userId: String!, withoutProject: Boolean): NotificationPage!
  "Retrieves the exact number of the unread, not deleted notifications of a user."
  unreadNotificationCount(userId: String!): Int!
}

"Subscription root."
type Subscription {
  "Streams every event of the listed types (1 to 100 names) that is for the given userId and projectId (1 to 128 characters of A-Z a-z 0-9 . _ : -, both optional; an event that carries an id is delivered only when it matches, an event without one to everyone); with lastEventId or the Last-Event-ID header, every retained event after that id comes first (with notificationCursor, the stored notifications after that cursor are replayed whatever the id is, so a frame at or below the id may repeat, and the live part starts after the replay boundary: the events at or below it that the history does not keep are not replayed, so a client that needs them subscribes without notificationCursor; the id is a floor of the live events only while the stream is behind, and when it is above the replay boundary the live events between the boundary and the id may repeat, which the envelope id removes; the id 0 sets no floor); with notificationCursor (`0` or `n1.<16 hexadecimal digits>.<key>`, the key at most 9007199254740991; it needs userId), the notifications missed since that cursor come first, each with its cursor. The stream ends when IAM revokes the session or the access of the user (the gateway headers `X-IAM-*` name them); the client then reconnects with a fresh token."
  events(lastEventId: String, notificationCursor: String, projectId: String, types: [String!]!, userId: String): Event!
}

"Directs the executor to include this field or fragment only when the `if` argument is true."
directive @include(if: Boolean!) on FIELD | FRAGMENT_SPREAD | INLINE_FRAGMENT
"Directs the executor to skip this field or fragment when the `if` argument is true."
directive @skip(if: Boolean!) on FIELD | FRAGMENT_SPREAD | INLINE_FRAGMENT
schema {
  query: Query
  mutation: Mutation
  subscription: Subscription
}
"#;

#[test]
fn the_sdl_is_the_documented_schema() {
    assert_eq!(sdl(), EXPECTED_SDL);
}

#[test]
fn the_sdl_has_the_queries_the_mutations_of_the_history_and_the_one_subscription() {
    let text = sdl();

    assert!(text.contains("eventStreamStatus: EventStreamStatus!"));
    assert!(text.contains("eventTypes(itemsPerPage: Int! = 30, page: Int! = 1): [EventType!]!"));
    assert!(text.contains("type Subscription {"));
    assert!(text.contains(
        "events(lastEventId: String, notificationCursor: String, projectId: String, types: [String!]!, userId: String): Event!"
    ));
    assert!(text.contains(
        "notifications(after: String, cursor: String, limit: Int! = 30, projectId: String, since: String, types: [String!], userId: String!, withoutProject: Boolean): NotificationPage!"
    ));
    assert!(text.contains("unreadNotificationCount(userId: String!): Int!"));
    assert!(text.contains("type Mutation {"));
    for field in [
        "deleteNotification(id: ID!, userId: String!): Boolean!",
        "markAllNotificationsRead(userId: String!): Boolean!",
        "markNotificationRead(id: ID!, userId: String!): Boolean!",
    ] {
        assert!(text.contains(field), "the SDL lacks `{field}`");
    }
    assert!(text.contains(
        "schema {\n  query: Query\n  mutation: Mutation\n  subscription: Subscription\n}\n"
    ));
    for absent in ["node", "Connection", "input "] {
        assert!(!text.contains(absent), "the SDL contains `{absent}`");
    }
}

#[test]
fn every_description_is_one_line_and_no_argument_carries_one() {
    let text = sdl();

    assert!(!text.contains("\"\"\""), "a block description");
    let descriptions: Vec<&str> = text
        .lines()
        .filter(|line| line.trim_start().starts_with('"'))
        .collect();
    assert_eq!(descriptions.len(), 60);
    for line in descriptions {
        let quoted = line.trim_start();
        assert!(
            quoted.len() > 1 && quoted.ends_with('"'),
            "`{line}` spans lines"
        );
        assert!(
            line.len() - quoted.len() <= 2,
            "`{line}` is indented as an argument description"
        );
    }
    for line in text.lines().filter(|line| line.contains('(')) {
        assert!(line.contains(')'), "the signature `{line}` spans lines");
    }
}

#[test]
fn the_first_type_is_the_event_with_three_single_line_fields() {
    let text = sdl();

    let first = text
        .split("\n\n")
        .find(|block| block.lines().any(|line| line.starts_with("type ")))
        .unwrap();
    let mut lines = first.lines().skip_while(|line| !line.starts_with("type "));
    assert_eq!(lines.next(), Some("type Event {"));
    let fields: Vec<&str> = lines
        .filter(|line| line.starts_with("  ") && !line.trim_start().starts_with('"'))
        .collect();
    assert_eq!(
        fields,
        ["  data: JSON!", "  id: String!", "  type: String!"]
    );
    assert!(text.contains("type EventType {\n  \"Name of the event type.\"\n  name: String!\n}"));
    assert!(text.contains(
        "\"A scalar that can represent any JSON value.\"\nscalar JSON\n\n\"Mutation root: the owner operations of the notification history.\""
    ));
}

#[test]
fn twenty_generations_are_byte_identical() {
    let first = sdl();

    for _ in 0..20 {
        assert_eq!(sdl(), first);
    }
}

#[tokio::test]
async fn the_builder_gives_a_schema_with_a_query_root_and_a_mutation_root() {
    let schema: ApiSchema = builder().finish();

    let response = schema.execute(Request::new("{ query: __typename }")).await;
    let mutation = schema
        .execute(Request::new("mutation { mutation: __typename }"))
        .await;

    assert_eq!(
        response.data.into_json().unwrap(),
        serde_json::json!({ "query": "Query" })
    );
    assert!(mutation.errors.is_empty(), "{:?}", mutation.errors);
    assert_eq!(
        mutation.data.into_json().unwrap(),
        serde_json::json!({ "mutation": "Mutation" })
    );
}

#[tokio::test]
async fn the_refusal_schema_is_the_schema_before_the_mutation_root_with_the_same_limits() {
    let schema = refusal();

    let mutation = schema
        .execute(Request::new("mutation { mutation: __typename }"))
        .await;
    let query = schema.execute(Request::new("{ query: __typename }")).await;
    let too_complex = schema
        .execute(Request::new(aliases(MAX_COMPLEXITY + 1)))
        .await;
    let too_deep = schema.execute(Request::new(nested(MAX_DEPTH + 1))).await;

    assert!(mutation.data.into_json().unwrap().is_null());
    let mut messages: Vec<&str> = mutation
        .errors
        .iter()
        .map(|error| error.message.as_str())
        .collect();
    messages.dedup();
    assert_eq!(messages, ["Schema is not configured for mutations."]);
    assert_eq!(
        query.data.into_json().unwrap(),
        serde_json::json!({ "query": "Query" })
    );
    refused_with(&too_complex, "Query is too complex.");
    refused_with(&too_deep, "Query is nested too deep.");
}

#[tokio::test]
async fn the_builder_gives_a_schema_whose_subscription_root_is_the_event_stream() {
    let roots = execute(
        "{ __schema { queryType { name } mutationType { name } subscriptionType { name } } }",
    )
    .await;
    let fields = execute(
        "{ __type(name: \"Subscription\") { fields { name type { kind ofType { name } } } } }",
    )
    .await;
    let subscription = execute("subscription { events(types: [\"a\"]) { id } }").await;

    assert_eq!(
        roots.data.into_json().unwrap(),
        serde_json::json!({ "__schema": {
            "queryType": { "name": "Query" },
            "mutationType": { "name": "Mutation" },
            "subscriptionType": { "name": "Subscription" }
        } })
    );
    assert_eq!(
        fields.data.into_json().unwrap(),
        serde_json::json!({ "__type": { "fields": [
            { "name": "events", "type": { "kind": "NON_NULL", "ofType": { "name": "Event" } } }
        ] } })
    );
    refused_with(
        &subscription,
        "Subscriptions are not supported on this transport.",
    );
}

/// Executes `query` on the bounded schema within five seconds.
async fn execute(query: &str) -> Response {
    let schema: ApiSchema = builder().finish();
    tokio::time::timeout(Duration::from_secs(5), schema.execute(Request::new(query)))
        .await
        .expect("the query answers in time")
}

/// A `__type` selection whose deepest field sits at `depth`.
fn nested(depth: usize) -> String {
    let inner = depth.saturating_sub(2);
    format!(
        "{{ __type(name: \"Query\") {{ {}name{} }} }}",
        "ofType { ".repeat(inner),
        " }".repeat(inner)
    )
}

/// Aliased `__type` selections of exactly `complexity` (at least two): each counts two
/// (`__type` and `name`), and an odd total gives the first one a third field (`kind`).
fn aliases(complexity: usize) -> String {
    let odd = complexity % 2 == 1;
    let count = complexity / 2;
    let mut document = String::from("{ ");
    for n in 0..count {
        let extra = if odd && n == 0 { " kind" } else { "" };
        write!(document, "a{n}: __type(name: \"Query\") {{ name{extra} }} ").unwrap();
    }
    document.push('}');
    document
}

fn refused_with(response: &Response, message: &str) {
    assert!(
        response.data.clone().into_json().unwrap().is_null(),
        "data is absent"
    );
    let messages: Vec<&str> = response
        .errors
        .iter()
        .map(|error| error.message.as_str())
        .collect();
    assert_eq!(messages, [message]);
}

#[tokio::test]
async fn a_document_at_the_depth_limit_is_answered() {
    let response = execute(&nested(MAX_DEPTH)).await;

    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.into_json().unwrap(),
        serde_json::json!({ "__type": { "ofType": null } })
    );
}

#[tokio::test]
async fn a_document_one_level_deeper_than_the_limit_is_refused_without_data() {
    let response = execute(&nested(MAX_DEPTH + 1)).await;

    refused_with(&response, "Query is nested too deep.");
}

#[tokio::test]
async fn a_twenty_level_introspection_document_is_refused_without_data() {
    let response = execute(&nested(20)).await;

    refused_with(&response, "Query is nested too deep.");
}

#[tokio::test]
async fn a_document_at_the_complexity_limit_is_answered() {
    let response = execute(&aliases(MAX_COMPLEXITY)).await;

    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    assert_eq!(data.as_object().unwrap().len(), MAX_COMPLEXITY / 2);
    assert_eq!(data["a499"], serde_json::json!({ "name": "Query" }));
}

#[tokio::test]
async fn a_document_above_the_complexity_limit_is_refused_without_data() {
    let response = execute(&aliases(MAX_COMPLEXITY + 1)).await;

    refused_with(&response, "Query is too complex.");
}

#[tokio::test]
async fn the_standard_introspection_query_of_the_explorer_is_answered() {
    let response = execute(INTROSPECTION).await;

    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    assert_eq!(data["__schema"]["queryType"]["name"], "Query");
    assert_eq!(data["__schema"]["subscriptionType"]["name"], "Subscription");
    assert_eq!(data["__schema"]["mutationType"]["name"], "Mutation");
}

#[test]
fn the_limits_are_sixteen_levels_and_a_thousand_fields() {
    assert_eq!(MAX_DEPTH, 16);
    assert_eq!(MAX_COMPLEXITY, 1000);
}

/// The introspection query `GraphiQL` sends.
const INTROSPECTION: &str = "
query IntrospectionQuery {
  __schema {
    queryType { name }
    mutationType { name }
    subscriptionType { name }
    types { ...FullType }
    directives { name description locations args { ...InputValue } }
  }
}
fragment FullType on __Type {
  kind name description
  fields(includeDeprecated: true) {
    name description
    args { ...InputValue }
    type { ...TypeRef }
    isDeprecated deprecationReason
  }
  inputFields { ...InputValue }
  interfaces { ...TypeRef }
  enumValues(includeDeprecated: true) { name description isDeprecated deprecationReason }
  possibleTypes { ...TypeRef }
}
fragment InputValue on __InputValue {
  name description
  type { ...TypeRef }
  defaultValue
}
fragment TypeRef on __Type {
  kind name
  ofType { kind name ofType { kind name ofType { kind name ofType { kind name
    ofType { kind name ofType { kind name ofType { kind name ofType { kind name } } } } } } } }
}
";
