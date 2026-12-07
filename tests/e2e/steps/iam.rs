//! The steps of the closure of streams on IAM events: the IAM topic of a scenario, the records
//! that a transactional producer commits to it, and the streams of the principals that must end
//! within 2 s or stay open.

use std::time::Duration;

use cucumber::gherkin::Step;
use cucumber::{given, then, when};

use crate::world::{AppWorld, Principal, Route, Transport, names};

/// The 2 s of the acceptance criterion, counted from the acknowledgement of the commit.
const BOUND: Duration = Duration::from_secs(2);

/// The cell of a table as a policy version: absent when the cell is empty.
fn version(cell: &str) -> Option<&str> {
    (!cell.is_empty()).then_some(cell)
}

#[given("a ready node with a topic and an IAM topic of its own")]
async fn node_with_iam_topic(world: &mut AppWorld) {
    world.start_ready_node_with_iam_topic(Some(1)).await;
}

#[given("a ready node with a topic of its own and an IAM topic that does not exist yet")]
async fn node_without_iam_topic(world: &mut AppWorld) {
    world.start_ready_node_with_iam_topic(None).await;
}

#[given(expr = "a ready node with a topic of its own and an IAM topic of {int} partitions")]
async fn node_with_partitioned_iam_topic(world: &mut AppWorld, partitions: i32) {
    world
        .start_ready_node_with_iam_topic(Some(partitions))
        .await;
}

#[given("the instant t0 is taken before the node starts")]
fn t0_is_taken(world: &mut AppWorld) {
    world.take_t0();
}

#[when("the IAM topic is created")]
async fn iam_topic_is_created(world: &mut AppWorld) {
    world.create_iam_topic().await;
}

#[given("these streams are open:")]
#[when("these streams are open:")]
async fn streams_are_open(world: &mut AppWorld, step: &Step) {
    let table = step.table.as_ref().expect("the step has a table");
    assert_eq!(
        table.rows[0],
        ["name", "transport", "user", "session", "version"],
        "the columns of the table"
    );
    for row in &table.rows[1..] {
        let principal = Principal {
            user: &row[2],
            session: &row[3],
            version: version(&row[4]),
        };
        world
            .open_principal_stream(&row[0], Transport::named(&row[1]), principal)
            .await;
    }
}

#[given(expr = "the stream was opened before t0 plus {int} seconds")]
#[then(expr = "the stream was opened before t0 plus {int} seconds")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn opened_before_t0_plus(world: &mut AppWorld, seconds: i64) {
    world.assert_before_t0_plus(seconds);
}

#[when(expr = "the revocation of the session {string} with the policy version {int} is committed")]
async fn session_revoked(world: &mut AppWorld, session: String, version: i64) {
    world.commit_session_revoked(&session, version, None).await;
}

#[when(
    expr = "the revocation of the session {string} with the policy version {int} is committed with a time {int} seconds before t0"
)]
async fn session_revoked_before_t0(
    world: &mut AppWorld,
    session: String,
    version: i64,
    seconds: i64,
) {
    world
        .commit_session_revoked(&session, version, Some(seconds))
        .await;
}

#[when(
    expr = "the cut-off of the tokens of the user {string} with the policy version {int} is committed"
)]
async fn user_cut_off(world: &mut AppWorld, user: String, version: i64) {
    world.commit_user_cut_off(&user, version).await;
}

#[when(
    expr = "the role event {string} of the {word} {string} with the policy version {int} is committed"
)]
async fn user_role_event(
    world: &mut AppWorld,
    event_type: String,
    kind: String,
    user: String,
    version: i64,
) {
    world
        .commit_user_role_event(&event_type, &kind, &user, version)
        .await;
}

#[when("a record that is not an envelope is committed to the IAM topic")]
async fn invalid_record(world: &mut AppWorld) {
    world.commit_invalid_iam_record().await;
}

#[when(expr = "the cut-off of every token with the policy version {int} is committed")]
async fn global_cut_off(world: &mut AppWorld, version: i64) {
    world.commit_global_cut_off(version).await;
}

#[then(expr = "the streams {string} end within 2 seconds of the commit")]
async fn streams_end(world: &mut AppWorld, list: String) {
    for name in names(&list) {
        world.assert_ends_after_commit(&name, BOUND).await;
    }
}

#[then(expr = "the streams {string} receive the produced event")]
async fn streams_receive(world: &mut AppWorld, list: String) {
    for name in names(&list) {
        world.assert_receives_last_produced(&name).await;
    }
}

#[when("the IAM tail has applied the last committed record")]
#[then("the IAM tail has applied the last committed record")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn iam_tail_applied(world: &mut AppWorld) {
    world.wait_until_iam_read().await;
}

#[then(expr = "the IAM tail of the node reports the state {string} with the reason {string}")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn iam_state_with_reason(world: &mut AppWorld, state: String, reason: String) {
    world.wait_for_iam_state(&state, Some(&reason)).await;
}

#[then(expr = "the IAM tail of the node reports the state {string}")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn iam_state(world: &mut AppWorld, state: String) {
    world.wait_for_iam_state(&state, None).await;
}

#[when(
    expr = "an SSE stream is opened for the user {string} in the session {string} with the policy version {int} on {string}"
)]
async fn sse_with_principal(
    world: &mut AppWorld,
    user: String,
    session: String,
    version: u64,
    path: String,
) {
    let version = version.to_string();
    let principal = Principal {
        user: &user,
        session: &session,
        version: Some(&version),
    };
    world.open_user_sse_as(&path, principal).await;
}

#[then("the SSE stream ends within 2 seconds of the commit without a CatchUp signal")]
async fn sse_ends_without_signal(world: &mut AppWorld) {
    world.read_sse_until_revoked(BOUND).await;
}

#[then(expr = "the SSE stream receives a notification whose cursor is stored as {string}")]
async fn cursor_stored(world: &mut AppWorld, name: String) {
    world.store_cursor_of_next_notification(&name).await;
}

#[then(expr = "the status of the node reports {int} rejected IAM record(s)")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn iam_rejected(world: &mut AppWorld, count: u64) {
    world.wait_for_iam_rejected(count).await;
}

/// Four principal headers whose values are all invalid: a kind that is neither `user` nor
/// `service`, an empty subject and session, and a policy version that is not a number.
const INVALID_PRINCIPAL: [(&str, &str); 4] = [
    ("x-iam-subject", ""),
    ("x-iam-subject-kind", "robot"),
    ("x-iam-session", ""),
    ("x-iam-policy-version", "abc"),
];

#[when("the GraphQL operation is sent as a plain JSON request with invalid principal headers:")]
async fn graphql_with_invalid_headers(world: &mut AppWorld, step: &Step) {
    let query = step
        .docstring
        .as_deref()
        .expect("the step has a doc string");
    let body = serde_json::json!({ "query": query }).to_string();
    let route = Route {
        headers: &INVALID_PRINCIPAL,
        content_type: Some("application/json"),
        ..Route::default()
    };
    world.send_with("POST", "/api/graphql", route, &body).await;
}

#[when(expr = "an SSE subscriber of {string} is opened with invalid principal headers")]
async fn sse_with_invalid_headers(world: &mut AppWorld, types: String) {
    world
        .open_sse_with(
            &format!("/api/events/stream?types={types}"),
            None,
            &INVALID_PRINCIPAL,
        )
        .await;
}
