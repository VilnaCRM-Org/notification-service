//! The steps of the catch-up of a notification client: a second node, the cursors and tags a
//! scenario stores, the pages of REST and GraphQL and the notification-cursor streams.

use cucumber::gherkin::Step;
use cucumber::{given, then, when};

use crate::world::{AppWorld, InProject, Route};

/// The numbers of a cell such as `"6, 7, 8"`.
fn numbers(text: &str) -> Vec<u64> {
    text.split(',')
        .map(|part| part.trim().parse().expect("a number"))
        .collect()
}

/// True when `node` names the second node; the first is named `first`.
fn is_second(node: &str) -> bool {
    match node {
        "first" => false,
        "second" => true,
        other => panic!("no node is named {other:?}: first or second"),
    }
}

#[given("a second node reads the same topic with the same settings")]
async fn second_node(world: &mut AppWorld) {
    world.start_second_node().await;
}

#[when(expr = "the user {string} sends {word} to {string} on the {word} node")]
async fn user_sends_on_node(
    world: &mut AppWorld,
    user: String,
    method: String,
    path: String,
    node: String,
) {
    world
        .send_as_with(
            &user,
            &method,
            &path,
            Route {
                second: is_second(&node),
                ..Route::default()
            },
        )
        .await;
}

#[when(expr = "the resume cursor of the response is stored as {string}")]
#[expect(
    clippy::needless_pass_by_value,
    reason = "cucumber fixes the step signature"
)]
fn store_resume_cursor(world: &mut AppWorld, name: String) {
    world.store_resume_cursor(&name);
}

#[when(expr = "the ETag of the response is remembered")]
fn remember_tag(world: &mut AppWorld) {
    world.remember_tag();
}

#[then("the ETag of the response differs from the remembered one")]
fn tag_differs(world: &mut AppWorld) {
    world.tag_differs_and_remember();
}

#[when(expr = "the user {string} sends {word} to {string} with the remembered ETag")]
async fn user_sends_with_tag(world: &mut AppWorld, user: String, method: String, path: String) {
    let tag = world.remembered_tag();
    world
        .send_as_with(
            &user,
            &method,
            &path,
            Route {
                headers: &[("if-none-match", &tag)],
                ..Route::default()
            },
        )
        .await;
}

#[then("the response body is empty")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn body_is_empty(world: &mut AppWorld) {
    assert_eq!(world.reply().body, "");
}

#[then(expr = "the JSON member {string} of the response is {word}")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
#[expect(
    clippy::needless_pass_by_value,
    reason = "cucumber fixes the step signature"
)]
fn json_member_is(world: &mut AppWorld, member: String, expected: String) {
    let json = world.reply().json();
    assert_eq!(json[member.as_str()].to_string(), expected, "body: {json}");
}

#[when("the response is remembered as the REST page")]
fn remember_page(world: &mut AppWorld) {
    world.remember_page();
}

#[when(expr = "the user {string} sends the GraphQL query:")]
async fn graphql_query(world: &mut AppWorld, step: &Step, user: String) {
    let document = step
        .docstring
        .as_deref()
        .expect("the step has a doc string");
    world.send_graphql_as(&user, document).await;
}

#[then("the GraphQL page equals the REST page")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn graphql_equals_rest(world: &mut AppWorld) {
    world.assert_graphql_page_is_remembered("notifications");
}

#[when("these notifications of projects are produced:")]
async fn produced_in_projects(world: &mut AppWorld, step: &Step) {
    let table = step.table.as_ref().expect("the step has a table");
    assert_eq!(
        table.rows[0],
        ["number", "type", "user", "project", "data"],
        "the table has the columns number, type, user, project and data"
    );
    for row in &table.rows[1..] {
        let number = row[0].parse().expect("a number");
        world
            .produce_notification_in_project(&InProject {
                number,
                event_type: &row[1],
                user: &row[2],
                project: &row[3],
                data: &row[4],
            })
            .await;
    }
}

#[when(expr = "an SSE stream is opened for the user {string} on {string}")]
async fn stream_for_user(world: &mut AppWorld, user: String, path: String) {
    world.open_user_sse_at(&user, &path).await;
}

#[then(expr = "the SSE stream receives the CatchUp signal with the status {string}")]
async fn receives_signal(world: &mut AppWorld, status: String) {
    world.expect_signal(&status).await;
}

#[then(expr = "the SSE stream receives exactly the notifications {string} once")]
async fn receives_once(world: &mut AppWorld, wanted: String) {
    let numbers = numbers(&wanted);
    let ids = world.read_notifications(numbers.len()).await;
    AppWorld::assert_once(&ids, &numbers);
}

#[then(expr = "the memory window of the node has passed the first {int} records")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn window_passed(world: &mut AppWorld, floor: u64) {
    world.expect_window_past(floor).await;
}
