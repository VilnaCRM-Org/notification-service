//! The steps of the notification history: the notifications a scenario writes, the requests of an
//! owner and what the history answers.

use cucumber::gherkin::Step;
use cucumber::{given, then, when};
use serde_json::Value;

use crate::world::AppWorld;

/// The number in the cell `cell` of a table.
fn number(cell: &str) -> u64 {
    cell.parse().expect("a number")
}

#[given(expr = "the notification history keeps {string} with the members {string}")]
#[expect(
    clippy::needless_pass_by_value,
    reason = "cucumber fixes the step signature"
)]
fn history_keeps(world: &mut AppWorld, event_type: String, members: String) {
    world.keep_in_history(&event_type, &members);
}

#[given(expr = "the owners {string} lie on three different masters")]
#[expect(
    clippy::needless_pass_by_value,
    reason = "cucumber fixes the step signature"
)]
fn owners_on_masters(world: &mut AppWorld, aliases: String) {
    let aliases: Vec<&str> = aliases.split(',').map(str::trim).collect();
    world.place_on_masters(&aliases);
}

#[when(
    expr = "the notification {int} of type {string} of the user {string} is produced as if it occurred {int} seconds ago"
)]
async fn produced_seconds_ago(
    world: &mut AppWorld,
    number: u64,
    event_type: String,
    user: String,
    seconds: i64,
) {
    world
        .insert_notification(number, &event_type, &user, seconds)
        .await;
}

#[when("these notifications are produced:")]
async fn notifications_are_produced(world: &mut AppWorld, step: &Step) {
    let table = step.table.as_ref().expect("the step has a table");
    assert_eq!(
        table.rows[0],
        ["number", "type", "user", "data"],
        "the table has the columns number, type, user and data"
    );
    for row in &table.rows[1..] {
        world
            .produce_notification(number(&row[0]), &row[1], &row[2], &row[3])
            .await;
    }
}

#[when(expr = "{int} {string} notifications of the user {string} are produced")]
async fn notifications_in_bulk(world: &mut AppWorld, count: u64, event_type: String, user: String) {
    for number in 1..=count {
        let data = format!(r#"{{"orderId":"{number}"}}"#);
        world
            .produce_notification(number, &event_type, &user, &data)
            .await;
    }
}

#[when(expr = "the history of the user {string} lists {int} notification(s)")]
#[then(expr = "the history of the user {string} lists {int} notification(s)")]
async fn history_lists(world: &mut AppWorld, user: String, count: usize) {
    world.wait_for_listed(&user, count).await;
}

#[when(expr = "the history of the user {string} lists exactly the numbers {string}")]
async fn history_lists_numbers(world: &mut AppWorld, user: String, numbers: String) {
    let numbers: Vec<u64> = numbers.split(',').map(|part| number(part.trim())).collect();
    world.wait_for_listed_numbers(&user, &numbers).await;
}

#[when(expr = "the user {string} sends {word} to {string}")]
async fn user_sends(world: &mut AppWorld, user: String, method: String, path: String) {
    world.send_as(&user, &method, &path).await;
}

#[when(expr = "the user {string} reads the next page of {int}")]
async fn user_reads_next_page(world: &mut AppWorld, user: String, limit: u32) {
    world.read_next_page(&user, limit).await;
}

#[when("the listed notifications are collected")]
fn listed_are_collected(world: &mut AppWorld) {
    world.collect_listed();
}

#[then(expr = "the listed notifications are the numbers {string}")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
#[expect(
    clippy::needless_pass_by_value,
    reason = "cucumber fixes the step signature"
)]
fn listed_are(world: &mut AppWorld, numbers: String) {
    let expected = AppWorld::ids_of(numbers.split(',').map(|part| number(part.trim())));
    assert_eq!(world.listed_ids(), expected);
}

#[then(expr = "the collected notifications are the numbers {int} down to {int}")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn collected_are(world: &mut AppWorld, from: u64, to: u64) {
    let expected = AppWorld::ids_of((to..=from).rev());
    assert_eq!(world.collected(), expected);
}

#[then(expr = "the first listed notification has the parameters {string}")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
#[expect(
    clippy::needless_pass_by_value,
    reason = "cucumber fixes the step signature"
)]
fn first_has_parameters(world: &mut AppWorld, parameters: String) {
    let expected: Value = serde_json::from_str(&parameters).expect("the parameters are JSON");
    let json = world.reply().json();
    assert_eq!(json["items"][0]["parameters"], expected, "body: {json}");
}

#[then(expr = "the unread count of the user {string} is {int}")]
async fn unread_count_is(world: &mut AppWorld, user: String, expected: u64) {
    assert_eq!(world.unread_count_of(&user).await, expected);
}

#[then("the response body is the body of the response before")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn body_is_the_previous(world: &mut AppWorld) {
    assert_eq!(world.reply().body, world.previous_body());
}

#[given(expr = "an SSE subscriber of {string} for the scenario user {string}")]
#[when(expr = "an SSE subscriber of {string} for the scenario user {string}")]
async fn sse_subscriber_of_scenario_user(world: &mut AppWorld, event_type: String, user: String) {
    world.open_user_sse(&event_type, &user).await;
}

#[then(expr = "the SSE subscriber receives the unread count {int}")]
async fn sse_subscriber_receives_unread(world: &mut AppWorld, unread: u64) {
    world.expect_unread_event(unread).await;
}
