//! The steps of the event stream: the node of a scenario and its topic, the records the scenario
//! writes, the status of the node, and the SSE and WebSocket clients that read the events.

use cucumber::gherkin::Step;
use cucumber::{given, then, when};
use serde_json::{Value, json};

use crate::world::{AppWorld, Produced, SseEvent};

/// The SSE frame of `event`: its id, its type and its event object.
fn sse_event(event: &Produced) -> SseEvent {
    SseEvent {
        id: Some(event.cursor.to_string()),
        event: Some(event.event_type.clone()),
        data: Some(event.object.clone()),
    }
}

/// The WebSocket text frame of `event`: its id as a string, its type and its event object.
fn websocket_frame(event: &Produced) -> String {
    format!(
        r#"{{"id":"{}","type":"{}","data":{}}}"#,
        event.cursor, event.event_type, event.object
    )
}

/// The query string of a subscription of `types` for `user_id` and `project_id`, each when given.
fn scoped_query(types: &str, user_id: Option<&str>, project_id: Option<&str>) -> String {
    let user = user_id.map_or_else(String::new, |id| format!("&userId={id}"));
    let project = project_id.map_or_else(String::new, |id| format!("&projectId={id}"));
    format!("types={types}{user}{project}")
}

/// The WebSocket command `action` for the one type `event_type`.
fn command(action: &str, event_type: &str) -> String {
    json!({"action": action, "types": [event_type]}).to_string()
}

/// The value goes to the argument of the serve command that reads the variable; a variable that
/// no argument reads, or that the suite sets itself, fails the scenario.
#[given(expr = "the environment variable {string} is set to {string}")]
#[expect(
    clippy::needless_pass_by_value,
    reason = "cucumber fixes the step signature"
)]
fn variable_is_set(world: &mut AppWorld, name: String, value: String) {
    world.set_variable(&name, &value);
}

#[given("a ready node with a topic of its own")]
async fn ready_node(world: &mut AppWorld) {
    world.start_ready_node().await;
}

#[given("a node whose topic does not exist yet")]
async fn node_without_topic(world: &mut AppWorld) {
    world.start_node_without_topic().await;
}

#[when(expr = "a(n) {string} event is produced")]
async fn event_is_produced(world: &mut AppWorld, event_type: String) {
    world.produce_event(&event_type).await;
}

#[when(expr = "{int} {string} events are produced")]
async fn events_are_produced(world: &mut AppWorld, count: usize, event_type: String) {
    for _ in 0..count {
        world.produce_event(&event_type).await;
    }
}

#[when("these events are produced:")]
async fn these_events_are_produced(world: &mut AppWorld, step: &Step) {
    let table = step.table.as_ref().expect("the step has a table");
    assert_eq!(table.rows[0], ["type"], "the table has the one column type");
    for row in &table.rows[1..] {
        world.produce_event(&row[0]).await;
    }
}

#[when(expr = "a(n) {string} event for the user {string} is produced")]
async fn event_for_a_user_is_produced(world: &mut AppWorld, event_type: String, user: String) {
    world
        .produce_scoped_event(&event_type, Some(&user), None)
        .await;
}

#[when(expr = "a(n) {string} event for the project {string} is produced")]
async fn event_for_a_project_is_produced(
    world: &mut AppWorld,
    event_type: String,
    project: String,
) {
    world
        .produce_scoped_event(&event_type, None, Some(&project))
        .await;
}

#[when(expr = "a(n) {string} event for the user {string} in the project {string} is produced")]
async fn event_for_a_user_in_a_project_is_produced(
    world: &mut AppWorld,
    event_type: String,
    user: String,
    project: String,
) {
    world
        .produce_scoped_event(&event_type, Some(&user), Some(&project))
        .await;
}

#[when(expr = "a record with an invalid {word} is produced")]
async fn record_with_an_invalid_scope_is_produced(world: &mut AppWorld, member: String) {
    world.produce_with_invalid_scope(&member).await;
}

#[when("a record that is not an event is produced")]
async fn invalid_record_is_produced(world: &mut AppWorld) {
    world.produce_invalid().await;
}

#[when("the node has read every produced event")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn node_has_read_every_event(world: &mut AppWorld) {
    world.wait_until_read().await;
}

#[then("the window of the node no longer holds the first produced event")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn window_no_longer_holds_the_first_event(world: &mut AppWorld) {
    let first = world
        .produced()
        .first()
        .expect("the scenario produced an event")
        .cursor;
    let floor = world.window_floor().await;
    assert!(
        floor >= first,
        "the window holds the events above {floor}, the first event is {first}"
    );
}

#[given(expr = "the status of the node reports {int} rejected record(s)")]
#[then(expr = "the status of the node reports {int} rejected record(s)")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn status_reports_rejected_records(world: &mut AppWorld, count: u64) {
    let expected = count.to_string();
    world
        .wait_for_status(&format!("{count} rejected records"), |status| {
            status.get("rejectedRecords").and_then(Value::as_str) == Some(expected.as_str())
        })
        .await;
}

#[given(expr = "the status of the node reports the state starting with the reason {string}")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn status_reports_starting_reason(world: &mut AppWorld, reason: String) {
    world
        .wait_for_status(
            &format!("the state starting with the reason {reason}"),
            |status| status["state"] == "starting" && status["reason"] == reason.as_str(),
        )
        .await;
}

#[given(expr = "an SSE subscriber of {string}")]
async fn sse_subscriber(world: &mut AppWorld, types: String) {
    world
        .open_sse(&format!("/api/events/stream?types={types}"), None)
        .await;
}

#[given(expr = "an SSE subscriber of {string} for the user {string}")]
async fn sse_subscriber_of_a_user(world: &mut AppWorld, types: String, user: String) {
    world.set_subscriber_scope(Some(&user), None);
    world
        .open_sse(
            &format!(
                "/api/events/stream?{}",
                scoped_query(&types, Some(&user), None)
            ),
            None,
        )
        .await;
}

#[given(expr = "an SSE subscriber of {string} for the project {string}")]
async fn sse_subscriber_of_a_project(world: &mut AppWorld, types: String, project: String) {
    world.set_subscriber_scope(None, Some(&project));
    world
        .open_sse(
            &format!(
                "/api/events/stream?{}",
                scoped_query(&types, None, Some(&project))
            ),
            None,
        )
        .await;
}

#[when(
    expr = "an SSE subscriber of {string} for the user {string} resumes from the id {string} in the query parameter lastEventId"
)]
async fn sse_subscriber_of_a_user_resumes(
    world: &mut AppWorld,
    types: String,
    user: String,
    id: String,
) {
    world.set_subscriber_scope(Some(&user), None);
    world
        .open_sse(
            &format!(
                "/api/events/stream?{}&lastEventId={id}",
                scoped_query(&types, Some(&user), None)
            ),
            None,
        )
        .await;
}

#[when(
    expr = "an SSE subscriber of {string} resumes from the id {string} in the query parameter lastEventId"
)]
async fn sse_subscriber_resumes(world: &mut AppWorld, types: String, id: String) {
    world
        .open_sse(
            &format!("/api/events/stream?types={types}&lastEventId={id}"),
            None,
        )
        .await;
}

#[when("the SSE subscriber disconnects")]
fn sse_subscriber_disconnects(world: &mut AppWorld) {
    world.disconnect_sse();
}

#[when("the SSE subscriber reconnects with the header Last-Event-ID of the last id it received")]
async fn sse_subscriber_reconnects(world: &mut AppWorld) {
    world.reconnect_sse().await;
}

#[then(
    expr = "the SSE subscriber receives the produced {string} events with their id, event and data fields"
)]
async fn sse_subscriber_receives(world: &mut AppWorld, event_type: String) {
    for expected in world.take_unchecked(&event_type) {
        assert_eq!(world.next_sse_event().await, sse_event(&expected));
    }
}

#[then(
    expr = "the SSE subscriber receives the produced {string} events that its scope admits with their id, event and data fields"
)]
async fn sse_subscriber_receives_admitted(world: &mut AppWorld, event_type: String) {
    for expected in world.take_admitted(&event_type) {
        assert_eq!(world.next_sse_event().await, sse_event(&expected));
    }
}

#[given(expr = "a second SSE subscriber of {string} for the user {string}")]
async fn second_sse_subscriber_of_a_user(world: &mut AppWorld, types: String, user: String) {
    world
        .open_second_sse(
            &format!(
                "/api/events/stream?{}",
                scoped_query(&types, Some(&user), None)
            ),
            Some(&user),
            None,
        )
        .await;
}

#[then(
    expr = "the first SSE subscriber receives the produced {string} events that its scope admits with their id, event and data fields"
)]
async fn first_sse_subscriber_receives_admitted(world: &mut AppWorld, event_type: String) {
    for expected in world.peek_admitted_by_first(&event_type) {
        assert_eq!(world.next_sse_event().await, sse_event(&expected));
    }
}

#[then(
    expr = "the second SSE subscriber receives the produced {string} events that its scope admits with their id, event and data fields"
)]
async fn second_sse_subscriber_receives_admitted(world: &mut AppWorld, event_type: String) {
    for expected in world.take_admitted_by_second(&event_type) {
        assert_eq!(world.next_second_sse_event().await, sse_event(&expected));
    }
}

#[given(expr = "a WebSocket of {string} for the user {string}")]
async fn websocket_of_a_user(world: &mut AppWorld, types: String, user: String) {
    world.set_subscriber_scope(Some(&user), None);
    world
        .open_websocket(&format!(
            "/api/events/ws?{}",
            scoped_query(&types, Some(&user), None)
        ))
        .await;
}

#[then(
    expr = "the WebSocket receives the produced {string} events that its scope admits as JSON text frames"
)]
async fn websocket_receives_admitted(world: &mut AppWorld, event_type: String) {
    for expected in world.take_admitted(&event_type) {
        assert_eq!(world.next_text().await, websocket_frame(&expected));
    }
}

#[given("a WebSocket without types")]
async fn websocket_without_types(world: &mut AppWorld) {
    world.open_websocket("/api/events/ws").await;
}

#[when(expr = "the WebSocket subscribes to {string}")]
async fn websocket_subscribes(world: &mut AppWorld, event_type: String) {
    world.send_command(command("subscribe", &event_type)).await;
}

#[when(expr = "the WebSocket unsubscribes from {string}")]
async fn websocket_unsubscribes(world: &mut AppWorld, event_type: String) {
    world
        .send_command(command("unsubscribe", &event_type))
        .await;
}

#[then(expr = "the WebSocket receives the produced {string} events as JSON text frames")]
async fn websocket_receives(world: &mut AppWorld, event_type: String) {
    for expected in world.take_unchecked(&event_type) {
        let text = world.next_text().await;
        assert!(
            serde_json::from_str::<Value>(&text).is_ok_and(|frame| frame.is_object()),
            "not a JSON object: {text}"
        );
        assert_eq!(text, websocket_frame(&expected));
    }
}
