//! What a block of an event stream and a text frame of a WebSocket mean: an event, a keep-alive or the end.

use serde_json::Value;

use crate::wire::StreamBlock;

/// The type of the signal that ends the replay of a catch-up connection.
pub(crate) const CATCH_UP: &str = "CatchUp";

/// The scope members of an event, as the producer wrote them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Scope {
    /// The `userId` member.
    pub(crate) user_id: Option<String>,
    /// The `projectId` member.
    pub(crate) project_id: Option<String>,
}

impl Scope {
    fn of(object: &Value) -> Self {
        let member = |name: &str| object.get(name).and_then(Value::as_str).map(str::to_owned);
        Self {
            user_id: member("userId"),
            project_id: member("projectId"),
        }
    }
}

/// One event that a client received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Frame {
    /// The id of the frame, the cursor of a resume.
    pub(crate) id: Option<String>,
    /// The type of the event; `CatchUp` for the marker of a catch-up.
    pub(crate) event_type: String,
    /// The scope members of the event object.
    pub(crate) scope: Scope,
    /// The event object.
    pub(crate) data: Value,
}

impl Frame {
    fn new(id: Option<String>, event_type: String, data: Value) -> Self {
        Self {
            id,
            event_type,
            scope: Scope::of(&data),
            data,
        }
    }

    /// Whether the frame is the signal that ends a replay (`CatchUp`).
    pub(crate) fn is_catch_up(&self) -> bool {
        self.event_type == CATCH_UP
    }

    /// The `status` of a `CatchUp` signal (`live`, `behind` or `reset`).
    pub(crate) fn status(&self) -> Option<&str> {
        self.data.get("status").and_then(Value::as_str)
    }

    /// The `cursor` member of the event object, or of the signal.
    pub(crate) fn cursor(&self) -> Option<&str> {
        self.data.get("cursor").and_then(Value::as_str)
    }

    /// The envelope id of the event object (`id` of `data`).
    pub(crate) fn envelope_id(&self) -> Option<&str> {
        self.data.get("id").and_then(Value::as_str)
    }
}

/// What the next thing on a stream is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Item {
    /// An event.
    Frame(Frame),
    /// A keep-alive comment or ping.
    KeepAlive,
    /// The stream ended: by the end of the body, a `complete` block or a close frame with `code`.
    Ended {
        /// The close code of a WebSocket, when the peer named one.
        close_code: Option<u16>,
        /// False when the stream was cut: a body that ended before its last chunk, a read that failed, a chunk that
        /// does not decode, or a WebSocket that ended with no close frame.
        clean: bool,
    },
}

/// The SSE route: the `id` and `event` fields and the event object as `data`.
pub(crate) fn sse_item(block: &StreamBlock) -> Result<Item, String> {
    if block.is_comment() {
        return Ok(Item::KeepAlive);
    }
    let event = block.event.clone().ok_or("a block has no `event` field")?;
    let text = block.data.as_deref().ok_or("a block has no `data` field")?;
    let data =
        serde_json::from_str(text).map_err(|error| format!("`data` is not JSON: {error}"))?;
    Ok(Item::Frame(Frame::new(block.id.clone(), event, data)))
}

/// The GraphQL path: `next` blocks that carry an execution result, and a `complete` block.
pub(crate) fn graphql_item(block: &StreamBlock) -> Result<Item, String> {
    if block.is_comment() {
        return Ok(Item::KeepAlive);
    }
    match block.event.as_deref() {
        Some("complete") => Ok(Item::Ended {
            close_code: None,
            clean: true,
        }),
        Some("next") => graphql_result(block),
        other => Err(format!("a block of the event {other:?}")),
    }
}

fn graphql_result(block: &StreamBlock) -> Result<Item, String> {
    let text = block.data.as_deref().ok_or("a block has no `data` field")?;
    let result: Value =
        serde_json::from_str(text).map_err(|error| format!("`data` is not JSON: {error}"))?;
    if let Some(errors) = result.get("errors") {
        return Err(format!("the subscription answered errors: {errors}"));
    }
    let event = result
        .pointer("/data/events")
        .ok_or("the result has no `data.events`")?;
    frame_of(event).map(Item::Frame)
}

/// A WebSocket text frame: the object `{"id", "type", "data"}`.
pub(crate) fn text_item(text: &str) -> Result<Item, String> {
    let value: Value =
        serde_json::from_str(text).map_err(|error| format!("a text frame is not JSON: {error}"))?;
    // The signal of a catch-up connection is `{"catchUp": {"status": ..}}`, the same data as the `CatchUp` block of
    // the other transports.
    if let Some(signal) = value.get("catchUp") {
        return Ok(Item::Frame(Frame::new(
            None,
            CATCH_UP.to_owned(),
            signal.clone(),
        )));
    }
    frame_of(&value).map(Item::Frame)
}

/// The frame of an object with `id`, `type` and `data` members.
fn frame_of(object: &Value) -> Result<Frame, String> {
    let event_type = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or("the event has no `type`")?
        .to_owned();
    let id = object.get("id").and_then(Value::as_str).map(str::to_owned);
    let data = object
        .get("data")
        .cloned()
        .ok_or("the event has no `data`")?;
    Ok(Frame::new(id, event_type, data))
}
