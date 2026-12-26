//! One event encoded once for every streaming transport (FR-6, FR-9, NFR-2).

use std::fmt::Write as _;
use std::sync::OnceLock;

use axum::body::Bytes;
use axum::extract::ws::Utf8Bytes;
use event_stream_domain::{
    CatchUpCursor, Cursor, EventType, ReplayedEvent, Scope, ScopeId, Sequence, StoredEvent,
};
use serde::Deserialize;

use crate::http::catch_up::Signal;

/// What the WebSocket text holds before the sequence: `{"id":"`.
const WS_ID: &str = r#"{"id":""#;

/// What the WebSocket text holds between the sequence and the type.
const WS_TYPE: &str = r#"","type":""#;

/// What the WebSocket text holds between the type and the event json.
const WS_DATA: &str = r#"","data":"#;

/// What the WebSocket text holds after the event json.
const WS_END: &str = "}";

/// What the SSE block holds before the sequence.
const SSE_ID: &str = "id: ";

/// What the SSE block holds between the sequence and the type.
const SSE_EVENT: &str = "\nevent: ";

/// What the SSE block holds between the type and the event json.
const SSE_DATA: &str = "\ndata: ";

/// What the SSE block holds after the event json: the end of the `data` line and the empty line
/// that ends the block.
const SSE_END: &str = "\n\n";

/// One event encoded once for every transport; the hub shares it between every subscriber of its
/// type.
#[derive(Debug)]
pub struct Frame {
    sequence: Sequence,
    beside: Option<Sequence>,
    event_type: EventType,
    user: Option<ScopeId>,
    sse: Bytes,
    json: Utf8Bytes,
    graphql: OnceLock<async_graphql::Value>,
}

impl Frame {
    /// Encodes the event for both byte transports, each into one buffer of its exact size.
    /// `StoredEvent::json` is compact JSON, so it is one `data` line; the id is a decimal number
    /// and the type name holds only `a-z0-9._-`, so neither holds a line break.
    #[must_use]
    pub fn encode(event: &StoredEvent) -> Self {
        Self {
            sequence: event.sequence,
            beside: None,
            event_type: event.event_type.clone(),
            user: event.scope.user.clone(),
            sse: Bytes::from(sse_block(event)),
            json: Utf8Bytes::from(ws_json(event)),
            graphql: OnceLock::new(),
        }
    }

    /// The frame of an event of another topic than the event topic (ADR 0035). Its wire id repeats
    /// `position`, the position of the stream it is written to, because its own sequence counts the
    /// offsets of the other topic and would be a wrong cursor.
    #[must_use]
    pub fn beside(event: &StoredEvent, position: Cursor) -> Self {
        let placed = StoredEvent {
            sequence: Sequence::from(position),
            ..event.clone()
        };
        Self {
            beside: Some(event.sequence),
            ..Self::encode(&placed)
        }
    }

    /// This frame with the wire id `position`; everything else stays, also its sequence in its own
    /// topic. The shared frame stays as it is.
    #[must_use]
    pub fn placed_at(&self, position: Cursor) -> Self {
        let sequence = Sequence::from(position);
        // The id is the first number of both texts, because no digit stands before it.
        let (old, new) = (self.id(), sequence.value().to_string());
        let sse = String::from_utf8_lossy(self.sse.as_ref()).replacen(old, &new, 1);
        Self {
            sequence,
            beside: self.beside,
            event_type: self.event_type.clone(),
            user: self.user.clone(),
            sse: Bytes::from(sse),
            json: Utf8Bytes::from(self.json.as_str().replacen(old, &new, 1)),
            graphql: self.graphql.clone(),
        }
    }

    /// The sequence in its own topic of a frame made by [`Frame::beside`]; `None` for every other
    /// frame.
    #[must_use]
    pub const fn sequence_beside(&self) -> Option<Sequence> {
        self.beside
    }

    /// The frame of a stored notification that a replay returned, written for the stream of
    /// `owner`: its event object is `{"id":..,"type":..,"occurredAt":..,"data":<stored
    /// parameters>,"cursor":..}` (decision D11) and its wire id is the arrival key. A stream whose
    /// view changed (decision D10) takes it with `with_cursor` false: the last member is left out.
    #[must_use]
    pub fn replayed(event: &ReplayedEvent, owner: &ScopeId, with_cursor: bool) -> Self {
        let cursor = if with_cursor {
            format!(r#","cursor":"{}""#, event.cursor)
        } else {
            String::new()
        };
        let json = format!(
            r#"{{"id":"{}","type":"{}","occurredAt":"{}","data":{}{}}}"#,
            event.id.hyphenated(),
            event.event_type.as_str(),
            event.occurred_at,
            event.parameters,
            cursor
        );
        Self::encode(&StoredEvent {
            sequence: event.wire_id,
            id: event.id,
            event_type: event.event_type.clone(),
            scope: Scope::new(Some(owner.clone()), event.project.clone()),
            json,
        })
    }

    /// The frame of a `CatchUp` signal: not an event, so no subscriber shares it; its sequence is
    /// [`Sequence::SIGNAL`] and its type [`EventType::signal`].
    #[must_use]
    pub fn signal(signal: &Signal) -> Self {
        Self {
            sequence: Sequence::SIGNAL,
            beside: None,
            event_type: EventType::signal(),
            user: None,
            sse: Bytes::from(signal.sse_block()),
            json: Utf8Bytes::from(signal.ws_text()),
            graphql: OnceLock::new(),
        }
    }

    /// This frame for one connection, with `"cursor":"<cursor>"` as the last member of its event
    /// object (decision D10). The shared frame stays as it is.
    #[must_use]
    pub fn with_cursor(&self, cursor: &CatchUpCursor) -> Self {
        let member = format!(r#""cursor":"{cursor}""#);
        let text = String::from_utf8_lossy(self.sse.as_ref());
        let sse = text
            .split_once(SSE_DATA)
            .and_then(|(head, rest)| {
                let object = rest.strip_suffix(SSE_END)?;
                Some(format!(
                    "{head}{SSE_DATA}{}{SSE_END}",
                    with_member(object, &member)
                ))
            })
            .unwrap_or_else(|| text.to_string());
        let json = self
            .json
            .as_str()
            .split_once(WS_DATA)
            .and_then(|(head, rest)| {
                let object = rest.strip_suffix(WS_END)?;
                Some(format!(
                    "{head}{WS_DATA}{}{WS_END}",
                    with_member(object, &member)
                ))
            })
            .unwrap_or_else(|| self.json.as_str().to_owned());
        Self {
            sequence: self.sequence,
            beside: self.beside,
            event_type: self.event_type.clone(),
            user: self.user.clone(),
            sse: Bytes::from(sse),
            json: Utf8Bytes::from(json),
            graphql: OnceLock::new(),
        }
    }

    /// This frame for a connection whose `Last-Event-ID` must not move over it: the SSE block
    /// without its `id` line (decision D10). The WebSocket text and the GraphQL object keep the
    /// id, which a client reads as data, and the GraphQL object that was already read is kept
    /// (it does not depend on the id line). The shared frame stays as it is.
    #[must_use]
    pub fn without_id(&self) -> Self {
        let block = self.sse.as_ref();
        let sse = block
            .strip_prefix(SSE_ID.as_bytes())
            .and_then(|rest| rest.iter().position(|byte| *byte == b'\n'))
            .map_or_else(
                || self.sse.clone(),
                |line| {
                    self.sse
                        .slice(SSE_ID.len().saturating_add(line).saturating_add(1)..)
                },
            );
        Self {
            sequence: self.sequence,
            beside: self.beside,
            event_type: self.event_type.clone(),
            user: self.user.clone(),
            sse,
            json: self.json.clone(),
            graphql: self.graphql.clone(),
        }
    }

    /// True when the SSE block starts with an `id` line, so that a browser's `Last-Event-ID`
    /// moves to this frame when it is written.
    #[must_use]
    pub fn carries_id(&self) -> bool {
        self.sse.starts_with(SSE_ID.as_bytes())
    }

    /// The user the event is for, if it names one.
    #[must_use]
    pub const fn user(&self) -> Option<&ScopeId> {
        self.user.as_ref()
    }

    /// The wire id of the event.
    #[must_use]
    pub const fn sequence(&self) -> Sequence {
        self.sequence
    }

    /// The type of the event.
    #[must_use]
    pub const fn event_type(&self) -> &EventType {
        &self.event_type
    }

    /// The finished SSE block: `id: <sequence>`, `event: <type>`, the event json as its one
    /// `data` line, then the empty line that ends the block.
    #[must_use]
    pub const fn sse(&self) -> &Bytes {
        &self.sse
    }

    /// The WebSocket text: `{"id":"<sequence>","type":"<type>","data":<event json>}`.
    #[must_use]
    pub const fn json(&self) -> &Utf8Bytes {
        &self.json
    }

    /// The wire id of the event in decimal, read from the WebSocket text, so it is written once.
    #[must_use]
    pub fn id(&self) -> &str {
        let end = WS_ID
            .len()
            .saturating_add(decimal_len(self.sequence.value()));
        self.json.as_str().get(WS_ID.len()..end).unwrap_or_default()
    }

    /// The event object as a GraphQL value, its members in the producer's order, read from the
    /// WebSocket text once by the first GraphQL subscriber and shared by every later one. A text
    /// that cannot be read gives `null`; [`Frame::encode`] never writes one, because it wraps the
    /// stored event's JSON.
    #[must_use]
    pub fn graphql_data(&self) -> &async_graphql::Value {
        self.graphql.get_or_init(|| {
            serde_json::from_str::<FrameData>(self.json.as_str())
                .map_or(async_graphql::Value::Null, |read| read.data)
        })
    }
}

/// The member `data` of a frame's WebSocket text; serde skips its members `id` and `type`.
#[derive(Debug, Deserialize)]
struct FrameData {
    /// The event object, its members in the producer's order whatever the features of
    /// `serde_json`.
    data: async_graphql::Value,
}

/// The compact JSON object `object` with `member` appended before its closing brace.
fn with_member(object: &str, member: &str) -> String {
    let Some(open) = object.strip_suffix('}') else {
        return object.to_owned();
    };
    let separator = if open.ends_with('{') { "" } else { "," };
    format!("{open}{separator}{member}}}")
}

/// The number of decimal digits of `value`.
pub(crate) const fn decimal_len(value: u64) -> usize {
    let mut rest = value;
    let mut digits = 1_usize;
    while rest >= 10 {
        rest /= 10;
        digits = digits.saturating_add(1);
    }
    digits
}

/// An empty text whose capacity is exactly the length of `parts` plus the digits of `sequence`
/// and the type and the json of the event.
fn text_for(event: &StoredEvent, parts: &[&str]) -> String {
    let fixed = parts
        .iter()
        .map(|part| part.len())
        .fold(0_usize, usize::saturating_add);
    String::with_capacity(
        fixed
            .saturating_add(decimal_len(event.sequence.value()))
            .saturating_add(event.event_type.as_str().len())
            .saturating_add(event.json.len()),
    )
}

/// Appends the decimal digits of `sequence`, without an intermediate text; writing into a
/// `String` never fails.
fn push_sequence(text: &mut String, sequence: Sequence) {
    write!(text, "{sequence}").unwrap_or_default();
}

/// The SSE block of an event, in a text of its exact size.
pub(crate) fn sse_block(event: &StoredEvent) -> String {
    let mut text = text_for(event, &[SSE_ID, SSE_EVENT, SSE_DATA, SSE_END]);
    text.push_str(SSE_ID);
    push_sequence(&mut text, event.sequence);
    text.push_str(SSE_EVENT);
    text.push_str(event.event_type.as_str());
    text.push_str(SSE_DATA);
    text.push_str(&event.json);
    text.push_str(SSE_END);
    text
}

/// The WebSocket frame of an event, in a text of its exact size: `{"id":"` + sequence +
/// `","type":"` + type + `","data":` + json + `}`. A type name holds only `a-z0-9._-` and a
/// sequence only digits, so neither needs escaping; the json is already encoded.
pub(crate) fn ws_json(event: &StoredEvent) -> String {
    let mut text = text_for(event, &[WS_ID, WS_TYPE, WS_DATA, WS_END]);
    text.push_str(WS_ID);
    push_sequence(&mut text, event.sequence);
    text.push_str(WS_TYPE);
    text.push_str(event.event_type.as_str());
    text.push_str(WS_DATA);
    text.push_str(&event.json);
    text.push_str(WS_END);
    text
}

/// The WebSocket error frame `{"error":"<reason>"}`. Every reason of the protocol is a fixed
/// ASCII text without a quote, a backslash or a control character, so it needs no escaping.
#[must_use]
pub fn error_json(reason: &str) -> String {
    format!(r#"{{"error":"{reason}"}}"#)
}

#[cfg(test)]
mod tests;
