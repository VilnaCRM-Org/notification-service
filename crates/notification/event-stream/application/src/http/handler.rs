//! REST handlers of the event stream, and the use-case calls that the GraphQL resolvers share.
//!
//! Besides the problem-aware extractors the streaming routes take the `HeaderMap` for the
//! `Last-Event-ID` header, and the WebSocket route takes the result of the upgrade extractor;
//! neither can be rejected (the recorded exception of the streaming routes).

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::sync::Arc;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::ws::rejection::{
    ConnectionNotUpgradable, InvalidConnectionHeader, WebSocketUpgradeRejection,
};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, HeaderName};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse as _, Response};
use event_stream_domain::{EventType, Scope, StreamIdentity, Transport};
use futures_util::stream::{self, StreamExt as _};
use shared_application::http::{Problem, ValidatedQuery};
use shared_domain::InvalidPageRequest;

use super::EventStreamState;
use super::catch_up::{CatchUpFeed, CatchUpRequest, FeedItem};
use super::dto::{
    CursorFault, CursorHeader, EXAMPLE_CURSOR, EXAMPLE_EVENT, EXAMPLE_TYPE,
    EventStreamStatusResponse, EventTypeResponse, HandshakeHeaders, ListEventTypesParams,
    PrincipalHeaders, SseStreamFrame, StreamParams, TypesError, WsParams, cursor_conflict_problem,
    parse_cursor, parse_notification_cursor, parse_scope, parse_types, types_problem,
};
use super::frame::Frame;
use super::hub::HubError;
use super::identity::read_identity;
use super::keep_alive::with_keep_alive;
use super::session::Session;
use super::socket;
use super::subscription::{Subscription, SubscriptionRequest, log_replay_failed};
use crate::error::EventStreamError;
use crate::query::EventTypeView;

/// The response header that keeps a proxy from holding frames and keep-alives back (FR-5).
const X_ACCEL_BUFFERING: HeaderName = HeaderName::from_static("x-accel-buffering");

/// The largest inbound WebSocket message and the largest inbound frame, in bytes (FR-11, NFR-9);
/// a frame whose header declares more ends the connection before its payload is buffered.
pub(crate) const MAX_MESSAGE_BYTES: usize = 32_768;

/// The read buffer of a WebSocket connection, in bytes (NFR-9).
pub(crate) const READ_BUFFER_BYTES: usize = 4_096;

/// The size above which a WebSocket connection writes its buffered frames to the socket, in bytes:
/// that of a write batch of the pump ([`socket::MAX_BATCH_BYTES`]), so the frames of a batch
/// reach the peer in one write.
pub(crate) const WRITE_BUFFER_BYTES: usize = 16_384;

/// The largest WebSocket frame the pump writes, in bytes: the text of an event at the upper bound
/// of `EVENT_MAX_DATA_BYTES` (1 MiB), plus its id, its type of at most 128 characters, the wrapper
/// and the frame header, which together stay well within 1 KiB. Pings and close frames are
/// smaller.
pub(crate) const MAX_FRAME_BYTES: usize = 1_048_576 + 1_024;

/// The most a WebSocket connection buffers, in bytes: the write buffer and the frame that crosses
/// it. Tungstenite writes the buffer out once it passes [`WRITE_BUFFER_BYTES`], and the next feed
/// waits until it is written, so the buffer never holds more and no write the pump makes is
/// refused for size; a peer that reads too slowly misses the write deadline instead (FR-24). What
/// stays allocated after a burst is the write buffer plus the largest frame sent (NFR-9).
pub(crate) const MAX_WRITE_BUFFER_BYTES: usize = WRITE_BUFFER_BYTES + MAX_FRAME_BYTES;

/// The size up to which the SSE stream joins the frames that are ready into one chunk, in bytes;
/// the frame that crosses it is the last of its chunk.
pub(crate) const MAX_CHUNK_BYTES: usize = 32_768;

/// The description of the event stream of the SSE route.
const STREAM_OPENED: &str = "The event stream: one frame per event of the listed types, in \
    strictly increasing id order with gaps (a `notification.unread-count` event may repeat an id, see `id`), and the comment line `:` followed by an empty line \
    when no frame was written for `STREAM_KEEP_ALIVE`. The schema describes one frame: an event, or the `CatchUp` signal (`event: CatchUp`, no `id` line) that follows the replay of `notificationCursor`. The \
    response stays open; it ends without a final frame when the node shuts down, when a replay \
    below the memory window cannot read Kafka or when IAM revokes the session or the access of the user (the gateway headers `X-IAM-*` name them), and the client then reconnects with its last id; the gateway refuses a revoked token.";

/// The description of the 400 problem of the SSE route.
const STREAM_BAD_REQUEST: &str = "The query string cannot be read (`types` missing, or a \
    parameter given twice), or the cursor is not a decimal unsigned 64-bit integer; the detail \
    names the parameter or the carrier of the cursor.";

/// The description of the 400 problem of the WebSocket route.
const WS_BAD_REQUEST: &str = "The query string cannot be read (a parameter given twice), the \
    cursor is not a decimal unsigned 64-bit integer, or the request is not a valid upgrade: a \
    handshake header is missing or holds a value the upgrade refuses. The detail names the \
    parameter, the carrier of the cursor or the header.";

/// The description of the 422 problem of both streaming routes.
const TYPES_INVALID: &str = "`types` is empty or holds an empty name (`required`), a name that \
    is not an event type name (`length` or `pattern`), or more than 100 distinct names \
    (`max_items`): one violation on `types`. Or `userId` or `projectId` is not a scope id of 1 \
    to 128 characters matching `^[A-Za-z0-9._:-]+$` (`length` or `pattern`): one violation on \
    each faulty parameter. Or `notificationCursor` is no cursor (`format`), the violation `required` \
    on a missing `userId` beside it comes with it. A violation never echoes a value of the \
    request.";

/// The description of the 409 problem of both streaming routes.
const CURSOR_CONFLICT: &str = "`notificationCursor` is a cursor and `userId` is missing beside it \
    (`required`): the parameters are valid one by one and refused together, after the checks of \
    the single parameters. The body is the validation problem with one violation; it never \
    echoes a value of the request.";

/// The description of the 503 problem of both streaming routes.
const NODE_UNAVAILABLE: &str = "The notification history is disabled and the request names \
    `notificationCursor` (`the notification catch-up is unavailable`), or the node is shutting \
    down, starting, or at its subscriber capacity, in this precedence; safe to retry on any node.";

/// The description of the 403 problem of the WebSocket route.
const ORIGIN_REFUSED: &str = "The handshake carries an `Origin` that `CORS_ALLOWED_ORIGINS` \
    does not allow; no subscriber is registered.";

/// The description of the 426 problem of the WebSocket route.
const NOT_UPGRADABLE_TEXT: &str =
    "A valid handshake on a connection that cannot be upgraded; no subscriber stays registered.";

/// The description of the 101 answer of the WebSocket route: the frames of both directions.
const WS_UPGRADED: &str = r#"Switching Protocols: the connection is a WebSocket.

**Server frames.** One text frame per event of the connection's types, in strictly increasing id order (a `notification.unread-count` event may repeat the id before it or carry `0`: apply it, never drop it by its id): `{"id":"<event id>","type":"<event type>","data":<event object>}`, the id a decimal string and the event object that of the SSE frame. For example:

`{"id":"1043","type":"load.test","data":{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"load.test","occurredAt":"2026-11-14T10:00:00Z","data":{"run":1}}}`

The connection closes with the close code 1008 when IAM revokes the session or the access of the user (the gateway headers `X-IAM-*` name them); the client then reconnects with a fresh token. An invalid command is answered with one error frame `{"error":"<reason>"}` and changes nothing, for example `{"error":"invalid command"}`. The server sends a ping every `STREAM_KEEP_ALIVE`; a frame larger than 32 768 bytes ends the connection.

**Catch-up.** With `notificationCursor` the frames of the missed notifications come first, each event object with its `cursor`, then one text frame `{"catchUp":{"status":"live","retentionGap":false,"cursor":"..."}}`; `{"catchUp":{"status":"behind","cursor":"..."}}` says that the history is behind and the connection goes on live without cursors; `{"catchUp":{"status":"reset"}}` says that the cursor is unknown and is followed by the close code 1000. A store that cannot be read closes with 1011. The `cursor` of the live frames stops with the first command, and after a command the signal cursor belongs to the opening view: a client whose view changed lists from scratch.

**Client commands.** Text frames of at most 16 384 bytes that add or remove types, each with 1 to 100 distinct names; a valid command gets no answer. For example:

`{"action":"subscribe","types":["load.test"]}`

`{"action":"unsubscribe","types":["load.test"]}`"#;

/// The detail of the 400 problem of the catalog, here the answer to `page=abc`: the text of the
/// query-string rejection.
const UNREADABLE_PAGE_DETAIL: &str =
    "Failed to deserialize query string: page: invalid digit found in string";

/// Reads one page of the catalog for the parameters.
pub(crate) async fn list_types(
    state: &EventStreamState,
    params: ListEventTypesParams,
) -> Result<Vec<EventTypeView>, Problem> {
    Ok(state.query_bus.ask(params.into_query()).await?)
}

/// Retrieves the collection of `EventType` resources.
///
/// # Errors
///
/// The 422 problem for a page or a page size outside its bounds.
#[utoipa::path(
    get,
    path = "/event-types",
    operation_id = "api_event_types_get",
    tag = "EventStream",
    summary = "Retrieves the collection of EventType resources.",
    description = "Returns one page of the subscribable event types, in byte order of their names.",
    params(ListEventTypesParams),
    responses(
        (status = 200, description = "EventType collection", body = Vec<EventTypeResponse>,
            example = json!([{"name": EXAMPLE_TYPE}, {"name": "user.created"}])),
        (status = 400, description = "Invalid query parameter.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::BAD_REQUEST).with_detail(UNREADABLE_PAGE_DETAIL))),
        (status = 422, description = "Validation failed.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(EventStreamError::InvalidPage(InvalidPageRequest::ItemsPerPage)))),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn list_event_types(
    State(state): State<EventStreamState>,
    ValidatedQuery(params): ValidatedQuery<ListEventTypesParams>,
) -> Result<Json<Vec<EventTypeResponse>>, Problem> {
    let views = list_types(&state, params).await?;
    Ok(Json(
        views.into_iter().map(EventTypeResponse::from).collect(),
    ))
}

/// Retrieves the status of the event stream on the answering instance.
#[utoipa::path(
    get,
    path = "/events/status",
    operation_id = "api_events_status_get",
    tag = "EventStream",
    summary = "Retrieves the event stream status.",
    description = "Returns how far the answering instance has read the event topic, its memory window and its subscribers. It reads only the state the instance holds and answers in every life stage.",
    responses(
        (status = 200, description = "EventStreamStatus resource", body = EventStreamStatusResponse,
            example = json!({
                "state": "ready", "reason": null, "brokerReachable": true, "position": EXAMPLE_CURSOR,
                "endOffset": EXAMPLE_CURSOR, "lag": "0", "windowFirst": "0", "windowLast": EXAMPLE_CURSOR,
                "subscribers": 2, "rejectedRecords": "0", "retentionLosses": "0", "replayCapped": "0",
                "iamEvents": {
                    "state": "running", "reason": null, "position": EXAMPLE_CURSOR, "endOffset": EXAMPLE_CURSOR,
                    "lag": "0", "rejectedRecords": "0", "closedStreams": "0"
                }
            })),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn event_stream_status(
    State(state): State<EventStreamState>,
) -> Json<EventStreamStatusResponse> {
    Json(state.status.snapshot().into())
}

/// Opens a `text/event-stream` subscription of the listed event types (FR-5 to FR-7).
///
/// It resumes from the cursor of the `Last-Event-ID` header or the `lastEventId` parameter
/// (FR-12), and delivers only the events whose scope reaches the `userId` and `projectId` of the
/// request. The types are checked first, then the scope, then the cursor, then the hub takes the
/// subscriber (FR-16, FR-25); no answer depends on a broker read.
///
/// # Errors
///
/// The 400 problem of a missing `types` or an invalid cursor, the 422 problem of invalid types or
/// an invalid scope, the 409 problem of a notification cursor without a user, then the 503 problem
/// of a node that is shutting down, starting or at its cap.
#[utoipa::path(
    get,
    path = "/events/stream",
    operation_id = "api_events_stream_get",
    tag = "EventStream",
    summary = "Opens an event stream of the listed event types.",
    description = "Opens a Server-Sent Events stream that delivers every event of the listed types as one frame, in increasing id order (a `notification.unread-count` event may repeat an id or carry `0`: never drop it by its id): after the cursor of `Last-Event-ID` or `lastEventId` when one is given, live otherwise (a catch-up connection, one with `notificationCursor`, also replays the stored notifications of the user after that cursor whatever the id is, so a frame at or below the id may repeat, and its guarantee covers the stored notifications only: the events at or below the replay boundary that the history does not keep are not replayed, so a client that needs them opens a stream without `notificationCursor`). The checks run in this order: the query string (400), the types (422), the scope `userId` and `projectId` (422), the cursor (400), the notification cursor (422 for a cursor that is no cursor, 409 for one without `userId`), the history (503), the node (503); no answer depends on a broker read. docs/streaming-protocol.md describes the protocol.",
    params(StreamParams, CursorHeader, PrincipalHeaders),
    responses(
        (status = 200, description = STREAM_OPENED, body = SseStreamFrame, content_type = "text/event-stream",
            headers(
                ("cache-control" = String, description = "Always `no-cache`."),
                ("x-accel-buffering" = String, description = "Always `no`, so that a proxy does not hold frames and keep-alives back."),
            ),
            example = json!({"event": EXAMPLE_TYPE, "id": EXAMPLE_CURSOR, "data": EXAMPLE_EVENT})),
        (status = 400, description = STREAM_BAD_REQUEST, body = Problem, content_type = "application/problem+json",
            example = json!(CursorFault::PARAMETER.bad_request())),
        (status = 422, description = TYPES_INVALID, body = Problem, content_type = "application/problem+json",
            example = json!(types_problem(TypesError::Blank))),
        (status = 409, description = CURSOR_CONFLICT, body = Problem, content_type = "application/problem+json",
            example = json!(cursor_conflict_problem())),
        (status = 503, description = NODE_UNAVAILABLE, body = Problem, content_type = "application/problem+json",
            example = json!(starting_problem())),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn stream(
    State(state): State<EventStreamState>,
    headers: HeaderMap,
    ValidatedQuery(params): ValidatedQuery<StreamParams>,
) -> Result<Response, Problem> {
    let types = parse_types(&params.types)?;
    let scope = parse_scope(params.user_id.as_deref(), params.project_id.as_deref())?;
    let cursor = parse_cursor(&headers, params.last_event_id.as_deref())?;
    let catch_up = parse_notification_cursor(&scope, params.notification_cursor.as_deref())?;
    let (identity, invalid) = read_identity(&headers);
    let keep_alive = state.settings.keep_alive;
    let chunks = if let Some((owner, notification_cursor)) = catch_up {
        let request = CatchUpRequest::new(owner, &types, &scope, notification_cursor, cursor);
        let feed = open_feed(&state, Transport::Sse, (types, scope, identity), request)?;
        with_keep_alive(stream::unfold(feed, next_feed_chunk), keep_alive).boxed()
    } else {
        let subscription = state.subscriptions.open(SubscriptionRequest {
            types,
            cursor,
            transport: Transport::Sse,
            scope,
            identity,
        })?;
        with_keep_alive(stream::unfold(subscription, next_chunk), keep_alive).boxed()
    };
    invalid.report(state.iam_metrics.as_ref());
    Ok((
        [
            (CONTENT_TYPE, HeaderValue::from_static("text/event-stream")),
            (CACHE_CONTROL, HeaderValue::from_static("no-cache")),
            (X_ACCEL_BUFFERING, HeaderValue::from_static("no")),
        ],
        Body::from_stream(chunks.map(Ok::<_, Infallible>)),
    )
        .into_response())
}

/// Upgrades to a WebSocket subscription of the listed event types (FR-8 to FR-11).
///
/// `types` is optional: without it the connection starts with no type and subscribes with a
/// command. The scope of the request (`userId`, `projectId`) holds for the whole connection, also
/// for the types a command adds later. The checks run in the order of FR-16: the types, the scope
/// and the cursor (400 or 422), then the hub takes the subscriber (503), then the upgrade itself;
/// no socket is opened before all of them passed. Each event arrives as one text frame, the
/// client changes its types at run time, a ping is written every `STREAM_KEEP_ALIVE`, which is
/// also the deadline of every write.
///
/// # Errors
///
/// The 400 problem of an invalid cursor, the 422 problem of invalid types or an invalid scope, the
/// 409 problem of a notification cursor without a user, the 503 problem of a node that is shutting down, starting or at its cap, then the 4xx problem of a
/// request that is not a valid upgrade.
#[utoipa::path(
    get,
    path = "/events/ws",
    operation_id = "api_events_ws_get",
    tag = "EventStream",
    summary = "Upgrades to a WebSocket subscription of the listed event types.",
    description = "Upgrades the connection to a WebSocket that delivers every event of its types as one text frame, in increasing id order (a `notification.unread-count` event may repeat an id or carry `0`: never drop it by its id; a catch-up connection, one with `notificationCursor`, also replays the stored notifications of the user after that cursor whatever `lastEventId` is, so a frame at or below the id may repeat, and its guarantee covers the stored notifications only: the events at or below the replay boundary that the history does not keep are not replayed, so a client that needs them opens a stream without `notificationCursor`); the client adds and removes types at run time with commands. The checks run in this order: an `Origin` outside `CORS_ALLOWED_ORIGINS` (403), the query string (400), the types (422), the scope `userId` and `projectId` (422), the cursor (400), the notification cursor (422 for a cursor that is no cursor, 409 for one without `userId`), the history (503), the node (503), then the upgrade (400 or 426). docs/streaming-protocol.md describes the protocol.",
    params(WsParams, HandshakeHeaders, CursorHeader, PrincipalHeaders),
    responses(
        (status = 101, description = WS_UPGRADED,
            headers(
                ("Upgrade" = String, description = "`websocket`."),
                ("Connection" = String, description = "`upgrade`."),
                ("Sec-WebSocket-Accept" = String, description = "The key derived from `Sec-WebSocket-Key` as RFC 6455 states."),
            )),
        (status = 400, description = WS_BAD_REQUEST, body = Problem, content_type = "application/problem+json",
            example = json!(upgrade_problem(&InvalidConnectionHeader::default().into()))),
        (status = 403, description = ORIGIN_REFUSED, body = Problem, content_type = "application/problem+json",
            example = json!({"type": "about:blank", "title": "Forbidden", "status": 403, "detail": "the origin is not allowed"})),
        (status = 422, description = TYPES_INVALID, body = Problem, content_type = "application/problem+json",
            example = json!(types_problem(TypesError::Blank))),
        (status = 409, description = CURSOR_CONFLICT, body = Problem, content_type = "application/problem+json",
            example = json!(cursor_conflict_problem())),
        (status = 426, description = NOT_UPGRADABLE_TEXT, body = Problem, content_type = "application/problem+json",
            example = json!(upgrade_problem(&ConnectionNotUpgradable::default().into()))),
        (status = 503, description = NODE_UNAVAILABLE, body = Problem, content_type = "application/problem+json",
            example = json!(starting_problem())),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn ws(
    State(state): State<EventStreamState>,
    headers: HeaderMap,
    ValidatedQuery(params): ValidatedQuery<WsParams>,
    upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Result<Response, Problem> {
    let types = params
        .types
        .as_deref()
        .map_or_else(|| Ok(BTreeSet::new()), parse_types)?;
    let scope = parse_scope(params.user_id.as_deref(), params.project_id.as_deref())?;
    let cursor = parse_cursor(&headers, params.last_event_id.as_deref())?;
    let catch_up = parse_notification_cursor(&scope, params.notification_cursor.as_deref())?;
    let (identity, invalid) = read_identity(&headers);
    let session = if let Some((owner, notification_cursor)) = catch_up {
        let request = CatchUpRequest::new(owner, &types, &scope, notification_cursor, cursor);
        Session::catching_up(open_feed(
            &state,
            Transport::Ws,
            (types, scope, identity),
            request,
        )?)
    } else {
        Session::new(state.subscriptions.open(SubscriptionRequest {
            types,
            cursor,
            transport: Transport::Ws,
            scope,
            identity,
        })?)
    };
    let upgrade = upgrade.map_err(|rejection| upgrade_problem(&rejection))?;
    invalid.report(state.iam_metrics.as_ref());
    let keep_alive = state.settings.keep_alive;
    Ok(upgrade
        .max_message_size(MAX_MESSAGE_BYTES)
        .max_frame_size(MAX_MESSAGE_BYTES)
        .read_buffer_size(READ_BUFFER_BYTES)
        .write_buffer_size(WRITE_BUFFER_BYTES)
        .max_write_buffer_size(MAX_WRITE_BUFFER_BYTES)
        .on_upgrade(move |connection| socket::serve(connection, session, keep_alive)))
}

/// The detail of the 503 problem of a catch-up request while the history is disabled.
pub(crate) const CATCH_UP_UNAVAILABLE: &str = "the notification catch-up is unavailable";

/// The feed of a catch-up stream: the subscription at the hub position, behind the replay.
///
/// # Errors
///
/// The 503 problem while the history is disabled, checked before the stream opens, then the 503
/// problem of a node that is shutting down, starting or at its cap.
fn open_feed(
    state: &EventStreamState,
    transport: Transport,
    (types, scope, identity): (BTreeSet<EventType>, Scope, StreamIdentity),
    request: CatchUpRequest,
) -> Result<CatchUpFeed, Problem> {
    let catch_up = state.catch_up.as_ref().ok_or_else(|| {
        Problem::new(StatusCode::SERVICE_UNAVAILABLE).with_detail(CATCH_UP_UNAVAILABLE)
    })?;
    let subscription = state.subscriptions.open(SubscriptionRequest {
        types,
        cursor: None,
        transport,
        scope,
        identity,
    })?;
    Ok(catch_up.feed(subscription, request))
}

/// The problem of a request that is not a valid WebSocket upgrade: the status and the text of the
/// rejection, which are all 4xx.
fn upgrade_problem(rejection: &WebSocketUpgradeRejection) -> Problem {
    Problem::new(rejection.status()).with_detail(rejection.body_text())
}

/// The 503 problem of a node that is starting, the example of both streaming routes: the answer to
/// [`HubError::NotReady`], built without the log entry of a refused subscriber.
fn starting_problem() -> Problem {
    Problem::new(StatusCode::SERVICE_UNAVAILABLE).with_detail(HubError::NotReady.to_string())
}

/// The next chunk of the SSE stream: the next frame of the subscription and the frames that are
/// ready after it (see [`coalesce`]). `None` ends the response without a final frame, at shutdown
/// after the queued frames and when a replay cannot read Kafka, which writes `replay failed` with
/// the chain of [`Subscription::failure`]; a closed hub ends silently.
async fn next_chunk(mut subscription: Subscription) -> Option<(Bytes, Subscription)> {
    if let Some(frame) = subscription.next().await {
        let chunk = coalesce(&frame, &mut subscription);
        return Some((chunk, subscription));
    }
    if let Some(error) = subscription.failure() {
        log_replay_failed("sse", error);
    }
    None
}

/// The next chunk of the SSE stream of a catch-up: the next item of the feed, a frame or a
/// signal, and the items that are ready after it. `None` ends the response without a final
/// frame: after the `reset` signal, at shutdown, and when the store or a replay cannot be read,
/// which writes `replay failed` with the chain of [`Subscription::failure`].
async fn next_feed_chunk(mut feed: CatchUpFeed) -> Option<(Bytes, CatchUpFeed)> {
    if let Some(item) = feed.next().await {
        let first = item.into_frame();
        let chunk = coalesce_feed(&first, &mut feed);
        return Some((chunk, feed));
    }
    if let Some(error) = feed.subscription().failure() {
        log_replay_failed("sse", error);
    }
    None
}

/// [`coalesce`] over a feed.
fn coalesce_feed(first: &Arc<Frame>, feed: &mut CatchUpFeed) -> Bytes {
    let first = first.sse();
    if first.len() >= MAX_CHUNK_BYTES {
        return first.clone();
    }
    let Some(second) = feed.try_next().map(FeedItem::into_frame) else {
        return first.clone();
    };
    let mut chunk = Vec::with_capacity(first.len().saturating_add(second.sse().len()));
    chunk.extend_from_slice(first);
    chunk.extend_from_slice(second.sse());
    while chunk.len() < MAX_CHUNK_BYTES
        && let Some(frame) = feed.try_next().map(FeedItem::into_frame)
    {
        chunk.extend_from_slice(frame.sse());
    }
    Bytes::from(chunk)
}

/// The SSE block of `first`, joined by the blocks of the frames that are ready without awaiting
/// while the chunk is below [`MAX_CHUNK_BYTES`]. A lone block is the frame's shared bytes, not a
/// copy.
fn coalesce(first: &Arc<Frame>, subscription: &mut Subscription) -> Bytes {
    let first = first.sse();
    if first.len() >= MAX_CHUNK_BYTES {
        return first.clone();
    }
    let Some(second) = subscription.try_next() else {
        return first.clone();
    };
    let mut chunk = Vec::with_capacity(first.len().saturating_add(second.sse().len()));
    chunk.extend_from_slice(first);
    chunk.extend_from_slice(second.sse());
    while chunk.len() < MAX_CHUNK_BYTES
        && let Some(frame) = subscription.try_next()
    {
        chunk.extend_from_slice(frame.sse());
    }
    Bytes::from(chunk)
}

#[cfg(test)]
mod tests;
