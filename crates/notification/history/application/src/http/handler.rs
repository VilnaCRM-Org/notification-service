//! REST handlers of the history, and the use-case calls that the GraphQL resolvers share.
//!
//! Every call checks its input first (the 422 problem), then reaches for the owner operations,
//! which are absent while the history is disabled (the 503 problem): no answer depends on the
//! database before the input is known to be valid.

use axum::Json;
use axum::extract::State;
use axum::http::header::{CACHE_CONTROL, ETAG, IF_NONE_MATCH};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse as _, Response};
use history_domain::UnreadCount;
use shared_application::http::{ApiPath, Problem, ValidatedQuery};

use super::HistoryApi;
use super::dto::{
    EXAMPLE_CURSOR, EXAMPLE_ETAG, EXAMPLE_SYNC_CURSOR, HistoryStatusResponse, IdPath,
    IfNoneMatchHeader, ListParams, NotificationPageResponse, NotificationStateResponse, OwnedId,
    OwnerParams, UnreadCountResponse, example_notification, owned_id,
};
use crate::error::HistoryFailure;
use crate::owner::NotificationPage;
use crate::state::StateAnswer;
use history_domain::HistoryError;

/// The detail of the 400 problem of a query string that repeats a parameter: the text of the
/// query-string rejection.
const REPEATED_USER_ID_DETAIL: &str =
    "Failed to deserialize query string: duplicate field `userId`";

/// The description of the 400 problem of the routes that read a query string.
const UNREADABLE_QUERY: &str = "The query string cannot be read: a parameter is given twice.";

/// The description of the 422 problem of the list route.
const LIST_INVALID: &str = "`userId` is missing (`required`) or is not a user id of 1 to 128 \
    characters matching `^[A-Za-z0-9._:-]+$` (`length` or `pattern`), `cursor` is not ASCII \
    digits of a number up to 9007199254740991 (`format`), `limit` is not a whole number \
    from 1 to 100 (`range`), `after` is not `0` or `n1.`, 16 hexadecimal digits and a key of at most 9007199254740991 \
    (`format`), `since` is not an RFC 3339 time in UTC (`format`), `types` is empty, holds an \
    empty or malformed name or more than 100 distinct names (`required`, `length`, `pattern` or \
    `max_items`), `projectId` is not a project id (`length` or `pattern`), or `withoutProject` is \
    not `true` or `false` (`format`): one violation on the first faulty parameter, in this order. \
    A violation never echoes a value of the request.";

/// The description of the 409 problems of the list route: a refused combination of parameters, or
/// an unknown `after` cursor.
const LIST_CONFLICT: &str = "Every parameter is valid and the combination is refused (`conflict`), \
    after the checks of the single parameters: `cursor` with `after` or `since` (on the later of \
    the two), `types`, `projectId` or `withoutProject=true` without `after` or `since` (on the \
    first of them), `projectId` with `withoutProject=true` (on `withoutProject`). The body is the \
    validation problem with one violation; it never echoes a value of the request. Or, after the \
    history is read (503), the `after` cursor does not belong to this user (another user's, a \
    forged one or one of keys that expired): the three give the same problem of the type \
    `/problems/cursor-unknown`, byte for byte; list the notifications from scratch.";

/// The description of the 422 problem of the routes of the owner only.
const OWNER_INVALID: &str = "`userId` is missing (`required`) or is not a user id of 1 to 128 \
    characters matching `^[A-Za-z0-9._:-]+$` (`length` or `pattern`): one violation on `userId`. \
    A violation never echoes a value of the request.";

/// The description of the 422 problem of the routes of one notification.
const ID_INVALID: &str = "`userId` is missing (`required`) or malformed (`length` or `pattern`), \
    or `id` is not a UUID in the 36-character hyphenated form (`format`): one violation on the \
    first faulty parameter, `userId` first. A violation never echoes a value of the request.";

/// The description of the 404 problem of the routes of one notification.
const NOT_FOUND_TEXT: &str = "The notification does not exist, belongs to another owner or is \
    deleted: the three cases give the same problem, byte for byte.";

/// The description of the 503 problem of the owner operations.
const HISTORY_UNAVAILABLE: &str = "The history is disabled (`VALKEY_URLS` is unset) or its \
    Valkey Cluster cannot be reached in time. Delivery of events is not affected; safe to retry.";

/// The `Cache-Control` of the state route: a client may keep the answer and must ask again.
const NO_CACHE: &str = "private, no-cache";

/// The page of the notifications of the owner of `params`.
pub(crate) async fn list(
    api: &HistoryApi,
    params: ListParams,
) -> Result<NotificationPage, HistoryFailure> {
    let query = params.query()?;
    let operations = api.operations()?;
    match query.catch_up {
        Some(spec) => {
            operations
                .catch_up
                .run(&query.owner, &spec, query.limit)
                .await
        }
        None => {
            operations
                .list
                .run(&query.owner, query.cursor, query.limit)
                .await
        }
    }
    .map_err(HistoryFailure)
}

/// The number of the unread notifications of the owner `user_id`.
pub(crate) async fn unread(
    api: &HistoryApi,
    user_id: Option<String>,
) -> Result<UnreadCount, HistoryFailure> {
    let owner = OwnerParams { user_id }.owner()?;
    let operations = api.operations()?;
    operations.unread.run(&owner).await.map_err(HistoryFailure)
}

/// The state of the owner `user_id` and whether `if_none_match` holds the current tag.
pub(crate) async fn notification_state_of(
    api: &HistoryApi,
    user_id: Option<String>,
    if_none_match: Option<&str>,
) -> Result<StateAnswer, HistoryFailure> {
    let owner = OwnerParams { user_id }.owner()?;
    let operations = api.operations()?;
    operations
        .state
        .run(&owner, if_none_match)
        .await
        .map_err(HistoryFailure)
}

/// Marks the notification `id` of the owner `user_id` read.
pub(crate) async fn mark_read(
    api: &HistoryApi,
    user_id: Option<String>,
    id: &str,
) -> Result<(), HistoryFailure> {
    let OwnedId { owner, id } = owned_id(user_id, id)?;
    let operations = api.operations()?;
    operations
        .mark_read
        .run(&owner, id)
        .await
        .map_err(HistoryFailure)
}

/// Marks every notification of the owner `user_id` read.
pub(crate) async fn mark_all_read(
    api: &HistoryApi,
    user_id: Option<String>,
) -> Result<(), HistoryFailure> {
    let owner = OwnerParams { user_id }.owner()?;
    let operations = api.operations()?;
    operations
        .mark_all_read
        .run(&owner)
        .await
        .map_err(HistoryFailure)
}

/// Deletes the notification `id` of the owner `user_id`.
pub(crate) async fn delete(
    api: &HistoryApi,
    user_id: Option<String>,
    id: &str,
) -> Result<(), HistoryFailure> {
    let OwnedId { owner, id } = owned_id(user_id, id)?;
    let operations = api.operations()?;
    operations
        .delete
        .run(&owner, id)
        .await
        .map_err(HistoryFailure)
}

/// Retrieves the collection of `Notification` resources of an owner, newest first.
///
/// # Errors
///
/// The 400 problem of a repeated parameter, the 422 problem of an invalid parameter, the 409
/// problem of a refused combination of parameters, the 503 problem while the history is
/// unavailable, then the 409 problem of an unknown `after` cursor.
#[utoipa::path(
    get,
    path = "/notifications",
    operation_id = "api_notifications_get",
    tag = "Notification",
    summary = "Retrieves the collection of Notification resources of an owner.",
    description = "Returns one page of the notifications of `userId`, newest first, with the cursor of the next page; the pages together hold every stored, not deleted notification of the owner exactly once. With `after`, `since` or both the page is a catch-up instead: the notifications that arrived after the cursor or occurred since the time, oldest arrival first, selected by `types`, `projectId` and `withoutProject` as a stream of that view would deliver them; `nextCursor` is the `after` of the next page, and a client stores the `resumeCursor` of the last page; `retentionGap` says that a notification the client has not seen may be gone. Without them `resumeCursor` is the newest cursor of the owner, to be stored with the first page. A cursor is complete only for the view that produced it. The checks run in this order: the query string (400), the single parameters (422), the combination of the parameters (409), the history (503), the cursor (409).",
    params(ListParams),
    responses(
        (status = 200, description = "Notification page", body = NotificationPageResponse,
            example = json!({"items": [example_notification()], "nextCursor": EXAMPLE_CURSOR, "resumeCursor": EXAMPLE_SYNC_CURSOR, "retentionGap": false})),
        (status = 400, description = UNREADABLE_QUERY, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::BAD_REQUEST).with_detail(REPEATED_USER_ID_DETAIL))),
        (status = 422, description = LIST_INVALID, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::InvalidInput(history_domain::InvalidValue::PageSize))))),
        (status = 409, description = LIST_CONFLICT, body = Problem, content_type = "application/problem+json",
            examples(
                ("A refused combination" = (summary = "The combination of the parameters is refused",
                    value = json!(Problem::from(HistoryFailure(HistoryError::InvalidInput(history_domain::InvalidValue::CursorConflict(history_domain::CatchUpParameter::Since))))))),
                ("An unknown cursor" = (summary = "The after cursor does not belong to this user",
                    value = json!(Problem::from(HistoryFailure(HistoryError::CursorUnknown)))))
            )),
        (status = 503, description = HISTORY_UNAVAILABLE, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::Unavailable)))),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn list_notifications(
    State(api): State<HistoryApi>,
    ValidatedQuery(params): ValidatedQuery<ListParams>,
) -> Result<Json<NotificationPageResponse>, Problem> {
    let page = list(&api, params).await?;
    Ok(Json(page.into()))
}

/// Retrieves the number of the unread notifications of an owner.
///
/// # Errors
///
/// The 400 problem of a repeated parameter, the 422 problem of an invalid `userId`, then the 503
/// problem while the history is unavailable.
#[utoipa::path(
    get,
    path = "/notifications/unread-count",
    operation_id = "api_notifications_unread_count_get",
    tag = "Notification",
    summary = "Retrieves the unread count of an owner.",
    description = "Returns the exact number of the unread, not deleted notifications of `userId`. The checks run in this order: the query string (400), the parameters (422), the history (503).",
    params(OwnerParams),
    responses(
        (status = 200, description = "UnreadCount resource", body = UnreadCountResponse,
            example = json!({"unread": 3})),
        (status = 400, description = UNREADABLE_QUERY, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::BAD_REQUEST).with_detail(REPEATED_USER_ID_DETAIL))),
        (status = 422, description = OWNER_INVALID, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::InvalidInput(history_domain::InvalidValue::OwnerRequired))))),
        (status = 503, description = HISTORY_UNAVAILABLE, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::Unavailable)))),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn unread_count(
    State(api): State<HistoryApi>,
    ValidatedQuery(params): ValidatedQuery<OwnerParams>,
) -> Result<Json<UnreadCountResponse>, Problem> {
    let count = unread(&api, params.user_id).await?;
    Ok(Json(count.into()))
}

/// Retrieves the state digest of an owner: the `ETag`, the newest cursor and the unread count.
///
/// # Errors
///
/// The 400 problem of a repeated parameter, the 422 problem of an invalid `userId`, then the 503
/// problem while the history is unavailable.
#[utoipa::path(
    get,
    path = "/notifications/state",
    operation_id = "api_notifications_state_get",
    tag = "Notification",
    summary = "Retrieves the state digest of an owner.",
    description = "Returns the `etag`, the `newestCursor` and the `unread` count of `userId`, with the header `ETag` equal to `etag` and `Cache-Control: private, no-cache`. The `etag` changes whenever what a client can see changes: a notification stored, marked read or deleted, or gone by expiry or trim. A request whose `If-None-Match` holds the current tag gets 304 with no body. The checks run in this order: the query string (400), the parameters (422), the history (503).",
    params(OwnerParams, IfNoneMatchHeader),
    responses(
        (status = 200, description = "NotificationState resource", body = NotificationStateResponse,
            headers(("ETag" = String, description = "The strong tag of the state, equal to `etag`."), ("Cache-Control" = String, description = "`private, no-cache`.")),
            example = json!({"etag": EXAMPLE_ETAG, "newestCursor": EXAMPLE_SYNC_CURSOR, "unread": 3})),
        (status = 304, description = "The tag of `If-None-Match` is the current tag: no body.",
            headers(("ETag" = String, description = "The current tag."), ("Cache-Control" = String, description = "`private, no-cache`."))),
        (status = 400, description = UNREADABLE_QUERY, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::BAD_REQUEST).with_detail(REPEATED_USER_ID_DETAIL))),
        (status = 422, description = OWNER_INVALID, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::InvalidInput(history_domain::InvalidValue::OwnerRequired))))),
        (status = 503, description = HISTORY_UNAVAILABLE, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::Unavailable)))),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn notification_state(
    State(api): State<HistoryApi>,
    headers: HeaderMap,
    ValidatedQuery(params): ValidatedQuery<OwnerParams>,
) -> Result<Response, Problem> {
    let tag = if_none_match_of(&headers);
    let answer = notification_state_of(&api, params.user_id, tag.as_deref()).await?;
    let etag = answer.state.etag.clone();
    let headers = [(ETAG, etag), (CACHE_CONTROL, NO_CACHE.to_owned())];
    if answer.unchanged {
        return Ok((StatusCode::NOT_MODIFIED, headers).into_response());
    }
    Ok((headers, Json(NotificationStateResponse::from(answer.state))).into_response())
}

/// The `If-None-Match` value of a request: every header line joined with commas, as a list of tags
/// sent as several lines is one list; `None` when a line is not header text.
fn if_none_match_of(headers: &HeaderMap) -> Option<String> {
    let lines = headers
        .get_all(IF_NONE_MATCH)
        .iter()
        .map(|value| value.to_str().ok())
        .collect::<Option<Vec<_>>>()?;
    Some(lines.join(","))
}

/// Marks one notification of an owner read.
///
/// # Errors
///
/// The 400 problem of a repeated parameter, the 422 problem of an invalid parameter, the 503
/// problem while the history is unavailable, then the 404 problem of an unknown notification.
#[utoipa::path(
    put,
    path = "/notifications/{id}/read",
    operation_id = "api_notifications_id_read_put",
    tag = "Notification",
    summary = "Marks a notification read.",
    description = "Marks the notification `id` of `userId` read; marking one that is read already succeeds. The owner's streams are told the new unread count. The checks run in this order: the query string (400), the parameters (422), the history (503), the notification (404).",
    params(OwnerParams, IdPath),
    responses(
        (status = 204, description = "The notification is read."),
        (status = 400, description = UNREADABLE_QUERY, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::BAD_REQUEST).with_detail(REPEATED_USER_ID_DETAIL))),
        (status = 404, description = NOT_FOUND_TEXT, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::NotFound)))),
        (status = 422, description = ID_INVALID, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::InvalidInput(history_domain::InvalidValue::NotificationId))))),
        (status = 503, description = HISTORY_UNAVAILABLE, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::Unavailable)))),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn mark_notification_read(
    State(api): State<HistoryApi>,
    ApiPath(path): ApiPath<IdPath>,
    ValidatedQuery(params): ValidatedQuery<OwnerParams>,
) -> Result<StatusCode, Problem> {
    mark_read(&api, params.user_id, &path.id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Marks every notification of an owner read.
///
/// # Errors
///
/// The 400 problem of a repeated parameter, the 422 problem of an invalid `userId`, then the 503
/// problem while the history is unavailable.
#[utoipa::path(
    post,
    path = "/notifications/mark-all-read",
    operation_id = "api_notifications_mark_all_read_post",
    tag = "Notification",
    summary = "Marks every notification of an owner read.",
    description = "Marks every unread notification of `userId` read. The owner's streams are told the new unread count. The checks run in this order: the query string (400), the parameters (422), the history (503).",
    params(OwnerParams),
    responses(
        (status = 204, description = "Every notification of the owner is read."),
        (status = 400, description = UNREADABLE_QUERY, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::BAD_REQUEST).with_detail(REPEATED_USER_ID_DETAIL))),
        (status = 422, description = OWNER_INVALID, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::InvalidInput(history_domain::InvalidValue::OwnerRequired))))),
        (status = 503, description = HISTORY_UNAVAILABLE, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::Unavailable)))),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn mark_all_notifications_read(
    State(api): State<HistoryApi>,
    ValidatedQuery(params): ValidatedQuery<OwnerParams>,
) -> Result<StatusCode, Problem> {
    mark_all_read(&api, params.user_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Deletes one notification of an owner.
///
/// # Errors
///
/// The 400 problem of a repeated parameter, the 422 problem of an invalid parameter, the 503
/// problem while the history is unavailable, then the 404 problem of an unknown notification.
#[utoipa::path(
    delete,
    path = "/notifications/{id}",
    operation_id = "api_notifications_id_delete",
    tag = "Notification",
    summary = "Deletes a notification.",
    description = "Deletes the notification `id` of `userId`; a replay of its event does not bring it back. The owner's streams are told the new unread count. The checks run in this order: the query string (400), the parameters (422), the history (503), the notification (404).",
    params(OwnerParams, IdPath),
    responses(
        (status = 204, description = "The notification is deleted."),
        (status = 400, description = UNREADABLE_QUERY, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::BAD_REQUEST).with_detail(REPEATED_USER_ID_DETAIL))),
        (status = 404, description = NOT_FOUND_TEXT, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::NotFound)))),
        (status = 422, description = ID_INVALID, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::InvalidInput(history_domain::InvalidValue::NotificationId))))),
        (status = 503, description = HISTORY_UNAVAILABLE, body = Problem, content_type = "application/problem+json",
            example = json!(Problem::from(HistoryFailure(HistoryError::Unavailable)))),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn delete_notification(
    State(api): State<HistoryApi>,
    ApiPath(path): ApiPath<IdPath>,
    ValidatedQuery(params): ValidatedQuery<OwnerParams>,
) -> Result<StatusCode, Problem> {
    delete(&api, params.user_id, &path.id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Retrieves the status of the notification history on the answering instance.
#[utoipa::path(
    get,
    path = "/notifications/status",
    operation_id = "api_notifications_status_get",
    tag = "Notification",
    summary = "Retrieves the notification history status.",
    description = "Returns whether the history is ready on the answering instance, whether its database answered the last call and whether its consumer runs. It holds no owner data and answers while the database is down or when the history is disabled; `GET /api/health` does not depend on it.",
    responses(
        (status = 200, description = "NotificationHistoryStatus resource", body = HistoryStatusResponse,
            example = json!({"state": "ready", "databaseReachable": true, "consumerRunning": true})),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn history_status(State(api): State<HistoryApi>) -> Json<HistoryStatusResponse> {
    Json(api.status.status().into())
}

#[cfg(test)]
mod tests;
