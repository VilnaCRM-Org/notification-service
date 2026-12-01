//! Wire shapes of the history: the notification, the page, the unread count and the status, and
//! the parameters of the routes with the parsers that turn them into domain values.
//!
//! A parameter is read as a text and parsed here, so that every fault is one 422 violation on its
//! own name (`userId`, `id`, `cursor` or `limit`) and never a 400 of the deserializer. A violation
//! never echoes a value of the request. The routes report the first fault in this order: `userId`,
//! `id`, `cursor`, `limit`.

use std::num::ParseIntError;

use history_domain::{
    HistoryCursor, HistoryStatus, InvalidValue, Notification, NotificationId, OwnerId, PageSize,
    ParameterKind, UnreadCount,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use utoipa::openapi::Required;
use utoipa::openapi::path::{Parameter, ParameterBuilder, ParameterIn};
use utoipa::openapi::schema::{
    KnownFormat, Object, ObjectBuilder, OneOfBuilder, Schema, SchemaFormat, Type,
};
use utoipa::{IntoParams, ToSchema};
use validator::Validate;

use crate::error::HistoryFailure;
use crate::owner::NotificationPage;

/// The id of the notification of the examples.
pub(crate) const EXAMPLE_ID: &str = "0b0a5d5e-2d34-4a53-8e1d-6f5f6f1c8a10";

/// The user id of the examples.
pub(crate) const EXAMPLE_USER_ID: &str = "user-42";

/// The cursor of the examples: the insertion sequence of the last item of a page.
pub(crate) const EXAMPLE_CURSOR: &str = "1043";

/// The type code of the examples.
const EXAMPLE_TYPE: &str = "order.paid";

/// What the `userId` parameter says in the document.
const USER_ID_TEXT: &str = "The owner of the notifications: a user id of 1 to 128 characters of \
    `A-Z a-z 0-9 . _ : -`. The API gateway authorizes it; the service reads no token. Required.";

/// What the `cursor` parameter says in the document.
const CURSOR_TEXT: &str = "The cursor of the page to read: the `nextCursor` of the previous page, \
    ASCII digits of a number up to 9223372036854775807. Without it the first page is read.";

/// What the `limit` parameter says in the document.
const LIMIT_TEXT: &str = "The most notifications of the page, 1 to 100 (default 30).";

/// What the `id` path parameter says in the document.
const ID_TEXT: &str = "The id of the notification: a UUID in the 36-character hyphenated form.";

/// The pattern of a user id.
const USER_ID_PATTERN: &str = "^[A-Za-z0-9._:-]+$";

/// The pattern of a cursor.
const CURSOR_PATTERN: &str = "^[0-9]{1,19}$";

/// The query of the routes that take the owner only: the unread count and mark all read.
///
/// `userId` is optional for the deserializer, so that a missing one is the 422 violation
/// `required` and not a 400; the document says it is required.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Validate)]
#[serde(rename_all = "camelCase")]
pub struct OwnerParams {
    /// The owner of the notifications.
    pub user_id: Option<String>,
}

impl IntoParams for OwnerParams {
    /// `userId`, required.
    fn into_params(_parameter_in: impl Fn() -> Option<ParameterIn>) -> Vec<Parameter> {
        vec![user_id_parameter()]
    }
}

impl OwnerParams {
    /// The owner.
    ///
    /// # Errors
    ///
    /// The 422 failure of a missing or malformed `userId`.
    pub fn owner(self) -> Result<OwnerId, HistoryFailure> {
        owner_of(self.user_id)
    }
}

/// The query of the list route.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Validate)]
#[serde(rename_all = "camelCase")]
pub struct ListParams {
    /// The owner of the notifications.
    pub user_id: Option<String>,
    /// The cursor of the page.
    pub cursor: Option<String>,
    /// The size of the page.
    pub limit: Option<String>,
}

impl IntoParams for ListParams {
    /// `userId`, required, then `cursor` and `limit`.
    fn into_params(_parameter_in: impl Fn() -> Option<ParameterIn>) -> Vec<Parameter> {
        vec![user_id_parameter(), cursor_parameter(), limit_parameter()]
    }
}

/// A list request that passed its checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListQuery {
    /// The owner.
    pub owner: OwnerId,
    /// The cursor of the page, `None` for the first page.
    pub cursor: Option<HistoryCursor>,
    /// The size of the page.
    pub limit: PageSize,
}

impl ListParams {
    /// The checked query.
    ///
    /// # Errors
    ///
    /// The 422 failure of the first fault, in the order `userId`, `cursor`, `limit`.
    pub fn query(self) -> Result<ListQuery, HistoryFailure> {
        let owner = owner_of(self.user_id)?;
        let cursor = self
            .cursor
            .as_deref()
            .map(HistoryCursor::parse)
            .transpose()?;
        let limit = limit_of(self.limit.as_deref())?;
        Ok(ListQuery {
            owner,
            cursor,
            limit,
        })
    }
}

/// The path of the routes of one notification.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct IdPath {
    /// The id of the notification.
    pub id: String,
}

impl IntoParams for IdPath {
    /// `id`, required.
    fn into_params(_parameter_in: impl Fn() -> Option<ParameterIn>) -> Vec<Parameter> {
        vec![
            ParameterBuilder::new()
                .name("id")
                .parameter_in(ParameterIn::Path)
                .required(Required::True)
                .description(Some(ID_TEXT))
                .schema(Some(
                    ObjectBuilder::new()
                        .schema_type(Type::String)
                        .format(Some(SchemaFormat::KnownFormat(KnownFormat::Uuid))),
                ))
                .example(Some(json!(EXAMPLE_ID)))
                .build(),
        ]
    }
}

/// The owner and the id of a request for one notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedId {
    /// The owner.
    pub owner: OwnerId,
    /// The notification.
    pub id: NotificationId,
}

/// The checked owner and notification id of a request, the owner first.
///
/// # Errors
///
/// The 422 failure of a missing or malformed `userId`, then of a malformed `id`.
pub fn owned_id(user_id: Option<String>, id: &str) -> Result<OwnedId, HistoryFailure> {
    let owner = owner_of(user_id)?;
    let id = NotificationId::parse(id)?;
    Ok(OwnedId { owner, id })
}

/// The owner of a request: `userId` is required.
fn owner_of(user_id: Option<String>) -> Result<OwnerId, HistoryFailure> {
    let text = user_id.ok_or(InvalidValue::OwnerRequired)?;
    Ok(OwnerId::new(text)?)
}

/// The size of a page: 30 without a `limit`, otherwise a whole number from 1 to 100. A text that
/// is not a whole number is as faulty as a number outside the bounds.
fn limit_of(limit: Option<&str>) -> Result<PageSize, HistoryFailure> {
    let Some(text) = limit else {
        return Ok(PageSize::DEFAULT);
    };
    let number = text.parse::<u32>().map_err(not_a_page_size)?;
    Ok(PageSize::new(number)?)
}

/// The fault of a `limit` that is not a whole number.
const fn not_a_page_size(_unreadable: ParseIntError) -> InvalidValue {
    InvalidValue::PageSize
}

/// The `userId` parameter, required.
fn user_id_parameter() -> Parameter {
    ParameterBuilder::new()
        .name("userId")
        .parameter_in(ParameterIn::Query)
        .required(Required::True)
        .description(Some(USER_ID_TEXT))
        .schema(Some(
            ObjectBuilder::new()
                .schema_type(Type::String)
                .min_length(Some(1))
                .max_length(Some(OwnerId::MAX_CHARS))
                .pattern(Some(USER_ID_PATTERN)),
        ))
        .example(Some(json!(EXAMPLE_USER_ID)))
        .build()
}

/// The `cursor` parameter.
fn cursor_parameter() -> Parameter {
    ParameterBuilder::new()
        .name("cursor")
        .parameter_in(ParameterIn::Query)
        .required(Required::False)
        .description(Some(CURSOR_TEXT))
        .schema(Some(
            ObjectBuilder::new()
                .schema_type(Type::String)
                .pattern(Some(CURSOR_PATTERN)),
        ))
        .example(Some(json!(EXAMPLE_CURSOR)))
        .build()
}

/// The `limit` parameter.
fn limit_parameter() -> Parameter {
    ParameterBuilder::new()
        .name("limit")
        .parameter_in(ParameterIn::Query)
        .required(Required::False)
        .description(Some(LIMIT_TEXT))
        .schema(Some(
            ObjectBuilder::new()
                .schema_type(Type::Integer)
                .minimum(Some(f64::from(PageSize::MIN)))
                .maximum(Some(f64::from(PageSize::MAX)))
                .default(Some(json!(PageSize::DEFAULT.get()))),
        ))
        .example(Some(json!(PageSize::DEFAULT.get())))
        .build()
}

/// A notification of the history: a stable type code and the allow-listed parameters, never a
/// sentence. The client writes the text from `type` and `parameters`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
#[schema(as = Notification)]
pub struct NotificationResponse {
    /// The id of the notification: the id of the event that made it.
    #[schema(format = Uuid, example = "0b0a5d5e-2d34-4a53-8e1d-6f5f6f1c8a10")]
    pub id: String,
    /// The stable type code of the event.
    #[serde(rename = "type")]
    #[schema(
        min_length = 1,
        max_length = 128,
        pattern = r"^[a-z][a-z0-9]*([._-][a-z0-9]+)*$",
        example = "order.paid"
    )]
    pub type_code: String,
    /// When the event occurred, RFC 3339 in UTC.
    #[schema(format = DateTime, example = "2026-12-01T10:00:00Z")]
    pub occurred_at: String,
    /// Whether the owner marked the notification read.
    pub read: bool,
    /// The allow-listed members of the event data: texts of at most 256 characters, numbers and
    /// booleans.
    #[schema(schema_with = parameters_schema)]
    pub parameters: Map<String, Value>,
}

impl From<Notification> for NotificationResponse {
    fn from(notification: Notification) -> Self {
        Self {
            id: notification.id.to_string(),
            type_code: notification.type_code.to_string(),
            occurred_at: notification.occurred_at.to_string(),
            read: notification.read,
            parameters: notification
                .parameters
                .members()
                .map(|(name, value)| (name.to_owned(), scalar(value.kind())))
                .collect(),
        }
    }
}

/// A parameter value as JSON. A number that JSON can write and a double cannot hold, such as
/// `1e999`, is given as the text that wrote it.
fn scalar(kind: ParameterKind<'_>) -> Value {
    match kind {
        ParameterKind::Text(text) => Value::String(text.to_owned()),
        ParameterKind::Flag(flag) => Value::Bool(flag),
        ParameterKind::Number(text) => text.parse::<serde_json::Number>().map_or_else(
            |_unrepresentable| Value::String(text.to_owned()),
            Value::Number,
        ),
    }
}

/// The schema of `parameters`: an object whose members are texts, numbers or booleans.
fn parameters_schema() -> Object {
    ObjectBuilder::new()
        .schema_type(Type::Object)
        .description(Some(
            "The allow-listed members of the event data: texts of at most 256 characters, \
             numbers and booleans.",
        ))
        .additional_properties(Some(Schema::OneOf(
            OneOfBuilder::new()
                .item(
                    ObjectBuilder::new()
                        .schema_type(Type::String)
                        .max_length(Some(256)),
                )
                .item(ObjectBuilder::new().schema_type(Type::Number))
                .item(ObjectBuilder::new().schema_type(Type::Boolean))
                .build(),
        )))
        .examples([json!({"orderNumber": 1043, "paid": true})])
        .build()
}

/// One page of the history, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
#[schema(as = NotificationPage)]
pub struct NotificationPageResponse {
    /// The notifications of the page.
    pub items: Vec<NotificationResponse>,
    /// The cursor of the next page; `null` on the last page.
    #[schema(required = true, pattern = r"^[0-9]{1,19}$", example = "1043")]
    pub next_cursor: Option<String>,
}

impl From<NotificationPage> for NotificationPageResponse {
    fn from(page: NotificationPage) -> Self {
        Self {
            items: page
                .items
                .into_iter()
                .map(NotificationResponse::from)
                .collect(),
            next_cursor: page.next_cursor.map(|cursor| cursor.to_string()),
        }
    }
}

/// The number of unread notifications of an owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[schema(as = UnreadCount)]
pub struct UnreadCountResponse {
    /// The exact number of the unread notifications that are not deleted.
    #[schema(minimum = 0, example = 3)]
    pub unread: u64,
}

impl From<UnreadCount> for UnreadCountResponse {
    fn from(count: UnreadCount) -> Self {
        Self {
            unread: count.value(),
        }
    }
}

/// The status of the notification history on the answering instance. It holds no owner data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
#[schema(as = NotificationHistoryStatus)]
pub struct HistoryStatusResponse {
    /// `ready`: the database answers and the consumer runs. `starting`: the history started and
    /// has not yet used the database. `degraded`: the history is disabled, or the database or the
    /// consumer is down.
    #[schema(example = "ready")]
    pub state: String,
    /// Whether the last use of the database succeeded.
    pub database_reachable: bool,
    /// Whether the consumer of the history is running.
    pub consumer_running: bool,
}

impl From<HistoryStatus> for HistoryStatusResponse {
    fn from(status: HistoryStatus) -> Self {
        Self {
            state: status.state.label().to_owned(),
            database_reachable: status.database_reachable,
            consumer_running: status.consumer_running,
        }
    }
}

/// The notification of the examples, for the document.
pub(crate) fn example_notification() -> Value {
    json!({
        "id": EXAMPLE_ID,
        "type": EXAMPLE_TYPE,
        "occurredAt": "2026-12-01T10:00:00Z",
        "read": false,
        "parameters": {"orderNumber": 1043, "paid": true},
    })
}

#[cfg(test)]
mod tests;
