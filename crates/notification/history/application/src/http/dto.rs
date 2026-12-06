//! Wire shapes of the history: the notification, the page, the unread count and the status, and
//! the parameters of the routes with the parsers that turn them into domain values.
//!
//! A parameter is read as a text and parsed here, so that every fault is one 422 violation on its
//! own name (`userId`, `id`, `cursor` or `limit`) and never a 400 of the deserializer. A violation
//! never echoes a value of the request. The routes report the first fault in this order: `userId`,
//! `id`, `cursor`, `limit`.

use std::collections::BTreeSet;
use std::num::ParseIntError;

use history_domain::{
    CatchUpParameter, CatchUpStart, HistoryCursor, HistoryStatus, InvalidValue, Notification,
    NotificationId, OccurredAt, OwnerId, PageSize, ParameterKind, TypeCode, UnreadCount,
    ViewParameter,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};
use utoipa::openapi::Required;
use utoipa::openapi::path::{Parameter, ParameterBuilder, ParameterIn, ParameterStyle};
use utoipa::openapi::schema::{
    ArrayBuilder, KnownFormat, Object, ObjectBuilder, OneOfBuilder, Schema, SchemaFormat, Type,
};
use utoipa::{IntoParams, ToSchema};
use validator::Validate;

use crate::catch_up::{CatchUpSpec, ProjectChoice, ViewSpec};
use crate::error::HistoryFailure;
use crate::owner::{NextCursor, NotificationPage, PageItem};
use crate::state::NotificationState;

/// The id of the notification of the examples.
pub(crate) const EXAMPLE_ID: &str = "0b0a5d5e-2d34-4a53-8e1d-6f5f6f1c8a10";

/// The tag of the examples.
pub(crate) const EXAMPLE_ETAG: &str = "\"d1.0123456789abcdef.1043.1000.7.3\"";

/// The description of the header `If-None-Match` of the state route.
const IF_NONE_MATCH_TEXT: &str = "The tag the client holds: one tag, a list of tags, a weak tag or \
    `*`, compared weakly. When it is the current tag the answer is 304 with no body; any other \
    value, a malformed one included, gets the 200 answer.";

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
    ASCII digits of a number up to 9007199254740991. Without it the first page is read.";

/// What the `limit` parameter says in the document.
const LIMIT_TEXT: &str = "The most notifications of the page, 1 to 100 (default 30).";

/// What the `after` parameter says in the document.
const AFTER_TEXT: &str = "Starts a catch-up: `0`, or the `resumeCursor`, `nextCursor` or \
    `syncCursor` of an earlier answer or a stream, `n1.` and 16 hexadecimal digits and a key of at most 9007199254740991. The \
    answer holds the notifications that arrived after it, oldest first. A cursor is valid for the \
    view (`types`, `projectId`, `withoutProject`) that produced it. Not with `cursor`.";

/// What the `since` parameter says in the document.
const SINCE_TEXT: &str = "Starts a catch-up at a time: an RFC 3339 time in UTC; the answer holds \
    the notifications whose event occurred at or after it, in arrival order. Together with \
    `after` it narrows the catch-up. Not with `cursor`.";

/// What the `types` parameter says in the document.
const TYPES_TEXT: &str = "The event types of the catch-up, comma-separated names of 1 to 100 \
    distinct event types; absent means every stored type. Only with `after` or `since`.";

/// What the `projectId` parameter says in the document.
const PROJECT_ID_TEXT: &str = "The project of the catch-up, a project id of 1 to 128 characters of \
    `A-Z a-z 0-9 . _ : -`; absent means every project. Only with `after` or `since`, and not with \
    `withoutProject`.";

/// What the `withoutProject` parameter says in the document.
const WITHOUT_PROJECT_TEXT: &str = "`true` selects the user-only view, the view of a stream opened \
    without `projectId`; `false` is the same as absent. Only with `after` or `since`, and not with \
    `projectId`.";

/// What the `id` path parameter says in the document.
const ID_TEXT: &str = "The id of the notification: a UUID in the 36-character hyphenated form.";

/// The pattern of a user id.
const USER_ID_PATTERN: &str = "^[A-Za-z0-9._:-]+$";

/// The pattern of a cursor.
const CURSOR_PATTERN: &str = "^[0-9]{1,19}$";

/// The pattern of an `after` cursor: the origin or `n1.<epoch>.<key>`.
const AFTER_PATTERN: &str = r"^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$";

/// The pattern of a type name.
const TYPE_PATTERN: &str = "^[a-z][a-z0-9]*([._-][a-z0-9]+)*$";

/// The arrival cursor of the examples.
pub(crate) const EXAMPLE_SYNC_CURSOR: &str = "n1.00000000000000ff.1043";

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
    /// The cursor that starts a catch-up.
    pub after: Option<String>,
    /// The time that starts a catch-up.
    pub since: Option<String>,
    /// The event types of the catch-up, one name for each element; the query string gives them
    /// comma-separated.
    #[serde(default, deserialize_with = "comma_separated")]
    pub types: Option<Vec<String>>,
    /// The project of the catch-up.
    pub project_id: Option<String>,
    /// `true` for the user-only view of the catch-up.
    pub without_project: Option<String>,
}

/// The names of a comma-separated query parameter, one element for each name (an empty one too).
fn comma_separated<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error> {
    let text = Option::<String>::deserialize(deserializer)?;
    Ok(text.map(|text| text.split(',').map(str::to_owned).collect()))
}

impl IntoParams for ListParams {
    /// `userId`, required, then `cursor`, `limit` and the parameters of the catch-up.
    fn into_params(_parameter_in: impl Fn() -> Option<ParameterIn>) -> Vec<Parameter> {
        vec![
            user_id_parameter(),
            cursor_parameter(),
            limit_parameter(),
            after_parameter(),
            since_parameter(),
            types_parameter(),
            project_id_parameter(),
            without_project_parameter(),
        ]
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
    /// The catch-up the request asks for, `None` for the list of #17.
    pub catch_up: Option<CatchUpSpec>,
}

/// The view parameters of a request, each checked for its own grammar.
struct ViewParams {
    types: Option<BTreeSet<TypeCode>>,
    project: Option<OwnerId>,
    without_project: bool,
}

impl ListParams {
    /// The parameters of a list request that names only the owner, the cursor and the limit.
    #[must_use]
    pub const fn list(
        user_id: Option<String>,
        cursor: Option<String>,
        limit: Option<String>,
    ) -> Self {
        Self {
            user_id,
            cursor,
            limit,
            after: None,
            since: None,
            types: None,
            project_id: None,
            without_project: None,
        }
    }

    /// The checked query.
    ///
    /// # Errors
    ///
    /// The 422 failure of the first fault, or the 409 failure of the first conflict. One violation on the first faulty parameter, in the
    /// order `userId`, `cursor`, `limit`, `after`, `since`, `types`, `projectId`,
    /// `withoutProject`; then the conflicts, in this order: `cursor` with `after` or `since` (on
    /// the later of the two), `types`, `projectId` or `withoutProject=true` without `after` or
    /// `since` (on the first of them), `projectId` with `withoutProject=true` (on
    /// `withoutProject`). `withoutProject=false` is the same as an absent one.
    pub fn query(self) -> Result<ListQuery, HistoryFailure> {
        let owner = owner_of(self.user_id)?;
        let cursor = self
            .cursor
            .as_deref()
            .map(HistoryCursor::parse)
            .transpose()?;
        let limit = limit_of(self.limit.as_deref())?;
        let after = self.after.as_deref().map(CatchUpStart::parse).transpose()?;
        let since = self.since.as_deref().map(since_of).transpose()?;
        let view = ViewParams {
            types: self.types.as_deref().map(types_of).transpose()?,
            project: self.project_id.map(project_of).transpose()?,
            without_project: self.without_project.as_deref().map(flag_of).transpose()?
                == Some(true),
        };
        let catch_up = after.is_some() || since.is_some();
        if cursor.is_some() && catch_up {
            let later = if since.is_some() {
                CatchUpParameter::Since
            } else {
                CatchUpParameter::After
            };
            return Err(InvalidValue::CursorConflict(later).into());
        }
        let spec = CatchUpSpec {
            start: after,
            since,
            view: view.spec(catch_up)?,
        };
        Ok(ListQuery {
            owner,
            cursor,
            limit,
            catch_up: catch_up.then_some(spec),
        })
    }
}

impl ViewParams {
    /// The view of the request; the parameters of a request that is no catch-up are a conflict.
    fn spec(self, catch_up: bool) -> Result<ViewSpec, InvalidValue> {
        if !catch_up {
            let first = if self.types.is_some() {
                Some(ViewParameter::Types)
            } else if self.project.is_some() {
                Some(ViewParameter::ProjectId)
            } else if self.without_project {
                Some(ViewParameter::WithoutProject)
            } else {
                None
            };
            return first.map_or(Ok(ViewSpec::all()), |parameter| {
                Err(InvalidValue::ViewConflict(parameter))
            });
        }
        let project = match (self.project, self.without_project) {
            (Some(_), true) => {
                return Err(InvalidValue::ViewConflict(ViewParameter::WithoutProject));
            }
            (Some(project), false) => ProjectChoice::Project(project),
            (None, true) => ProjectChoice::UserOnly,
            (None, false) => ProjectChoice::All,
        };
        Ok(ViewSpec {
            types: self.types,
            project,
        })
    }
}

/// The `since` time: an RFC 3339 time in UTC. RFC 3339 section 5.6 allows a lower-case `t` and `z`,
/// which are made upper case here; the envelope times of `OccurredAt::parse` stay strict.
fn since_of(text: &str) -> Result<OccurredAt, InvalidValue> {
    OccurredAt::parse(text.replace('t', "T").replace('z', "Z"))
        .map_err(|_invalid| InvalidValue::Since)
}

/// The names of `types`: each in order is checked for being empty, then for the grammar, then
/// counted, and the 101st distinct name is the fault; no name at all is the fault `TypesEmpty`.
fn types_of(names: &[String]) -> Result<BTreeSet<TypeCode>, InvalidValue> {
    let mut types = BTreeSet::new();
    for name in names {
        if name.is_empty() {
            return Err(InvalidValue::TypesBlank);
        }
        types.insert(TypeCode::new(name.clone()).map_err(types_fault)?);
        if types.len() > MAX_TYPES {
            return Err(InvalidValue::TypesCount);
        }
    }
    if types.is_empty() {
        return Err(InvalidValue::TypesEmpty);
    }
    Ok(types)
}

/// The most distinct names of `types`, the bound of the event routes.
const MAX_TYPES: usize = 100;

/// The fault of a name of `types`, which names the parameter `types`.
const fn types_fault(fault: InvalidValue) -> InvalidValue {
    if matches!(fault, InvalidValue::TypeLength) {
        InvalidValue::TypesLength
    } else {
        InvalidValue::TypesPattern
    }
}

/// The `projectId`: an id of the grammar of a user id, reported on its own name.
fn project_of(text: String) -> Result<OwnerId, InvalidValue> {
    OwnerId::new(text).map_err(|fault| {
        if matches!(fault, InvalidValue::OwnerLength) {
            InvalidValue::ProjectLength
        } else {
            InvalidValue::ProjectPattern
        }
    })
}

/// The `withoutProject` flag: `true` or `false`.
fn flag_of(text: &str) -> Result<bool, InvalidValue> {
    match text {
        "true" => Ok(true),
        "false" => Ok(false),
        _other => Err(InvalidValue::WithoutProject),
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

/// The `after` parameter.
fn after_parameter() -> Parameter {
    ParameterBuilder::new()
        .name("after")
        .parameter_in(ParameterIn::Query)
        .required(Required::False)
        .description(Some(AFTER_TEXT))
        .schema(Some(
            ObjectBuilder::new()
                .schema_type(Type::String)
                .pattern(Some(AFTER_PATTERN)),
        ))
        .example(Some(json!(EXAMPLE_SYNC_CURSOR)))
        .build()
}

/// The `since` parameter.
fn since_parameter() -> Parameter {
    ParameterBuilder::new()
        .name("since")
        .parameter_in(ParameterIn::Query)
        .required(Required::False)
        .description(Some(SINCE_TEXT))
        .schema(Some(
            ObjectBuilder::new()
                .schema_type(Type::String)
                .format(Some(SchemaFormat::KnownFormat(KnownFormat::DateTime))),
        ))
        .example(Some(json!("2026-12-01T10:00:00Z")))
        .build()
}

/// The `types` parameter: the comma-separated names, as an array of names that is not exploded.
fn types_parameter() -> Parameter {
    ParameterBuilder::new()
        .name("types")
        .parameter_in(ParameterIn::Query)
        .required(Required::False)
        .description(Some(TYPES_TEXT))
        .style(Some(ParameterStyle::Form))
        .explode(Some(false))
        .schema(Some(
            ArrayBuilder::new()
                .items(
                    ObjectBuilder::new()
                        .schema_type(Type::String)
                        .min_length(Some(1))
                        .max_length(Some(TypeCode::MAX_CHARS))
                        .pattern(Some(TYPE_PATTERN)),
                )
                .min_items(Some(1))
                .max_items(Some(MAX_TYPES)),
        ))
        .example(Some(json!([EXAMPLE_TYPE])))
        .build()
}

/// The `projectId` parameter.
fn project_id_parameter() -> Parameter {
    ParameterBuilder::new()
        .name("projectId")
        .parameter_in(ParameterIn::Query)
        .required(Required::False)
        .description(Some(PROJECT_ID_TEXT))
        .schema(Some(
            ObjectBuilder::new()
                .schema_type(Type::String)
                .min_length(Some(1))
                .max_length(Some(OwnerId::MAX_CHARS))
                .pattern(Some(USER_ID_PATTERN)),
        ))
        .example(Some(json!("project-7")))
        .build()
}

/// The `withoutProject` parameter.
fn without_project_parameter() -> Parameter {
    ParameterBuilder::new()
        .name("withoutProject")
        .parameter_in(ParameterIn::Query)
        .required(Required::False)
        .description(Some(WITHOUT_PROJECT_TEXT))
        .schema(Some(ObjectBuilder::new().schema_type(Type::Boolean)))
        .example(Some(json!(true)))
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
    /// The arrival cursor of the notification, valid as `after` for the view it was read in;
    /// `null` for a notification stored without a key.
    #[schema(
        required = true,
        pattern = r"^n1\.[0-9a-f]{16}\.[0-9]{1,16}$",
        example = "n1.00000000000000ff.1043"
    )]
    pub sync_cursor: Option<String>,
}

impl From<PageItem> for NotificationResponse {
    fn from(item: PageItem) -> Self {
        Self {
            sync_cursor: item.sync_cursor.map(|cursor| cursor.to_string()),
            ..Self::from(item.notification)
        }
    }
}

impl From<Notification> for NotificationResponse {
    /// The notification without an arrival cursor.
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
            sync_cursor: None,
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
    /// The cursor of the next page; `null` on the last page. A score cursor in list mode, an
    /// arrival cursor to pass as `after` in catch-up mode.
    #[schema(
        required = true,
        pattern = r"^([0-9]{1,19}|n1\.[0-9a-f]{16}\.[0-9]{1,16})$",
        example = "1043"
    )]
    pub next_cursor: Option<String>,
    /// The cursor to store: in list mode the newest arrival cursor of the owner, in catch-up mode
    /// the cursor to resume from; `null` for an owner with nothing stored. A cursor is complete
    /// only for the view that produced it.
    #[schema(
        required = true,
        pattern = r"^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$",
        example = "n1.00000000000000ff.1043"
    )]
    pub resume_cursor: Option<String>,
    /// Whether a notification that the client has not seen may be gone; always `false` in list
    /// mode.
    pub retention_gap: bool,
}

impl From<NotificationPage> for NotificationPageResponse {
    fn from(page: NotificationPage) -> Self {
        Self {
            items: page
                .items
                .into_iter()
                .map(NotificationResponse::from)
                .collect(),
            next_cursor: page.next_cursor.map(|cursor| match cursor {
                NextCursor::Score(score) => score.to_string(),
                NextCursor::Arrival(start) => start.to_string(),
            }),
            resume_cursor: page.resume_cursor.map(|start| start.to_string()),
            retention_gap: page.retention_gap,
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

/// The state digest of an owner: the tag that changes whenever what a client can see changes, the
/// newest cursor and the unread count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
#[schema(as = NotificationState)]
pub struct NotificationStateResponse {
    /// The strong `ETag` of the state, quotes included; equal to the header `ETag`.
    #[schema(example = "\"d1.0123456789abcdef.1043.1000.7.3\"")]
    pub etag: String,
    /// The cursor of the newest stored notification, `n1.<epoch>.<key>`; null for an owner who
    /// has none. Valid as `after` for the owner's own views.
    #[schema(example = "n1.00000000000000ff.1043")]
    pub newest_cursor: Option<String>,
    /// The exact number of the unread notifications that are not deleted.
    #[schema(minimum = 0, example = 3)]
    pub unread: u64,
}

impl From<NotificationState> for NotificationStateResponse {
    fn from(state: NotificationState) -> Self {
        Self {
            etag: state.etag,
            newest_cursor: state.newest_cursor.map(|cursor| cursor.to_string()),
            unread: state.unread.value(),
        }
    }
}

/// The `If-None-Match` header of the state route, as a parameter of the document. A documentation
/// type: the handler reads the header from the `HeaderMap`.
#[derive(Debug)]
pub struct IfNoneMatchHeader;

impl IntoParams for IfNoneMatchHeader {
    /// The one optional header parameter `If-None-Match`.
    fn into_params(_parameter_in: impl Fn() -> Option<ParameterIn>) -> Vec<Parameter> {
        vec![
            ParameterBuilder::new()
                .name("If-None-Match")
                .parameter_in(ParameterIn::Header)
                .required(Required::False)
                .description(Some(IF_NONE_MATCH_TEXT))
                .schema(Some(ObjectBuilder::new().schema_type(Type::String)))
                .example(Some(json!(EXAMPLE_ETAG)))
                .build(),
        ]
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
        "syncCursor": EXAMPLE_SYNC_CURSOR,
    })
}

#[cfg(test)]
mod tests;
