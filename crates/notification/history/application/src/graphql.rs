//! GraphQL adapter of the history: the object types, the query and the mutation root.
//!
//! The query fields are `notifications`, `notificationState` and `unreadNotificationCount`; the mutation fields are
//! `markNotificationRead`, `markAllNotificationsRead` and `deleteNotification`. The resolvers call
//! the same use-case functions as the REST handlers, so both transports check the same input and
//! give the same answers. A faulty input is `VALIDATION_FAILED` with the
//! violation of the REST problem, a notification that does not exist, belongs to another owner or
//! is deleted is `NOT_FOUND` with one message for the three cases, and a history that is disabled
//! or whose database cannot be reached is `SERVICE_UNAVAILABLE`; no message holds a value of the
//! request.

use std::borrow::Cow;

use async_graphql::parser::types::Field;
use async_graphql::registry::{Deprecation, MetaInputValue, MetaType, Registry};
use async_graphql::resolver_utils::resolve_container;
use async_graphql::types::Json;
use async_graphql::{
    ContainerType, Context, ContextSelectionSet, Error, ErrorExtensions as _, ID, Object,
    ObjectType, OutputType, Positioned, ServerResult, SimpleObject, Value as GraphqlValue,
};
use history_domain::HistoryError;
use serde_json::{Map, Value};
use shared_application::graphql::problem_to_error;
use shared_application::http::Problem;

use crate::error::HistoryFailure;
use crate::http::HistoryApi;
use crate::http::dto::NotificationStateResponse;
use crate::http::dto::{ListParams, NotificationPageResponse, NotificationResponse};
use crate::http::handler::{delete, list, mark_all_read, mark_read, notification_state_of, unread};

/// A notification of the history: a stable type code and allow-listed parameters, never a sentence.
#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
#[graphql(name = "Notification")]
pub struct NotificationObject {
    /// The id of the notification: the id of the event that made it.
    pub id: ID,
    /// The stable type code of the event.
    #[graphql(name = "type")]
    pub type_code: String,
    /// When the event occurred, RFC 3339 in UTC.
    pub occurred_at: String,
    /// Whether the owner marked the notification read.
    pub read: bool,
    /// The allow-listed members of the event data: texts, numbers and booleans.
    pub parameters: Json<Map<String, Value>>,
    /// The arrival cursor, valid as `after` for the view it was read in; null without a key.
    pub sync_cursor: Option<String>,
}

impl From<NotificationResponse> for NotificationObject {
    fn from(response: NotificationResponse) -> Self {
        Self {
            id: ID(response.id),
            type_code: response.type_code,
            occurred_at: response.occurred_at,
            read: response.read,
            parameters: Json(response.parameters),
            sync_cursor: response.sync_cursor,
        }
    }
}

/// One page of the history: newest first, or oldest arrival first in a catch-up.
#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
#[graphql(name = "NotificationPage")]
pub struct NotificationPageObject {
    /// The notifications of the page.
    pub items: Vec<NotificationObject>,
    /// The cursor of the next page, null on the last page; in a catch-up the `after` of the next call.
    pub next_cursor: Option<String>,
    /// The cursor to store: the newest of the owner for a list, the one to resume from for a catch-up.
    pub resume_cursor: Option<String>,
    /// Whether a notification the client has not seen may be gone; always false for a list.
    pub retention_gap: bool,
}

impl From<NotificationPageResponse> for NotificationPageObject {
    fn from(response: NotificationPageResponse) -> Self {
        Self {
            items: response
                .items
                .into_iter()
                .map(NotificationObject::from)
                .collect(),
            next_cursor: response.next_cursor,
            resume_cursor: response.resume_cursor,
            retention_gap: response.retention_gap,
        }
    }
}

/// What a client can see of an owner: the tag of the state, the newest cursor and the unread count.
#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
#[graphql(name = "NotificationState")]
pub struct NotificationStateObject {
    /// The strong tag of the state, quotes included; it changes whenever what a client can see changes.
    pub etag: String,
    /// The cursor of the newest stored notification, null for a user who has none.
    pub newest_cursor: Option<String>,
    /// The exact number of the unread, not deleted notifications.
    pub unread: i32,
    /// Whether `ifNoneMatch` held the current tag; false when it is absent.
    pub unchanged: bool,
}

/// The schema was built without the `HistoryApi` data.
#[derive(Debug, thiserror::Error)]
#[error("the GraphQL schema has no HistoryApi data")]
struct MissingState;

fn state<'ctx>(ctx: &Context<'ctx>) -> async_graphql::Result<&'ctx HistoryApi> {
    ctx.data::<HistoryApi>()
        .map_err(|_error| problem_to_error(Problem::internal(&MissingState)))
}

/// The error of a failed operation: the violation of the problem for an invalid input, otherwise
/// the fixed text of the failure with the code `NOT_FOUND` or `SERVICE_UNAVAILABLE`.
fn failure_to_error(failure: HistoryFailure) -> Error {
    match failure.0 {
        HistoryError::InvalidInput(_invalid) => problem_to_error(Problem::from(failure)),
        HistoryError::NotFound => coded(failure, "NOT_FOUND"),
        HistoryError::CursorUnknown => coded(failure, "CURSOR_UNKNOWN"),
        HistoryError::Unavailable => coded(failure, "SERVICE_UNAVAILABLE"),
    }
}

/// An error with the text of `failure` and the stable `code`.
fn coded(failure: HistoryFailure, code: &'static str) -> Error {
    Error::new(failure.to_string()).extend_with(|_error, extensions| {
        extensions.set("code", code);
    })
}

/// The name of the `notifications` field.
const NOTIFICATIONS: &str = "notifications";
/// The arguments of the `notifications` field with their GraphQL types, in the order of the REST
/// query parameters. `limit` is the only one with a default.
const NOTIFICATIONS_ARGUMENTS: [(&str, &str, Option<&str>); 8] = [
    ("userId", "String!", None),
    ("cursor", "String", None),
    ("limit", "Int!", Some("30")),
    ("after", "String", None),
    ("since", "String", None),
    ("types", "[String!]", None),
    ("projectId", "String", None),
    ("withoutProject", "Boolean", None),
];

/// The arguments of the `notifications` field.
///
/// The field has eight arguments and the `Object` macro passes each one as a parameter of the
/// resolver, next to `self` and the context, which is more than the argument limit of the lint
/// policy. The macro-declared field therefore has no argument: [`NotificationsQuery`] declares
/// the eight in the schema ([`declare_arguments`]) and the resolver reads them here, from the
/// same selection, with the same coercion as the macro.
#[derive(Debug)]
struct Arguments {
    user_id: String,
    cursor: Option<String>,
    limit: i32,
    after: Option<String>,
    since: Option<String>,
    types: Option<Vec<String>>,
    project_id: Option<String>,
    without_project: Option<bool>,
}

impl Arguments {
    /// The arguments of the selected `notifications` field.
    ///
    /// # Errors
    ///
    /// The server error of an argument that does not coerce to its declared type; the validation
    /// of the document rejects such a document before the field runs.
    fn read(ctx: &Context<'_>) -> async_graphql::Result<Self> {
        Ok(Self {
            user_id: ctx.param_value::<String>("userId", None)?.1,
            cursor: ctx.param_value::<Option<String>>("cursor", None)?.1,
            limit: ctx.param_value::<i32>("limit", Some(|| 30))?.1,
            after: ctx.param_value::<Option<String>>("after", None)?.1,
            since: ctx.param_value::<Option<String>>("since", None)?.1,
            types: ctx.param_value::<Option<Vec<String>>>("types", None)?.1,
            project_id: ctx.param_value::<Option<String>>("projectId", None)?.1,
            without_project: ctx.param_value::<Option<bool>>("withoutProject", None)?.1,
        })
    }
}

impl From<Arguments> for ListParams {
    fn from(arguments: Arguments) -> Self {
        Self {
            user_id: Some(arguments.user_id),
            cursor: arguments.cursor,
            limit: Some(arguments.limit.to_string()),
            after: arguments.after,
            since: arguments.since,
            types: arguments.types,
            project_id: arguments.project_id,
            without_project: arguments.without_project.map(|flag| flag.to_string()),
        }
    }
}

/// One argument of the field, without description or directive.
fn argument(name: &str, ty: &str, default_value: Option<&str>) -> (String, MetaInputValue) {
    let value = MetaInputValue {
        name: name.to_owned(),
        description: None,
        ty: ty.to_owned(),
        deprecation: Deprecation::NoDeprecated,
        default_value: default_value.map(str::to_owned),
        visible: None,
        inaccessible: false,
        tags: Vec::new(),
        is_secret: false,
        directive_invocations: Vec::new(),
    };
    (name.to_owned(), value)
}

/// Adds the eight arguments to the `notifications` field that the macro registered without any.
fn declare_arguments(registry: &mut Registry) {
    if let Some(MetaType::Object { fields, .. }) =
        registry.types.get_mut(&*QueryFields::type_name())
        && let Some(field) = fields.get_mut(NOTIFICATIONS)
    {
        field.args.extend(
            NOTIFICATIONS_ARGUMENTS
                .iter()
                .map(|(name, ty, default)| argument(name, ty, *default)),
        );
    }
}

/// The fields of the query root, declared with the `Object` macro; `notifications` has no
/// argument here.
#[derive(Debug, Default)]
struct QueryFields;

#[Object]
impl QueryFields {
    /// Retrieves one page of the notifications of a user, newest first; with `after` or `since` a catch-up. An `after` is `0` or `n1.<16 hexadecimal digits>.<key>`, the key at most 9007199254740991.
    async fn notifications(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<NotificationPageObject> {
        let params = ListParams::from(Arguments::read(ctx)?);
        let page = list(state(ctx)?, params).await.map_err(failure_to_error)?;
        Ok(NotificationPageResponse::from(page).into())
    }

    /// Retrieves the state digest of a user; `unchanged` says whether `ifNoneMatch` holds the current tag.
    async fn notification_state(
        &self,
        ctx: &Context<'_>,
        user_id: String,
        if_none_match: Option<String>,
    ) -> async_graphql::Result<NotificationStateObject> {
        let answer = notification_state_of(state(ctx)?, Some(user_id), if_none_match.as_deref())
            .await
            .map_err(failure_to_error)?;
        let body = NotificationStateResponse::from(answer.state);
        Ok(NotificationStateObject {
            etag: body.etag,
            newest_cursor: body.newest_cursor,
            unread: i32::try_from(body.unread).unwrap_or(i32::MAX),
            unchanged: answer.unchanged,
        })
    }

    /// Retrieves the exact number of the unread, not deleted notifications of a user.
    async fn unread_notification_count(
        &self,
        ctx: &Context<'_>,
        user_id: String,
    ) -> async_graphql::Result<i32> {
        let count = unread(state(ctx)?, Some(user_id))
            .await
            .map_err(failure_to_error)?;
        Ok(i32::try_from(count.value()).unwrap_or(i32::MAX))
    }
}

/// Query root of the history: the fields of `QueryFields` with the arguments of `notifications`.
#[derive(Debug, Default)]
pub struct NotificationsQuery;

impl ContainerType for NotificationsQuery {
    async fn resolve_field(&self, ctx: &Context<'_>) -> ServerResult<Option<GraphqlValue>> {
        QueryFields.resolve_field(ctx).await
    }
}

impl OutputType for NotificationsQuery {
    fn type_name() -> Cow<'static, str> {
        QueryFields::type_name()
    }

    fn create_type_info(registry: &mut Registry) -> String {
        let name = QueryFields::create_type_info(registry);
        declare_arguments(registry);
        name
    }

    async fn resolve(
        &self,
        ctx: &ContextSelectionSet<'_>,
        _field: &Positioned<Field>,
    ) -> ServerResult<GraphqlValue> {
        resolve_container(ctx, self).await
    }
}

impl ObjectType for NotificationsQuery {}

/// Mutation root of the history.
#[derive(Debug, Default)]
pub struct NotificationsMutation;

#[Object]
impl NotificationsMutation {
    /// Marks a notification of a user read; marking one that is read already succeeds.
    async fn mark_notification_read(
        &self,
        ctx: &Context<'_>,
        user_id: String,
        id: ID,
    ) -> async_graphql::Result<bool> {
        mark_read(state(ctx)?, Some(user_id), &id)
            .await
            .map_err(failure_to_error)?;
        Ok(true)
    }

    /// Marks every notification of a user read.
    async fn mark_all_notifications_read(
        &self,
        ctx: &Context<'_>,
        user_id: String,
    ) -> async_graphql::Result<bool> {
        mark_all_read(state(ctx)?, Some(user_id))
            .await
            .map_err(failure_to_error)?;
        Ok(true)
    }

    /// Deletes a notification of a user; a replay of its event does not bring it back.
    async fn delete_notification(
        &self,
        ctx: &Context<'_>,
        user_id: String,
        id: ID,
    ) -> async_graphql::Result<bool> {
        delete(state(ctx)?, Some(user_id), &id)
            .await
            .map_err(failure_to_error)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
