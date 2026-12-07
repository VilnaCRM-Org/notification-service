//! The GraphQL subscription of the event stream: the per-request link between a subscription
//! transport and the `events` field, the `Event` object, which resolves from the frame that the
//! hub shares (NFR-1), so the event object is read once per event and not once per subscriber,
//! and the subscription root.
//!
//! The field checks its arguments, registers one hub subscriber and reports through the link
//! whether the hub took or refused it. Its stream takes no step until the transport releases the
//! link, so nothing reads the window or the broker before the head (FR-9, NFR-2); then it yields
//! one `Event` per frame and hands each event id to the link (FR-10).

use std::borrow::Cow;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_graphql::parser::types::Field;
use async_graphql::registry::{Deprecation, MetaInputValue, MetaType, Registry};
use async_graphql::{
    Context, ContextSelectionSet, ErrorExtensions as _, InputType, Json, Object, OutputType,
    Positioned, Response, ServerResult, SubscriptionType,
};
use axum::http::HeaderValue;
use event_stream_domain::{
    CatchUpCursor, Cursor, EventType, ScopeId, Sequence, StreamIdentity, Transport,
};
use futures_util::stream::{self, BoxStream, Stream, StreamExt as _};
use shared_application::graphql::problem_to_error;
use shared_application::http::Problem;
use tokio::sync::watch;
use tokio::task::coop::consume_budget;

use super::state;
use crate::http::EventStreamState;
use crate::http::catch_up::{
    CURSOR_UNKNOWN_TEXT, CatchUpFeed, CatchUpRequest, FeedItem, FeedStep, Signal,
};
use crate::http::dto::{
    CursorFault, parse_names, parse_notification_cursor, parse_scope, read_cursor, types_problem,
};
use crate::http::frame::Frame;
use crate::http::handler::CATCH_UP_UNAVAILABLE;
use crate::http::hub::HubError;
use crate::http::identity::IamHeaders;
use crate::http::subscription::{Subscription, SubscriptionRequest, log_replay_failed};

/// The transport that `replay failed` names for a GraphQL subscription (FR-19 (c), FR-22).
const TRANSPORT: &str = "graphql-sse";

/// Where the subscription of one request stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamPhase {
    /// No subscriber registered yet; also the phase of every query.
    Pending,
    /// The `events` field registered its hub subscriber.
    Opened,
    /// The hub refused the subscriber; nothing is registered.
    Refused(HubError),
    /// The transport wrote the head; the subscription may take its first step.
    Released,
}

/// The per-request link between a subscription transport and the `events` field. The transport
/// puts one clone into the request data and keeps the other.
#[derive(Debug, Clone)]
pub struct StreamLink {
    inner: Arc<LinkInner>,
}

#[derive(Debug)]
struct LinkInner {
    /// The `Last-Event-ID` header of the request, read by the field (FR-11).
    last_event_id: Option<HeaderValue>,
    /// The principal headers of the request, read by the field (D8).
    iam_headers: IamHeaders,
    /// `Pending` -> `Opened` -> `Released`, or `Pending` -> `Refused`.
    phase: watch::Sender<StreamPhase>,
    /// The event id behind the last result the field yielded; 0 when none.
    delivered: AtomicU64,
    /// Whether the transport writes `complete` once the results end (an unknown cursor).
    completes: AtomicBool,
}

impl StreamLink {
    /// A `Pending` link carrying the `Last-Event-ID` header of the request and no principal
    /// header.
    #[must_use]
    pub fn new(last_event_id: Option<HeaderValue>) -> Self {
        Self::with_iam_headers(last_event_id, IamHeaders::default())
    }

    /// A `Pending` link carrying the `Last-Event-ID` header and the principal headers of the
    /// request, which the field reads like the cursor (D8).
    #[must_use]
    pub fn with_iam_headers(last_event_id: Option<HeaderValue>, iam_headers: IamHeaders) -> Self {
        Self {
            inner: Arc::new(LinkInner {
                last_event_id,
                iam_headers,
                phase: watch::Sender::new(StreamPhase::Pending),
                delivered: AtomicU64::new(0),
                completes: AtomicBool::new(false),
            }),
        }
    }

    /// The current phase.
    #[must_use]
    pub fn phase(&self) -> StreamPhase {
        *self.inner.phase.borrow()
    }

    /// Completes once the phase is not `Pending`: the field registered its subscriber or the hub
    /// refused it.
    pub async fn decided(&self) {
        self.wait_for(|phase| *phase != StreamPhase::Pending).await;
    }

    /// Turns `Opened` into `Released`, which lets the subscription take its first step; called by
    /// the transport once it decided to write the head. Any other phase stays as it is.
    pub fn release(&self) {
        self.inner.phase.send_if_modified(|phase| {
            let opened = *phase == StreamPhase::Opened;
            if opened {
                *phase = StreamPhase::Released;
            }
            opened
        });
    }

    /// The id of the last yielded result, once: a second call before the next result answers
    /// `None`, and so does a call before the first one.
    #[must_use]
    pub fn take_delivered(&self) -> Option<Sequence> {
        Sequence::new(self.inner.delivered.swap(0, Ordering::Relaxed)).ok()
    }

    /// Whether the transport writes `complete` after the last result: the subscription ended with
    /// the error result of an unknown cursor.
    #[must_use]
    pub fn completes(&self) -> bool {
        self.inner.completes.load(Ordering::Relaxed)
    }

    /// The `Last-Event-ID` header of the request.
    pub(crate) fn last_event_id(&self) -> Option<&HeaderValue> {
        self.inner.last_event_id.as_ref()
    }

    /// The principal headers of the request.
    pub(crate) fn iam_headers(&self) -> &IamHeaders {
        &self.inner.iam_headers
    }

    /// The results end with `complete`.
    pub(crate) fn complete_after_end(&self) {
        self.inner.completes.store(true, Ordering::Relaxed);
    }

    /// The field registered its hub subscriber.
    pub(crate) fn opened(&self) {
        self.inner.phase.send_replace(StreamPhase::Opened);
    }

    /// The hub refused the subscriber with `error`.
    pub(crate) fn refused(&self, error: HubError) {
        self.inner.phase.send_replace(StreamPhase::Refused(error));
    }

    /// Completes once the phase is `Released`.
    pub(crate) async fn released(&self) {
        self.wait_for(|phase| *phase == StreamPhase::Released).await;
    }

    /// The field yielded the result of the event `sequence`. The whole response stream is polled
    /// in the connection's task, so the writer and the reader are one task and `Relaxed` suffices.
    pub(crate) fn delivered(&self, sequence: Sequence) {
        self.inner
            .delivered
            .store(sequence.value(), Ordering::Relaxed);
    }

    /// Completes once `done` holds for the phase; the sender lives as long as the link, so the
    /// wait ends only through `done`.
    async fn wait_for(&self, done: impl FnMut(&StreamPhase) -> bool) {
        let mut phase = self.inner.phase.subscribe();
        drop(phase.wait_for(done).await);
    }
}

/// An event of a subscribed type: the same object as a WebSocket frame.
///
/// It holds the frame the hub shares, so its fields are read from the frame and not built per
/// subscriber; the one other object is the `CatchUp` event.
#[derive(Debug, Clone)]
pub struct EventObject(Source);

/// What an event object reads its members from.
#[derive(Debug, Clone)]
enum Source {
    /// The frame the hub shares.
    Frame(Arc<Frame>),
    /// The `CatchUp` event of status `live` or `behind`: its id and its data.
    CatchUp {
        id: String,
        data: async_graphql::Value,
    },
}

impl From<Arc<Frame>> for EventObject {
    fn from(frame: Arc<Frame>) -> Self {
        Self(Source::Frame(frame))
    }
}

impl Source {
    /// The `CatchUp` event of `signal`, whose id is `id`.
    fn catch_up(signal: &Signal, id: String) -> Self {
        Self::CatchUp {
            id,
            data: signal.graphql_data(),
        }
    }
}

/// An event of a subscribed type: the same object as a WebSocket frame. With a `notificationCursor`, one event has the type `CatchUp` (never an event type): after the missed notifications, with the data `{"status":"live","retentionGap":false,"cursor":"..."}` (`retentionGap` is true when a notification the client has not seen was removed), or, when the store is behind, with the data `{"status":"behind","cursor":"..."}`. Its `id` is the id of the last event written, the floor of the connection or `0`, and a client may send it back as `lastEventId` or `Last-Event-ID`: a catch-up reconnect repeats at worst and never drops a stored notification because of it.
#[Object(name = "Event")]
impl EventObject {
    /// Event id: the Kafka offset of the event plus one, in decimal; the cursor of a resume.
    async fn id(&self) -> &str {
        match &self.0 {
            Source::Frame(frame) => frame.id(),
            Source::CatchUp { id, .. } => id,
        }
    }

    /// Event type name.
    #[graphql(name = "type")]
    async fn event_type(&self) -> &str {
        match &self.0 {
            Source::Frame(frame) => frame.event_type().as_str(),
            Source::CatchUp { .. } => EventType::SIGNAL,
        }
    }

    /// The event object the producer wrote: envelope id, type, occurredAt and data.
    // More than half of the complexity limit 1 000: a document selects `data` at most once (FR-1).
    #[graphql(complexity = 501)]
    async fn data(&self) -> EventData<'_> {
        EventData(match &self.0 {
            Source::Frame(frame) => frame.graphql_data(),
            Source::CatchUp { data, .. } => data,
        })
    }
}

/// The event object of a frame as the `JSON` scalar: the type of `Json<async_graphql::Value>`,
/// resolved by a clone of the value the frame read once, where `Json` would encode its value
/// again for every subscriber.
#[derive(Debug)]
struct EventData<'frame>(&'frame async_graphql::Value);

impl OutputType for EventData<'_> {
    fn type_name() -> Cow<'static, str> {
        <Json<async_graphql::Value> as OutputType>::type_name()
    }

    fn create_type_info(registry: &mut Registry) -> String {
        <Json<async_graphql::Value> as OutputType>::create_type_info(registry)
    }

    fn resolve(
        &self,
        _ctx: &ContextSelectionSet<'_>,
        _field: &Positioned<Field>,
    ) -> impl Future<Output = ServerResult<async_graphql::Value>> + Send {
        std::future::ready(Ok(self.0.clone()))
    }
}

/// The request was run without the [`StreamLink`] that every subscription transport adds.
#[derive(Debug, thiserror::Error)]
#[error("the GraphQL request has no StreamLink data")]
struct MissingLink;

/// The link of the request; its absence is a wiring fault, logged once by `Problem::internal`.
fn link<'ctx>(ctx: &Context<'ctx>) -> async_graphql::Result<&'ctx StreamLink> {
    ctx.data::<StreamLink>()
        .map_err(|_error| problem_to_error(Problem::internal(&MissingLink)))
}

/// The subscription the arguments ask for: the types first, then the scope, then the cursor of the
/// carrier that wins, the header over the argument (FR-11, FR-13).
///
/// # Errors
///
/// The 422 problem of the first faulty argument group: one violation for the types or the cursor,
/// one for each faulty id of the scope.
fn request(
    types: &[String],
    scope: (Option<&str>, Option<&str>),
    link: &StreamLink,
    last_event_id: Option<&str>,
    identity: StreamIdentity,
) -> Result<SubscriptionRequest, Problem> {
    let types = parse_names(types.iter().map(String::as_str)).map_err(types_problem)?;
    let scope = parse_scope(scope.0, scope.1)?;
    let cursor =
        read_cursor(link.last_event_id(), last_event_id).map_err(CursorFault::violation)?;
    Ok(SubscriptionRequest {
        types,
        cursor,
        transport: Transport::GraphqlSse,
        scope,
        identity,
    })
}

/// Registers the hub subscriber and reports the outcome through the link. A refusal is not
/// logged here: the transport answers it with the 503 problem, which logs it once (FR-16).
///
/// # Errors
///
/// The error of the hub's refusal, with the hub's text.
fn open(
    state: &EventStreamState,
    link: &StreamLink,
    request: SubscriptionRequest,
) -> async_graphql::Result<Subscription> {
    match state.subscriptions.open(request) {
        Ok(subscription) => {
            link.opened();
            Ok(subscription)
        }
        Err(error) => {
            link.refused(error);
            Err(async_graphql::Error::new(error.to_string()))
        }
    }
}

/// The subscription and the link that its stream owns; dropping the stream drops the subscriber
/// and frees its slot (FR-19 (a)).
type Live = (Subscription, StreamLink);

/// The events of the subscription, once the transport released the link (FR-9).
fn events(subscription: Subscription, link: StreamLink) -> impl Stream<Item = EventObject> {
    stream::once(async move {
        link.released().await;
        stream::unfold((subscription, link), next_event)
    })
    .flatten()
}

/// The next event, its id handed to the link first; at the end, `replay failed` when a replay
/// could not read Kafka (FR-19 (c)), and nothing when the hub closed.
async fn next_event((mut subscription, link): Live) -> Option<(EventObject, Live)> {
    if let Some(frame) = subscription.next().await {
        link.delivered(frame.sequence());
        return Some((EventObject::from(frame), (subscription, link)));
    }
    if let Some(error) = subscription.failure() {
        log_replay_failed(TRANSPORT, error);
    }
    None
}

/// The error result of a failure: `message` and the stable `code`.
fn coded(message: &str, code: &'static str) -> async_graphql::Error {
    async_graphql::Error::new(message).extend_with(|_error, extensions| {
        extensions.set("code", code);
    })
}

/// The feed of a catch-up subscription, with what its `CatchUp` event needs.
struct LiveFeed {
    feed: CatchUpFeed,
    link: StreamLink,
    /// The floor `L` of the connection: the Kafka cursor of the request, or 0.
    floor: Cursor,
    /// The id of the last event written.
    written: Option<Sequence>,
}

impl LiveFeed {
    /// The result of `item`: the event of a frame, the `CatchUp` event of a signal that goes on
    /// (`live` or `behind`), or the error result of an unknown cursor, after which the transport
    /// writes `complete`.
    fn result_of(&mut self, item: FeedItem) -> async_graphql::Result<EventObject> {
        match item {
            FeedItem::Frame(frame) => {
                if frame.carries_id() {
                    self.link.delivered(frame.sequence());
                }
                self.written = Some(frame.sequence());
                Ok(EventObject::from(frame))
            }
            FeedItem::Signal(Signal::Reset) => {
                self.link.complete_after_end();
                Err(coded(CURSOR_UNKNOWN_TEXT, "CURSOR_UNKNOWN"))
            }
            FeedItem::Signal(signal) => {
                let id = self
                    .written
                    .map_or_else(|| self.floor.value(), Sequence::value);
                Ok(EventObject(Source::catch_up(&signal, id.to_string())))
            }
        }
    }
}

/// The results of a catch-up subscription, once the transport released the link (FR-9).
fn feed_events(
    feed: CatchUpFeed,
    link: StreamLink,
    floor: Cursor,
) -> impl Stream<Item = async_graphql::Result<EventObject>> {
    stream::once(async move {
        link.released().await;
        let live = LiveFeed {
            feed,
            link,
            floor,
            written: None,
        };
        stream::unfold(live, next_feed_event)
    })
    .flatten()
}

/// The next result of a feed; at the end, `replay failed` when a replay could not read Kafka
/// (FR-19 (c)), and nothing when the store could not be read, the cursor was unknown or the hub
/// closed.
async fn next_feed_event(
    mut live: LiveFeed,
) -> Option<(async_graphql::Result<EventObject>, LiveFeed)> {
    loop {
        match live.feed.step().await {
            FeedStep::Item(item) => {
                let result = live.result_of(item);
                return Some((result, live));
            }
            FeedStep::Idle => consume_budget().await,
            FeedStep::End(_end) => {
                if let Some(error) = live.feed.subscription().failure() {
                    log_replay_failed(TRANSPORT, error);
                }
                return None;
            }
        }
    }
}

/// The feed of the subscription that names a notification cursor: the 503 error result while the
/// history is disabled, checked before the subscriber registers, then the subscriber at the hub
/// position and the feed in front of it.
///
/// # Errors
///
/// The error result of a disabled history, or of the hub's refusal.
fn resume(
    state: &EventStreamState,
    link: &StreamLink,
    request: SubscriptionRequest,
    owner: ScopeId,
    cursor: CatchUpCursor,
) -> async_graphql::Result<BoxStream<'static, async_graphql::Result<EventObject>>> {
    let catch_up = state
        .catch_up
        .as_ref()
        .ok_or_else(|| coded(CATCH_UP_UNAVAILABLE, "SERVICE_UNAVAILABLE"))?;
    let floor = request.cursor;
    let feed_request = CatchUpRequest::new(owner, &request.types, &request.scope, cursor, floor);
    let subscription = open(
        state,
        link,
        SubscriptionRequest {
            cursor: None,
            ..request
        },
    )?;
    let feed = catch_up.feed(subscription, feed_request);
    Ok(feed_events(feed, link.clone(), floor.unwrap_or(Cursor::START)).boxed())
}

/// The name of the subscription field.
const EVENTS: &str = "events";
/// The argument of the field that lists the event types.
const TYPES: &str = "types";
/// The argument of the field that scopes the events to one user.
const USER_ID: &str = "userId";
/// The argument of the field that scopes the events to one project.
const PROJECT_ID: &str = "projectId";
/// The argument of the field that resumes after an event id.
const LAST_EVENT_ID: &str = "lastEventId";
/// The argument of the field that resumes after a notification cursor.
const NOTIFICATION_CURSOR: &str = "notificationCursor";

/// The arguments of the `events` field.
///
/// The field has five arguments and the `Subscription` macro passes each one as a parameter of
/// the resolver, next to `self` and the context, which is more than the argument limit of the
/// lint policy. The macro-declared field therefore has no argument: the root declares the five
/// in the schema ([`declare_arguments`]) and the resolver reads them here, from the same
/// selection, with the same coercion as the macro.
#[derive(Debug)]
struct Arguments {
    types: Vec<String>,
    user_id: Option<String>,
    project_id: Option<String>,
    last_event_id: Option<String>,
    notification_cursor: Option<String>,
}

impl Arguments {
    /// The arguments of the selected `events` field.
    ///
    /// # Errors
    ///
    /// The server error of an argument that does not coerce to its declared type; the validation
    /// of the document rejects such a document before the field runs.
    fn read(ctx: &Context<'_>) -> async_graphql::Result<Self> {
        Ok(Self {
            types: ctx.param_value::<Vec<String>>(TYPES, None)?.1,
            user_id: ctx.param_value::<Option<String>>(USER_ID, None)?.1,
            project_id: ctx.param_value::<Option<String>>(PROJECT_ID, None)?.1,
            last_event_id: ctx.param_value::<Option<String>>(LAST_EVENT_ID, None)?.1,
            notification_cursor: ctx
                .param_value::<Option<String>>(NOTIFICATION_CURSOR, None)?
                .1,
        })
    }

    /// The scope of the subscription: the user id and the project id.
    fn scope(&self) -> (Option<&str>, Option<&str>) {
        (self.user_id.as_deref(), self.project_id.as_deref())
    }
}

/// One argument of the field, without description, default or directive.
fn argument(name: &str, ty: String) -> (String, MetaInputValue) {
    let value = MetaInputValue {
        name: name.to_owned(),
        description: None,
        ty,
        deprecation: Deprecation::NoDeprecated,
        default_value: None,
        visible: None,
        inaccessible: false,
        tags: Vec::new(),
        is_secret: false,
        directive_invocations: Vec::new(),
    };
    (name.to_owned(), value)
}

/// Adds the five arguments to the `events` field that the macro registered without any.
fn declare_arguments(registry: &mut Registry) {
    let required_names = <Vec<String> as InputType>::create_type_info(registry);
    let optional_id = <Option<String> as InputType>::create_type_info(registry);
    if let Some(MetaType::Object { fields, .. }) = registry.types.get_mut(&*Events::type_name())
        && let Some(field) = fields.get_mut(EVENTS)
    {
        field.args.extend([
            argument(TYPES, required_names),
            argument(USER_ID, optional_id.clone()),
            argument(PROJECT_ID, optional_id.clone()),
            argument(LAST_EVENT_ID, optional_id.clone()),
            argument(NOTIFICATION_CURSOR, optional_id),
        ]);
    }
}

/// The `events` field, declared with the `Subscription` macro and without arguments.
#[derive(Debug, Default)]
struct Events;

#[async_graphql::Subscription(name = "EventStreamSubscription")]
impl Events {
    /// Streams every event of the listed types (1 to 100 names) that is for the given userId and projectId (1 to 128 characters of A-Z a-z 0-9 . _ : -, both optional; an event that carries an id is delivered only when it matches, an event without one to everyone); with lastEventId or the Last-Event-ID header, every retained event after that id comes first (with notificationCursor, the stored notifications after that cursor are replayed whatever the id is, so a frame at or below the id may repeat, and the live part starts after the replay boundary: the events at or below it that the history does not keep are not replayed, so a client that needs them subscribes without notificationCursor; the id is a floor of the live events only while the stream is behind, and when it is above the replay boundary the live events between the boundary and the id may repeat, which the envelope id removes; the id 0 sets no floor); with notificationCursor (`0` or `n1.<16 hexadecimal digits>.<key>`, the key at most 9007199254740991; it needs userId), the notifications missed since that cursor come first, each with its cursor. The stream ends when IAM revokes the session or the access of the user (the gateway headers `X-IAM-*` name them); the client then reconnects with a fresh token.
    async fn events(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<impl Stream<Item = async_graphql::Result<EventObject>>> {
        let state = state(ctx)?;
        let link = link(ctx)?;
        let arguments = Arguments::read(ctx)?;
        let (identity, invalid) = link.iam_headers().read();
        let request = request(
            &arguments.types,
            arguments.scope(),
            link,
            arguments.last_event_id.as_deref(),
            identity,
        )
        .map_err(problem_to_error)?;
        let resumed =
            parse_notification_cursor(&request.scope, arguments.notification_cursor.as_deref())
                .map_err(problem_to_error)?;
        let results = match resumed {
            Some((owner, cursor)) => resume(state, link, request, owner, cursor)?,
            None => events(open(state, link, request)?, link.clone())
                .map(Ok)
                .boxed(),
        };
        invalid.report(state.iam_metrics.as_ref());
        // The `Subscription` macro accepts only async fields; the stream is ready at once.
        std::future::ready(Ok(results)).await
    }
}

/// Subscription root of the event stream: the `events` field with its five arguments.
#[derive(Debug, Default)]
pub struct EventStreamSubscription;

/// The one `events` field; it holds no state, so the root lends the same value to every request.
static EVENTS_FIELD: Events = Events;

impl SubscriptionType for EventStreamSubscription {
    fn type_name() -> Cow<'static, str> {
        Events::type_name()
    }

    fn create_type_info(registry: &mut Registry) -> String {
        let name = Events::create_type_info(registry);
        declare_arguments(registry);
        name
    }

    fn create_field_stream<'life>(
        &'life self,
        ctx: &'life Context<'_>,
    ) -> Option<Pin<Box<dyn Stream<Item = Response> + Send + 'life>>> {
        EVENTS_FIELD.create_field_stream(ctx)
    }
}

#[cfg(test)]
mod tests;
