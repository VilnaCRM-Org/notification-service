use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use axum::body::Bytes;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes};
use event_stream_domain::{
    Batch, CatchUpCursor, CloseWindow, Closure, ClosureTarget, Cursor, EventType, PrincipalText,
    Scope, ScopeId, StreamIdentity, TopicError, TopicReplay, Transport,
};
use test_support::catch_up::metrics::RecordingCatchUpMetrics;
use test_support::catch_up::{FakeNotification, FakeOwnerNotifications};
use test_support::fixture::stored_event;
use test_support::log::{LogLine, LogRecorder};
use test_support::metrics::MetricCall;
use test_support::topic::ScriptedTopicReplay;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{advance, timeout};
use tracing::Level;

use super::{CLOSE_TIMEOUT, Connection, MAX_BATCH_BYTES, MAX_BATCH_FRAMES, serve};
use crate::http::catch_up::{CatchUpFeed, CatchUpRequest};
use crate::http::frame::Frame;
use crate::http::handler::{MAX_FRAME_BYTES, MAX_WRITE_BUFFER_BYTES, WRITE_BUFFER_BYTES};
use crate::http::hub::StreamCloser as _;
use crate::http::session::{Inbound, Session};
use crate::http::subscription::Step;
use crate::http::test_node::{Node, POSITION, event_json, node, node_with};

/// The ping period and write deadline of these tests; not the default of 15 s, so a lost setting
/// shows.
const KEEP_ALIVE: Duration = Duration::from_secs(7);

/// One millisecond less than [`KEEP_ALIVE`].
const JUST_BEFORE_KEEP_ALIVE: Duration = Duration::from_millis(6_999);

/// One millisecond less than [`CLOSE_TIMEOUT`].
const JUST_BEFORE_CLOSE_TIMEOUT: Duration = Duration::from_millis(999);

const ONE_MILLISECOND: Duration = Duration::from_millis(1);

/// How long a [`Write::Slow`] write takes: less than [`KEEP_ALIVE`], so the peer takes data in
/// every period, but two of them take longer than one.
const SLOW: Duration = Duration::from_secs(5);

/// Bounds the awaited end of a pump (time is paused, so nothing really waits).
const WAIT: Duration = Duration::from_millis(1);

/// The yields [`settle`] hands to the scheduler: enough for the pump to run every step that is
/// ready, without moving the clock.
const YIELDS: usize = 64;

/// What the scripted connection does with one write.
#[derive(Debug, Clone, Copy)]
enum Write {
    /// The socket takes the message at once.
    Accept,
    /// The transport fails.
    Fail,
    /// The socket takes the message after [`SLOW`].
    Slow,
    /// The socket never takes the message.
    Stall,
}

#[derive(Debug, Default)]
struct Script {
    /// Every message the pump tried to write, in order.
    attempts: Mutex<Vec<Message>>,
    /// The behaviour of the next writes; a write after the script is accepted.
    writes: Mutex<VecDeque<Write>>,
    /// For every flush, the number of messages fed before it, in order.
    flushes: Mutex<Vec<usize>>,
    /// The behaviour of the next flushes; a flush after the script completes at once.
    flush_writes: Mutex<VecDeque<Write>>,
}

impl Script {
    fn attempts(&self) -> Vec<Message> {
        self.attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn flushes(&self) -> Vec<usize> {
        self.flushes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn then(&self, write: Write) {
        self.writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(write);
    }

    fn then_flush(&self, write: Write) {
        self.flush_writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(write);
    }
}

/// What a scripted write does.
async fn perform(write: Write) -> Result<(), axum::Error> {
    match write {
        Write::Accept => Ok(()),
        Write::Fail => Err(axum::Error::new("the peer reset the connection")),
        Write::Slow => {
            tokio::time::sleep(SLOW).await;
            Ok(())
        }
        Write::Stall => std::future::pending().await,
    }
}

/// The sending end of the inbound messages of a [`ScriptedConnection`].
type InboundSender = mpsc::UnboundedSender<Result<Message, axum::Error>>;

/// A connection whose inbound messages come from a channel (`None` once the sender is dropped)
/// and whose writes follow a script.
#[derive(Debug)]
struct ScriptedConnection {
    inbound: mpsc::UnboundedReceiver<Result<Message, axum::Error>>,
    script: Arc<Script>,
}

impl Connection for ScriptedConnection {
    fn receive(&mut self) -> impl Future<Output = Option<Result<Message, axum::Error>>> + Send {
        self.inbound.recv()
    }

    fn feed(&mut self, message: Message) -> impl Future<Output = Result<(), axum::Error>> + Send {
        self.script
            .attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(message);
        let write = self
            .script
            .writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .unwrap_or(Write::Accept);
        perform(write)
    }

    fn flush(&mut self) -> impl Future<Output = Result<(), axum::Error>> + Send {
        let fed = self.script.attempts().len();
        self.script
            .flushes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(fed);
        let write = self
            .script
            .flush_writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .unwrap_or(Write::Accept);
        perform(write)
    }
}

/// A replay whose pages are answered from a channel, in order; a page waits until its answer is
/// sent. The receiver is polled under its lock, which no await holds.
#[derive(Debug)]
struct GatedReplay {
    answers: Mutex<mpsc::UnboundedReceiver<Result<Batch, TopicError>>>,
    calls: Mutex<Vec<Cursor>>,
}

impl GatedReplay {
    fn new() -> (Arc<Self>, mpsc::UnboundedSender<Result<Batch, TopicError>>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let replay = Arc::new(Self {
            answers: Mutex::new(receiver),
            calls: Mutex::new(Vec::new()),
        });
        (replay, sender)
    }

    fn calls(&self) -> Vec<Cursor> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    async fn gated_page(&self, from: Cursor) -> Result<Batch, TopicError> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(from);
        let answer = poll_fn(|context| {
            self.answers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .poll_recv(context)
        })
        .await;
        match answer {
            Some(answer) => answer,
            None => std::future::pending().await,
        }
    }
}

#[async_trait]
impl TopicReplay for GatedReplay {
    async fn page(&self, from: Cursor) -> Result<Batch, TopicError> {
        self.gated_page(from).await
    }
}

/// The WebSocket frame of the event `id` of `event_type`.
fn frame(id: u64, event_type: &str) -> Message {
    Message::Text(Utf8Bytes::from(format!(
        r#"{{"id":"{id}","type":"{event_type}","data":{}}}"#,
        event_json(id)
    )))
}

fn error(reason: &str) -> Message {
    Message::Text(Utf8Bytes::from(format!(r#"{{"error":"{reason}"}}"#)))
}

fn ping() -> Message {
    Message::Ping(Bytes::new())
}

fn close(code: u16) -> Message {
    Message::Close(Some(CloseFrame {
        code,
        reason: Utf8Bytes::from_static(""),
    }))
}

/// A running pump and the ends the test holds.
struct Pump {
    inbound: Option<InboundSender>,
    script: Arc<Script>,
    task: JoinHandle<()>,
}

/// A scripted connection that runs `hook` when the pump asks for its `at`-th inbound read (from
/// 1): in the turn of that read, after the turn asked `replaying()` and before it polls its step.
struct HookedConnection {
    scripted: ScriptedConnection,
    reads: usize,
    at: usize,
    hook: Option<Box<dyn FnOnce() + Send>>,
}

impl Connection for HookedConnection {
    fn receive(&mut self) -> impl Future<Output = Option<Result<Message, axum::Error>>> + Send {
        self.reads = self.reads.saturating_add(1);
        if self.reads == self.at
            && let Some(hook) = self.hook.take()
        {
            hook();
        }
        self.scripted.receive()
    }

    fn feed(&mut self, message: Message) -> impl Future<Output = Result<(), axum::Error>> + Send {
        self.scripted.feed(message)
    }

    fn flush(&mut self) -> impl Future<Output = Result<(), axum::Error>> + Send {
        self.scripted.flush()
    }
}

/// A scripted connection whose first writes follow `writes`, the sender of its inbound messages
/// and its script.
fn scripted(writes: &[Write]) -> (ScriptedConnection, InboundSender, Arc<Script>) {
    let (sender, inbound) = mpsc::unbounded_channel();
    let script = Arc::new(Script::default());
    for write in writes {
        script.then(*write);
    }
    let connection = ScriptedConnection {
        inbound,
        script: Arc::clone(&script),
    };
    (connection, sender, script)
}

async fn spawn(session: Session) -> Pump {
    spawn_with(session, &[]).await
}

/// Spawns the pump of `session` over a scripted connection whose first writes follow `writes`.
async fn spawn_with(session: Session, writes: &[Write]) -> Pump {
    let (connection, sender, script) = scripted(writes);
    launch(connection, session, sender, script).await
}

/// Spawns the pump of `session` over a scripted connection that runs `hook` at its `at`-th
/// inbound read.
async fn spawn_hooked(session: Session, at: usize, hook: impl FnOnce() + Send + 'static) -> Pump {
    let (scripted, sender, script) = scripted(&[]);
    let connection = HookedConnection {
        scripted,
        reads: 0,
        at,
        hook: Some(Box::new(hook)),
    };
    launch(connection, session, sender, script).await
}

/// Spawns the pump of `session` over `connection` and lets it run its first turn, so that its
/// ping timer starts before the test moves the clock.
async fn launch(
    connection: impl Connection + 'static,
    session: Session,
    sender: InboundSender,
    script: Arc<Script>,
) -> Pump {
    let pump = Pump {
        inbound: Some(sender),
        script,
        task: tokio::spawn(serve(connection, session, KEEP_ALIVE)),
    };
    settle().await;
    pump
}

/// Hands the scheduler enough turns for every task to run what is ready; the clock does not move.
async fn settle() {
    for _ in 0..YIELDS {
        tokio::task::yield_now().await;
    }
}

/// Moves the clock by `duration`, then lets every task run.
async fn pass_time(duration: Duration) {
    advance(duration).await;
    settle().await;
}

impl Pump {
    fn send(&self, message: Message) {
        self.inbound.as_ref().unwrap().send(Ok(message)).unwrap();
    }

    fn fail_inbound(&self) {
        self.inbound
            .as_ref()
            .unwrap()
            .send(Err(axum::Error::new("the frame is too long")))
            .unwrap();
    }

    /// Ends the inbound side: `receive` answers `None`.
    fn hang_up(&mut self) {
        self.inbound = None;
    }

    async fn written(&self) -> Vec<Message> {
        settle().await;
        self.script.attempts()
    }

    /// True when the pump returned, after the scheduler ran what was ready.
    async fn ended(&self) -> bool {
        settle().await;
        self.task.is_finished()
    }

    /// Awaits the end of the pump without moving the clock further than [`WAIT`].
    async fn join(self) {
        timeout(WAIT, self.task)
            .await
            .expect("the pump ends")
            .unwrap();
    }
}

fn lines_of(recorder: &LogRecorder, message: &str) -> Vec<LogLine> {
    recorder
        .lines()
        .into_iter()
        .filter(|line| line.message == message)
        .collect()
}

/// The warn entry `message` with `fields` of the module `module` of `http`.
fn warn_line(module: &str, message: &str, fields: &[(&str, &str)]) -> LogLine {
    LogLine {
        level: Level::WARN,
        target: format!("event_stream_application::http::{module}"),
        message: message.to_owned(),
        fields: fields
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
    }
}

fn socket_line(message: &str, fields: &[(&str, &str)]) -> LogLine {
    warn_line("socket", message, fields)
}

#[test]
fn the_close_timeout_is_one_second() {
    assert_eq!(CLOSE_TIMEOUT, Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn each_queued_event_of_a_subscribed_type_is_one_text_frame() {
    let node = node();
    let pump = spawn(node.session(&["user.created"], None)).await;

    node.pass(1_001, "user.created");
    node.pass(1_002, "order.paid");
    node.pass(1_003, "user.created");

    assert_eq!(
        pump.written().await,
        [frame(1_001, "user.created"), frame(1_003, "user.created")]
    );
    assert!(!pump.ended().await);
}

#[test]
fn a_batch_holds_16_frames_or_16_kib_and_the_write_buffer_a_batch_and_the_largest_frame() {
    assert_eq!(MAX_BATCH_FRAMES, 16);
    assert_eq!(MAX_BATCH_BYTES, 16_384);
    assert_eq!(WRITE_BUFFER_BYTES, MAX_BATCH_BYTES);
    assert_eq!(MAX_FRAME_BYTES, 1_049_600);
    assert_eq!(MAX_WRITE_BUFFER_BYTES, WRITE_BUFFER_BYTES + MAX_FRAME_BYTES);
}

#[test]
fn the_frame_of_the_largest_event_with_the_longest_id_and_type_fits_the_largest_frame() {
    let data = format!(
        r#"{{"pad":"{}"}}"#,
        "x".repeat(1_048_576_usize.saturating_sub(10))
    );
    let event_type = "t".repeat(128);
    let largest = Frame::encode(&stored_event(u64::MAX, &event_type, &data));
    let frame_header = 10;

    assert_eq!(data.len(), 1_048_576);
    assert!(largest.json().len().saturating_add(frame_header) <= MAX_FRAME_BYTES);
}

#[tokio::test(start_paused = true)]
async fn the_frames_that_are_ready_together_are_written_with_one_flush() {
    let node = node();
    let pump = spawn(node.session(&["user.created"], None)).await;

    node.pass(1_001, "user.created");
    node.pass(1_002, "order.paid");
    node.pass(1_003, "user.created");

    assert_eq!(
        pump.written().await,
        [frame(1_001, "user.created"), frame(1_003, "user.created")]
    );
    assert_eq!(pump.script.flushes(), [2]);
    node.pass(1_004, "user.created");
    assert_eq!(pump.written().await.len(), 3);
    assert_eq!(pump.script.flushes(), [2, 3]);
}

#[tokio::test(start_paused = true)]
async fn a_write_batch_holds_at_most_16_frames() {
    let node = node();
    for id in 1_001..=1_020 {
        node.pass(id, "user.created");
    }

    let pump = spawn(node.session(&["user.created"], Some(POSITION))).await;

    let expected: Vec<Message> = (1_001..=1_020)
        .map(|id| frame(id, "user.created"))
        .collect();
    assert_eq!(pump.written().await, expected);
    assert_eq!(pump.script.flushes(), [16, 20]);
}

/// Passes the event `id` whose WebSocket frame takes exactly 4 KiB.
fn pass_quarter_batch(node: &Node, id: u64) {
    let frame_bytes = MAX_BATCH_BYTES / 4;
    let wrapper = r#"{"id":"1001","type":"user.created","data":{"pad":""}}"#.len();
    let json = format!(
        r#"{{"pad":"{}"}}"#,
        "x".repeat(frame_bytes.saturating_sub(wrapper))
    );
    let event = stored_event(id, "user.created", &json);
    node.window.push(Arc::new(event.clone()));
    node.hub.deliver(&event);
}

#[tokio::test(start_paused = true)]
async fn a_write_batch_ends_with_the_frame_that_reaches_16_kib() {
    let node = node();
    for id in 1_001..=1_006 {
        pass_quarter_batch(&node, id);
    }

    let pump = spawn(node.session(&["user.created"], Some(POSITION))).await;

    let written = pump.written().await;
    assert_eq!(written.len(), 6);
    assert!(
        written
            .iter()
            .all(|message| message.clone().into_data().len() == MAX_BATCH_BYTES / 4)
    );
    assert_eq!(pump.script.flushes(), [4, 6]);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_write_inside_a_batch_evicts_the_subscriber_at_the_deadline() {
    let node = node();
    let pump = spawn_with(
        node.session(&["user.created"], None),
        &[Write::Accept, Write::Stall],
    )
    .await;

    node.pass(1_001, "user.created");
    node.pass(1_002, "user.created");
    settle().await;
    pass_time(JUST_BEFORE_KEEP_ALIVE).await;
    assert!(!pump.ended().await);
    pass_time(ONE_MILLISECOND).await;

    assert!(pump.ended().await);
    assert_eq!(
        pump.written().await,
        [frame(1_001, "user.created"), frame(1_002, "user.created")]
    );
    assert_eq!(pump.script.flushes(), Vec::<usize>::new());
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_client_that_takes_one_frame_per_period_is_never_evicted_however_long_its_batch() {
    let (recorder, _guard) = LogRecorder::install();
    let node = node();
    let (connection, sender, script) = scripted(&[Write::Slow; 4]);
    script.then_flush(Write::Slow);
    let pump = launch(
        connection,
        node.session(&["user.created"], None),
        sender,
        script,
    )
    .await;

    for id in 1_001..=1_004 {
        node.pass(id, "user.created");
    }
    settle().await;
    for _ in 0..5 {
        pass_time(SLOW).await;
    }

    assert!(!pump.ended().await);
    assert_eq!(
        pump.written().await,
        [
            frame(1_001, "user.created"),
            frame(1_002, "user.created"),
            frame(1_003, "user.created"),
            frame(1_004, "user.created"),
            ping()
        ]
    );
    assert_eq!(pump.script.flushes(), [4, 5]);
    assert_eq!(
        lines_of(&recorder, "subscriber evicted"),
        Vec::<LogLine>::new()
    );
    assert_eq!(node.hub.subscriber_count(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_flush_of_a_batch_has_a_deadline_of_its_own() {
    let node = node();
    let (connection, sender, script) = scripted(&[Write::Slow]);
    script.then_flush(Write::Stall);
    let pump = launch(
        connection,
        node.session(&["user.created"], None),
        sender,
        script,
    )
    .await;

    node.pass(1_001, "user.created");
    node.pass(1_002, "user.created");
    settle().await;
    pass_time(SLOW).await;
    pass_time(JUST_BEFORE_KEEP_ALIVE).await;
    let running = !pump.task.is_finished();
    pass_time(ONE_MILLISECOND).await;

    assert!(running);
    assert!(pump.ended().await);
    assert_eq!(pump.script.flushes(), [2]);
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_unsubscribe_that_arrives_during_a_batch_applies_to_the_rest_of_the_batch() {
    let node = node();
    let pump = spawn_with(
        node.session(&["order.paid", "user.created"], None),
        &[Write::Slow],
    )
    .await;
    node.pass(1_001, "user.created");
    node.pass(1_002, "order.paid");
    node.pass(1_003, "user.created");
    node.pass(1_004, "order.paid");
    settle().await;

    pump.send(Message::Text(Utf8Bytes::from_static(
        r#"{"action":"unsubscribe","types":["order.paid"]}"#,
    )));
    pass_time(SLOW).await;

    assert_eq!(
        pump.written().await,
        [frame(1_001, "user.created"), frame(1_003, "user.created")]
    );
    assert_eq!(pump.script.flushes(), [2]);
}

#[tokio::test(start_paused = true)]
async fn the_inbound_messages_that_arrive_during_a_batch_are_handled_before_its_next_frame() {
    let node = node();
    let pump = spawn_with(node.session(&["user.created"], None), &[Write::Slow]).await;
    node.pass(1_001, "user.created");
    node.pass(1_002, "user.created");
    settle().await;

    pump.send(Message::Binary(Bytes::from_static(b"x")));
    pump.send(Message::Text(Utf8Bytes::from_static("subscribe")));
    pass_time(SLOW).await;

    assert_eq!(
        pump.written().await,
        [
            frame(1_001, "user.created"),
            error("binary frames are not supported"),
            error("invalid command"),
            frame(1_002, "user.created")
        ]
    );
    assert_eq!(pump.script.flushes(), [2, 3, 4]);
}

#[tokio::test(start_paused = true)]
async fn a_client_close_frame_that_arrives_during_a_batch_ends_it_without_its_other_frames() {
    let node = node();
    let mut pump = spawn_with(node.session(&["user.created"], None), &[Write::Slow]).await;
    node.pass(1_001, "user.created");
    node.pass(1_002, "user.created");
    settle().await;

    pump.send(Message::Close(None));
    pass_time(SLOW).await;
    let lingering = !pump.ended().await;
    pump.hang_up();

    assert!(lingering);
    assert!(pump.ended().await);
    assert_eq!(pump.written().await, [frame(1_001, "user.created")]);
    assert_eq!(pump.script.flushes(), Vec::<usize>::new());
}

#[tokio::test(start_paused = true)]
async fn an_invalid_command_is_answered_and_a_valid_one_is_not() {
    let node = node();
    let pump = spawn(node.session(&[], None)).await;

    pump.send(Message::Text(Utf8Bytes::from_static("subscribe")));
    pump.send(Message::Binary(Bytes::from_static(b"{}")));
    pump.send(Message::Text(Utf8Bytes::from_static(
        r#"{"action":"subscribe","types":["order.paid"]}"#,
    )));
    let replies = pump.written().await;
    node.pass(1_001, "order.paid");

    assert_eq!(
        replies,
        [
            error("invalid command"),
            error("binary frames are not supported")
        ]
    );
    assert_eq!(
        pump.written().await,
        [
            error("invalid command"),
            error("binary frames are not supported"),
            frame(1_001, "order.paid")
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn after_an_unsubscribe_no_frame_of_the_type_is_written_also_not_a_queued_one() {
    let node = node();
    let pump = spawn(node.session(&["order.paid", "user.created"], None)).await;
    assert_eq!(pump.written().await, Vec::<Message>::new());

    pump.send(Message::Text(Utf8Bytes::from_static(
        r#"{"action":"unsubscribe","types":["order.paid"]}"#,
    )));
    node.pass(1_001, "order.paid");
    node.pass(1_002, "user.created");

    assert_eq!(pump.written().await, [frame(1_002, "user.created")]);
}

#[tokio::test(start_paused = true)]
async fn a_ping_is_sent_every_keep_alive_whether_or_not_frames_were_written() {
    let node = node();
    let pump = spawn(node.session(&["user.created"], None)).await;

    pass_time(JUST_BEFORE_KEEP_ALIVE).await;
    let before = pump.written().await;
    pass_time(ONE_MILLISECOND).await;
    let first = pump.written().await;
    node.pass(1_001, "user.created");
    pass_time(JUST_BEFORE_KEEP_ALIVE).await;
    let with_a_frame = pump.written().await;
    pass_time(ONE_MILLISECOND).await;

    assert_eq!(before, Vec::<Message>::new());
    assert_eq!(first, [ping()]);
    assert_eq!(with_a_frame, [ping(), frame(1_001, "user.created")]);
    assert_eq!(
        pump.written().await,
        [ping(), frame(1_001, "user.created"), ping()]
    );
}

#[tokio::test(start_paused = true)]
async fn a_client_ping_or_pong_is_not_answered_by_the_pump() {
    let node = node();
    let pump = spawn(node.session(&["user.created"], None)).await;

    pump.send(Message::Ping(Bytes::from_static(b"p")));
    pump.send(Message::Pong(Bytes::from_static(b"p")));

    assert_eq!(pump.written().await, Vec::<Message>::new());
    assert!(!pump.ended().await);
}

#[tokio::test(start_paused = true)]
async fn a_write_the_socket_does_not_take_within_the_keep_alive_evicts_the_subscriber() {
    let (recorder, _guard) = LogRecorder::install();
    let node = node();
    let pump = spawn_with(
        node.session(&["order.paid", "user.created"], None),
        &[Write::Stall],
    )
    .await;
    node.pass(1_001, "user.created");
    settle().await;

    pass_time(JUST_BEFORE_KEEP_ALIVE).await;
    let running = !pump.task.is_finished();
    let quiet = lines_of(&recorder, "subscriber evicted");
    pass_time(ONE_MILLISECOND).await;

    assert!(running);
    assert_eq!(quiet, Vec::<LogLine>::new());
    assert!(pump.ended().await);
    assert_eq!(pump.written().await, [frame(1_001, "user.created")]);
    assert_eq!(
        lines_of(&recorder, "subscriber evicted"),
        [socket_line(
            "subscriber evicted",
            &[("transport", "ws"), ("types", "2"), ("last_id", "1001")]
        )]
    );
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_ping_the_socket_does_not_take_evicts_the_subscriber() {
    let (recorder, _guard) = LogRecorder::install();
    let node = node();
    let pump = spawn_with(node.session(&["user.created"], None), &[Write::Stall]).await;

    pass_time(KEEP_ALIVE).await;
    pass_time(JUST_BEFORE_KEEP_ALIVE).await;
    let running = !pump.task.is_finished();
    pass_time(ONE_MILLISECOND).await;

    assert!(running);
    assert!(pump.ended().await);
    assert_eq!(pump.written().await, [ping()]);
    assert_eq!(
        lines_of(&recorder, "subscriber evicted"),
        [socket_line(
            "subscriber evicted",
            &[("transport", "ws"), ("types", "1"), ("last_id", "1000")]
        )]
    );
}

#[tokio::test(start_paused = true)]
async fn a_reply_the_socket_does_not_take_evicts_the_subscriber() {
    let (recorder, _guard) = LogRecorder::install();
    let node = node();
    let pump = spawn_with(node.session(&[], None), &[Write::Stall]).await;

    pump.send(Message::Binary(Bytes::from_static(b"x")));
    settle().await;
    pass_time(KEEP_ALIVE).await;

    assert!(pump.ended().await);
    assert_eq!(
        pump.written().await,
        [error("binary frames are not supported")]
    );
    assert_eq!(lines_of(&recorder, "subscriber evicted").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_transport_error_on_a_write_ends_the_connection_without_a_close_frame() {
    let (recorder, _guard) = LogRecorder::install();
    let node = node();
    let pump = spawn_with(node.session(&["user.created"], None), &[Write::Fail]).await;

    node.pass(1_001, "user.created");
    node.pass(1_002, "user.created");

    assert!(pump.ended().await);
    assert_eq!(pump.written().await, [frame(1_001, "user.created")]);
    assert_eq!(recorder.lines(), Vec::<LogLine>::new());
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_ended_inbound_side_ends_the_connection_at_once() {
    let (recorder, _guard) = LogRecorder::install();
    let node = node();
    let mut pump = spawn(node.session(&["user.created"], None)).await;

    pump.hang_up();

    assert!(pump.ended().await);
    assert_eq!(pump.written().await, Vec::<Message>::new());
    assert_eq!(recorder.lines(), Vec::<LogLine>::new());
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_inbound_error_ends_the_connection_at_once() {
    let node = node();
    let pump = spawn(node.session(&["user.created"], None)).await;

    pump.fail_inbound();

    assert!(pump.ended().await);
    assert_eq!(pump.written().await, Vec::<Message>::new());
}

#[tokio::test(start_paused = true)]
async fn a_client_close_frame_ends_the_subscription_after_the_client_hangs_up() {
    let node = node();
    let mut pump = spawn(node.session(&["user.created"], None)).await;

    pump.send(Message::Close(None));
    settle().await;
    pump.send(Message::Binary(Bytes::from_static(b"late")));
    node.pass(1_001, "user.created");
    let lingering = !pump.ended().await;
    pump.hang_up();

    assert!(lingering);
    assert!(pump.ended().await);
    assert_eq!(pump.written().await, Vec::<Message>::new());
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_lingering_after_a_client_close_frame_ends_after_one_second() {
    let node = node();
    let pump = spawn(node.session(&["user.created"], None)).await;

    pump.send(Message::Close(None));
    settle().await;
    pass_time(JUST_BEFORE_CLOSE_TIMEOUT).await;
    let lingering = !pump.task.is_finished();
    pass_time(ONE_MILLISECOND).await;

    assert!(lingering);
    assert!(pump.ended().await);
    assert_eq!(pump.written().await, Vec::<Message>::new());
}

#[tokio::test(start_paused = true)]
async fn an_inbound_error_while_lingering_ends_the_connection() {
    let node = node();
    let pump = spawn(node.session(&["user.created"], None)).await;

    pump.send(Message::Close(None));
    settle().await;
    pump.fail_inbound();

    assert!(pump.ended().await);
}

#[tokio::test(start_paused = true)]
async fn a_closed_hub_writes_the_queued_frames_then_close_code_1001_and_lingers() {
    let (recorder, _guard) = LogRecorder::install();
    let node = node();
    let mut pump = spawn(node.session(&["user.created"], None)).await;
    node.pass(1_001, "user.created");
    node.pass(1_002, "user.created");

    node.hub.close();

    assert_eq!(
        pump.written().await,
        [
            frame(1_001, "user.created"),
            frame(1_002, "user.created"),
            close(1_001)
        ]
    );
    assert!(!pump.ended().await);
    pump.hang_up();
    pump.join().await;
    assert_eq!(recorder.lines(), Vec::<LogLine>::new());
}

#[tokio::test(start_paused = true)]
async fn a_revoked_connection_writes_close_code_1008_without_the_queued_frames_and_lingers() {
    let node = node();
    let identity = StreamIdentity::new(
        None,
        Some(PrincipalText::new("sid".to_owned()).unwrap()),
        None,
    );
    let mut pump = spawn(node.session_as(&["user.created"], identity)).await;
    node.pass(1_001, "user.created");
    assert_eq!(pump.written().await, [frame(1_001, "user.created")]);

    let ended = node.hub.close_streams(
        &Closure::new(
            ClosureTarget::Session(PrincipalText::new("sid".to_owned()).unwrap()),
            SystemTime::UNIX_EPOCH,
            None,
        ),
        CloseWindow::new(Duration::from_secs(30), Duration::from_secs(600)),
    );
    node.pass(1_002, "user.created");

    assert_eq!(ended, 1);
    assert_eq!(
        pump.written().await,
        [frame(1_001, "user.created"), close(1_008)]
    );
    assert!(!pump.ended().await);
    pump.hang_up();
    pump.join().await;
}

#[tokio::test(start_paused = true)]
async fn the_lingering_after_close_code_1001_ends_after_one_second() {
    let node = node();
    let pump = spawn(node.session(&["user.created"], None)).await;

    node.hub.close();
    settle().await;
    pass_time(JUST_BEFORE_CLOSE_TIMEOUT).await;
    let lingering = !pump.task.is_finished();
    pass_time(ONE_MILLISECOND).await;

    assert!(lingering);
    assert!(pump.ended().await);
    assert_eq!(pump.written().await, [close(1_001)]);
}

#[tokio::test(start_paused = true)]
async fn a_close_frame_that_cannot_be_written_ends_the_connection_without_lingering() {
    let node = node();
    let pump = spawn_with(node.session(&["user.created"], None), &[Write::Fail]).await;

    node.hub.close();

    assert!(pump.ended().await);
    assert_eq!(pump.written().await, [close(1_001)]);
}

#[tokio::test(start_paused = true)]
async fn a_close_frame_the_socket_does_not_take_ends_the_connection_without_a_log_entry() {
    let (recorder, _guard) = LogRecorder::install();
    let node = node();
    let pump = spawn_with(node.session(&["user.created"], None), &[Write::Stall]).await;

    node.hub.close();
    settle().await;
    pass_time(KEEP_ALIVE).await;

    assert!(pump.ended().await);
    assert_eq!(pump.written().await, [close(1_001)]);
    assert_eq!(recorder.lines(), Vec::<LogLine>::new());
}

fn unavailable() -> Result<Batch, TopicError> {
    Err(TopicError::Unavailable("the broker is away".into()))
}

#[tokio::test(start_paused = true)]
async fn a_replay_that_cannot_read_kafka_logs_replay_failed_and_closes_with_1011() {
    let (recorder, _guard) = LogRecorder::install();
    let replay = ScriptedTopicReplay::new();
    replay.push_page(unavailable());
    let node = node_with(Arc::new(replay.clone()));
    let pump = spawn(node.session(&["user.created"], Some(10))).await;

    assert_eq!(pump.written().await, [close(1_011)]);
    assert_eq!(replay.calls(), [Cursor::new(10)]);
    assert_eq!(
        lines_of(&recorder, "replay failed"),
        [warn_line(
            "subscription",
            "replay failed",
            &[
                ("transport", "ws"),
                ("error", "the topic is unavailable: the broker is away")
            ]
        )]
    );
    pass_time(JUST_BEFORE_CLOSE_TIMEOUT).await;
    let lingering = !pump.task.is_finished();
    pass_time(ONE_MILLISECOND).await;
    assert!(lingering);
    assert!(pump.ended().await);
}

#[tokio::test(start_paused = true)]
async fn a_replay_turn_pings_and_reads_no_inbound_frame_until_its_page_returns() {
    let (replay, answers) = GatedReplay::new();
    let node = node_with(Arc::<GatedReplay>::clone(&replay));
    node.pass(1_001, "user.created");
    let pump = spawn(node.session(&["user.created"], Some(10))).await;
    settle().await;

    pump.send(Message::Binary(Bytes::from_static(b"x")));
    pass_time(KEEP_ALIVE).await;
    pass_time(KEEP_ALIVE).await;
    let during = pump.written().await;
    answers
        .send(Ok(Batch {
            records: Vec::new(),
            next: Cursor::new(POSITION),
        }))
        .unwrap();

    assert_eq!(during, [ping(), ping()]);
    assert_eq!(replay.calls(), [Cursor::new(10)]);
    assert_eq!(
        pump.written().await,
        [
            ping(),
            ping(),
            error("binary frames are not supported"),
            frame(1_001, "user.created")
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_ping_the_socket_does_not_take_during_a_replay_turn_evicts_the_subscriber() {
    let (recorder, _guard) = LogRecorder::install();
    let (replay, _answers) = GatedReplay::new();
    let node = node_with(replay);
    let pump = spawn_with(node.session(&["user.created"], Some(10)), &[Write::Stall]).await;
    settle().await;

    pass_time(KEEP_ALIVE).await;
    pass_time(JUST_BEFORE_KEEP_ALIVE).await;
    let running = !pump.task.is_finished();
    pass_time(ONE_MILLISECOND).await;

    assert!(running);
    assert!(pump.ended().await);
    assert_eq!(pump.written().await, [ping()]);
    assert_eq!(
        lines_of(&recorder, "subscriber evicted"),
        [socket_line(
            "subscriber evicted",
            &[("transport", "ws"), ("types", "1"), ("last_id", "10")]
        )]
    );
}

#[tokio::test(start_paused = true)]
async fn a_ping_that_fails_during_a_replay_turn_ends_the_connection() {
    let (replay, _answers) = GatedReplay::new();
    let node = node_with(replay);
    let pump = spawn_with(node.session(&["user.created"], Some(10)), &[Write::Fail]).await;
    settle().await;

    pass_time(KEEP_ALIVE).await;

    assert!(pump.ended().await);
    assert_eq!(pump.written().await, [ping()]);
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_window_evicted_after_the_check_of_a_live_turn_leaves_the_kafka_read_to_a_replay_turn() {
    let (replay, answers) = GatedReplay::new();
    let node = node_with(Arc::<GatedReplay>::clone(&replay));
    for id in 1_001..=1_005 {
        node.pass(id, "user.created");
    }
    let session = node.session(&["user.created"], Some(POSITION));
    let window = Arc::clone(&node.window);
    // The second read is that of the turn after the start step: its check found the floor 1 000
    // at the window floor, then the hook evicts the events 1 001 to 1 005 before its step reads.
    let pump = spawn_hooked(session, 2, move || {
        for id in 1_006..=1_105 {
            window.push(Arc::new(stored_event(id, "user.created", &event_json(id))));
        }
    })
    .await;
    let evicted = node.window.start();

    pump.send(Message::Binary(Bytes::from_static(b"x")));
    let before = pump.written().await;
    let calls = replay.calls();
    answers
        .send(Ok(Batch {
            records: Vec::new(),
            next: Cursor::new(1_005),
        }))
        .unwrap();

    assert_eq!(evicted, Cursor::new(1_005));
    assert_eq!(before, Vec::<Message>::new());
    assert_eq!(calls, [Cursor::new(POSITION)]);
    assert_eq!(
        pump.written().await,
        [error("binary frames are not supported")]
    );
    assert_eq!(replay.calls(), [Cursor::new(POSITION)]);
}

#[tokio::test(start_paused = true)]
async fn an_evicted_subscriber_is_counted_as_a_slow_client_disconnect_of_the_websocket_transport() {
    let node = node();
    let pump = spawn_with(node.session(&["user.created"], None), &[Write::Stall]).await;
    node.pass(1_001, "user.created");
    settle().await;

    pass_time(KEEP_ALIVE).await;

    assert!(pump.ended().await);
    assert_eq!(
        node.metrics
            .count(&MetricCall::SlowClientDisconnected(Transport::Ws)),
        1
    );
    assert_eq!(
        node.metrics
            .count(&MetricCall::ConnectionClosed(Transport::Ws)),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn a_client_that_leaves_by_itself_is_not_counted_as_a_slow_client() {
    let node = node();
    let mut pump = spawn(node.session(&["user.created"], None)).await;

    pump.send(Message::Close(None));
    settle().await;
    pump.hang_up();

    assert!(pump.ended().await);
    assert_eq!(
        node.metrics
            .count(&MetricCall::SlowClientDisconnected(Transport::Ws)),
        0
    );
    assert_eq!(
        node.metrics
            .count(&MetricCall::ConnectionClosed(Transport::Ws)),
        1
    );
}

// ----- a connection that catches up ----------------------------------------------------------------

/// The session of a connection of the user `u1` for `types` that catches up from `cursor`.
fn catching_up(
    node: &Node,
    store: &FakeOwnerNotifications,
    types: &[&str],
    cursor: CatchUpCursor,
) -> Session {
    catching_up_from(node, store, types, cursor, Cursor::START)
}

/// The session of a connection that also sent `lastEventId`: the floor `floor`.
fn catching_up_from(
    node: &Node,
    store: &FakeOwnerNotifications,
    types: &[&str],
    cursor: CatchUpCursor,
    floor: Cursor,
) -> Session {
    let owner = ScopeId::new("u1".to_owned()).unwrap();
    let scope = Scope::new(Some(owner.clone()), None);
    let subscription = node.open_scoped(types, scope, None);
    let request = CatchUpRequest {
        owner,
        types: types
            .iter()
            .map(|name| EventType::new((*name).to_owned()).unwrap())
            .collect(),
        project: None,
        cursor,
        floor,
    };
    Session::catching_up(CatchUpFeed::new(
        subscription,
        Arc::new(store.clone()),
        request,
        crate::settings::StoreWait::new(Duration::from_millis(200)).unwrap(),
        Arc::new(RecordingCatchUpMetrics::new()),
    ))
}

fn stored_store() -> FakeOwnerNotifications {
    let store = FakeOwnerNotifications::new();
    store.keep(&["user.created"]);
    store.set_mark(Some(Cursor::new(POSITION)));
    store
}

/// The texts the pump wrote, read as JSON; a close frame is its code.
fn written_json(messages: &[Message]) -> Vec<serde_json::Value> {
    messages
        .iter()
        .map(|message| match message {
            Message::Text(text) => serde_json::from_str(text.as_str()).unwrap(),
            Message::Close(Some(frame)) => serde_json::json!({"close": frame.code}),
            other @ (Message::Binary(_)
            | Message::Ping(_)
            | Message::Pong(_)
            | Message::Close(None)) => {
                panic!("unexpected message {other:?}")
            }
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_catches_up_writes_the_replay_the_signal_then_live_frames_with_cursors() {
    let node = node();
    let store = stored_store();
    store.insert(FakeNotification::new(6, "user.created"));
    store.insert(FakeNotification::new(7, "user.created"));
    let pump = spawn(catching_up(
        &node,
        &store,
        &["user.created"],
        CatchUpCursor::origin(),
    ))
    .await;

    node.pass_scoped(1_001, "user.created", Some("u1"), None);
    let written = written_json(&pump.written().await);

    let ids: Vec<&str> = written
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect();
    assert_eq!(ids, ["6", "7", "1001"]);
    assert_eq!(written[2]["catchUp"]["status"], "live");
    assert_eq!(written[2]["catchUp"]["retentionGap"], false);
    assert_eq!(
        written[2]["catchUp"]["cursor"],
        format!("n1.{}.7", store.epoch().as_str())
    );
    assert_eq!(
        written[3]["data"]["cursor"],
        format!("n1.{}.1001", store.epoch().as_str())
    );
    assert!(!pump.ended().await);
}

#[tokio::test(start_paused = true)]
async fn an_unknown_cursor_writes_the_reset_signal_and_closes_with_1000() {
    let node = node();
    let store = stored_store();
    store.set_unknown(true);
    let mut pump = spawn(catching_up(
        &node,
        &store,
        &["user.created"],
        CatchUpCursor::origin(),
    ))
    .await;

    let written = written_json(&pump.written().await);

    assert_eq!(
        written,
        [
            serde_json::json!({"catchUp": {"status": "reset"}}),
            serde_json::json!({"close": 1000})
        ]
    );
    pump.hang_up();
    pump.join().await;
}

#[tokio::test(start_paused = true)]
async fn a_store_that_is_down_closes_with_1011_and_no_frame() {
    let node = node();
    let store = stored_store();
    store.set_failing(true);
    let mut pump = spawn(catching_up(
        &node,
        &store,
        &["user.created"],
        CatchUpCursor::origin(),
    ))
    .await;

    let written = written_json(&pump.written().await);

    assert_eq!(written, [serde_json::json!({"close": 1011})]);
    pump.hang_up();
    pump.join().await;
}

#[tokio::test(start_paused = true)]
async fn a_store_that_is_behind_signals_it_and_goes_on_live_without_cursors() {
    let node = node();
    let store = stored_store();
    store.set_mark(None);
    let given = CatchUpCursor::origin();
    let pump = spawn(catching_up(&node, &store, &["user.created"], given)).await;
    pass_time(Duration::from_millis(250)).await;

    node.pass_scoped(1_001, "user.created", Some("u1"), None);
    let written = written_json(&pump.written().await);

    assert_eq!(
        written[0],
        serde_json::json!({"catchUp": {"status": "behind", "cursor": "0"}})
    );
    assert_eq!(written[1]["id"], "1001");
    assert!(written[1]["data"].get("cursor").is_none());
    assert!(!pump.ended().await);
}

#[tokio::test(start_paused = true)]
async fn a_client_that_reconnects_with_the_id_of_a_live_frame_written_after_behind_loses_nothing() {
    // QA-R5-1: connection 1 is behind, then writes the live frames 1_001 to 1_003 with their ids.
    // The client resumes with `lastEventId` = 1_003 and the stale cursor: the notifications 6 to 9
    // of the store, below the floor, are replayed all the same.
    let node = node();
    let store = stored_store();
    store.set_mark(None);
    for key in 6..=9 {
        store.insert(FakeNotification::new(key, "user.created"));
    }
    let given = CatchUpCursor::at(&store.epoch(), 5).unwrap();
    let mut first = spawn(catching_up(&node, &store, &["user.created"], given.clone())).await;
    pass_time(Duration::from_millis(250)).await;
    for id in 1_001..=1_003 {
        node.pass_scoped(id, "user.created", Some("u1"), None);
    }
    let written = written_json(&first.written().await);
    assert_eq!(written[0]["catchUp"]["status"], "behind");
    let last_id = written.last().unwrap()["id"].as_str().unwrap().to_owned();
    assert_eq!(last_id, "1003");
    first.hang_up();
    first.join().await;

    for key in 1_001..=1_003 {
        store.insert(FakeNotification::new(key, "user.created"));
    }
    store.set_mark(Some(Cursor::new(1_003)));
    let mut second = spawn(catching_up_from(
        &node,
        &store,
        &["user.created"],
        given,
        Cursor::new(1_003),
    ))
    .await;
    let written = written_json(&second.written().await);

    let ids: Vec<&str> = written
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect();
    assert_eq!(ids, ["6", "7", "8", "9", "1001", "1002", "1003"]);
    assert_eq!(written[7]["catchUp"]["status"], "live");
    assert_eq!(written[7]["catchUp"]["retentionGap"], false);
    assert_eq!(
        written[7]["catchUp"]["cursor"],
        format!("n1.{}.1003", store.epoch().as_str())
    );
    second.hang_up();
    second.join().await;
}

#[tokio::test(start_paused = true)]
async fn a_contiguous_reconnect_repeats_the_notifications_after_the_cursor_and_loses_none() {
    // The stream was complete: the client holds the cursor 5 and the id 8 of the last frame. The
    // replay repeats 6 to 8 (the envelope id removes them) and writes 9, and `retentionGap` stays
    // false.
    let node = node();
    let store = stored_store();
    for key in 6..=9 {
        store.insert(FakeNotification::new(key, "user.created"));
    }
    let given = CatchUpCursor::at(&store.epoch(), 5).unwrap();
    let mut pump = spawn(catching_up_from(
        &node,
        &store,
        &["user.created"],
        given,
        Cursor::new(8),
    ))
    .await;
    let written = written_json(&pump.written().await);

    let ids: Vec<&str> = written
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect();
    assert_eq!(ids, ["6", "7", "8", "9"]);
    assert_eq!(written[4]["catchUp"]["retentionGap"], false);
    assert_eq!(
        written[4]["catchUp"]["cursor"],
        format!("n1.{}.9", store.epoch().as_str())
    );
    pump.hang_up();
    pump.join().await;
}

#[tokio::test(start_paused = true)]
async fn the_first_command_stops_the_cursors_of_the_live_frames() {
    let node = node();
    let store = stored_store();
    let pump = spawn(catching_up(
        &node,
        &store,
        &["user.created"],
        CatchUpCursor::origin(),
    ))
    .await;
    node.pass_scoped(1_001, "user.created", Some("u1"), None);
    pump.written().await;

    pump.send(Message::Text(Utf8Bytes::from_static(
        r#"{"action":"subscribe","types":["order.paid"]}"#,
    )));
    node.pass_scoped(1_002, "user.created", Some("u1"), None);
    let written = written_json(&pump.written().await);

    assert_eq!(written[1]["id"], "1001");
    assert!(written[1]["data"].get("cursor").is_some());
    assert_eq!(written[2]["id"], "1002");
    assert!(written[2]["data"].get("cursor").is_none());
}

#[tokio::test(start_paused = true)]
async fn a_command_during_the_batch_of_a_single_page_replay_signals_the_given_cursor() {
    let node = node();
    let store = stored_store();
    for key in 6..=8 {
        store.insert(FakeNotification::new(key, "user.created"));
    }
    let given = CatchUpCursor::at(&store.epoch(), 5).unwrap();
    let pump = spawn_with(
        catching_up(&node, &store, &["user.created"], given),
        &[Write::Slow],
    )
    .await;
    pass_time(Duration::from_millis(10)).await;

    pump.send(Message::Text(Utf8Bytes::from_static(
        r#"{"action":"subscribe","types":["order.paid"]}"#,
    )));
    pass_time(SLOW).await;
    node.pass_scoped(1_001, "user.created", Some("u1"), None);
    let written = written_json(&pump.written().await);

    let signal = written
        .iter()
        .find(|item| item.get("catchUp").is_some())
        .expect("the signal is written");
    assert_eq!(signal["catchUp"]["status"], "live");
    assert_eq!(
        signal["catchUp"]["cursor"],
        format!("n1.{}.5", store.epoch().as_str())
    );
    let live = written
        .iter()
        .find(|item| item["id"] == "1001")
        .expect("the live frame is written");
    assert!(live["data"].get("cursor").is_none());
}

#[tokio::test(start_paused = true)]
async fn a_refused_subscribe_leaves_the_cursors_and_the_signal_on_the_replay_cursor() {
    let node = node();
    let store = stored_store();
    for key in 6..=8 {
        store.insert(FakeNotification::new(key, "user.created"));
    }
    let given = CatchUpCursor::at(&store.epoch(), 5).unwrap();
    let pump = spawn_with(
        catching_up(&node, &store, &["user.created"], given),
        &[Write::Slow],
    )
    .await;
    pass_time(Duration::from_millis(10)).await;

    let names: Vec<String> = (0..100).map(|index| format!("t{index}")).collect();
    let refused = serde_json::json!({"action": "subscribe", "types": names}).to_string();
    pump.send(Message::Text(Utf8Bytes::from(refused)));
    pass_time(SLOW).await;
    node.pass_scoped(1_001, "user.created", Some("u1"), None);
    let written = written_json(&pump.written().await);

    assert!(written.contains(&serde_json::json!({
        "error": "a connection subscribes to at most 100 event types"
    })));
    let signal = written
        .iter()
        .find(|item| item.get("catchUp").is_some())
        .expect("the signal is written");
    assert_eq!(
        signal["catchUp"]["cursor"],
        format!("n1.{}.8", store.epoch().as_str())
    );
    let replayed = written
        .iter()
        .find(|item| item["id"] == "6")
        .expect("a replayed frame is written");
    assert!(replayed["data"].get("cursor").is_some());
    let live = written
        .iter()
        .find(|item| item["id"] == "1001")
        .expect("the live frame is written");
    assert!(live["data"].get("cursor").is_some());
}

#[tokio::test(start_paused = true)]
async fn an_unsubscribe_command_stops_the_cursors_too_and_an_invalid_one_does_not() {
    let node = node();
    let store = stored_store();
    let pump = spawn(catching_up(
        &node,
        &store,
        &["user.created"],
        CatchUpCursor::origin(),
    ))
    .await;

    pump.send(Message::Text(Utf8Bytes::from_static("nonsense")));
    node.pass_scoped(1_001, "user.created", Some("u1"), None);
    let before = written_json(&pump.written().await);
    pump.send(Message::Text(Utf8Bytes::from_static(
        r#"{"action":"unsubscribe","types":["order.paid"]}"#,
    )));
    node.pass_scoped(1_002, "user.created", Some("u1"), None);
    let after = written_json(&pump.written().await);

    assert_eq!(before[1], serde_json::json!({"error": "invalid command"}));
    assert!(before[2]["data"].get("cursor").is_some());
    assert!(after[3]["data"].get("cursor").is_none());
}

#[tokio::test(start_paused = true)]
async fn an_unsubscribe_during_a_multi_page_replay_leaves_no_frame_of_the_type_and_no_cursor() {
    let node = node();
    let store = stored_store();
    store.keep(&["user.created", "user.deleted"]);
    for key in 1..=150 {
        let name = if key % 2 == 0 {
            "user.deleted"
        } else {
            "user.created"
        };
        store.insert(FakeNotification::new(key, name));
    }
    let mut session = catching_up(
        &node,
        &store,
        &["user.created", "user.deleted"],
        CatchUpCursor::origin(),
    );
    // The clock is paused: the deadline is virtual and fires once every task is idle, so a session
    // that never answers fails the test instead of hanging it.
    let deadline = Duration::from_secs(600);
    assert!(matches!(
        timeout(deadline, session.step())
            .await
            .expect("a step must complete"),
        Step::Idle
    ));
    assert!(matches!(
        timeout(deadline, session.step())
            .await
            .expect("a step must complete"),
        Step::Idle
    ));

    let answer = session.on_message(Message::Text(Utf8Bytes::from_static(
        r#"{"action":"unsubscribe","types":["user.deleted"]}"#,
    )));
    let mut written = Vec::new();
    timeout(deadline, async {
        while written.len() < 76 {
            match session.step().await {
                Step::Frame(frame) => written.push(frame),
                Step::Idle => {}
                Step::End(reason) => panic!("the session ended: {reason:?}"),
            }
        }
    })
    .await
    .expect("the session must write every frame");

    assert!(matches!(answer, Inbound::Continue));
    let (signals, events): (Vec<_>, Vec<_>) = written
        .iter()
        .partition(|frame| frame.event_type() == &EventType::signal());
    assert_eq!(signals.len(), 1);
    assert_eq!(events.len(), 75);
    assert!(
        events
            .iter()
            .all(|frame| frame.event_type().as_str() == "user.created")
    );
    assert!(
        events
            .iter()
            .all(|frame| !frame.json().as_str().contains("\"cursor\""))
    );
}
