//! The state of one WebSocket connection without its socket and without a timer: the commands a
//! client sends (FR-10, FR-11) and the subscription it reads by position (FR-12 to FR-15, FR-24).
//!
//! A text frame is a command, checked in the order size, JSON and shape, names, limit of the set;
//! an invalid one is answered with one error frame and changes nothing. The pump of
//! [`super::socket`] owns the socket, the pings and the deadlines.

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, close_code};
use event_stream_domain::{Cursor, EventType};

use super::catch_up::{CatchUpFeed, FeedItem, FeedStep};
use super::dto::{Command, TypesError, parse_names};
use super::frame::{Frame, error_json};
use super::subscription::{EndReason, Step, Subscription, TooManyTypes};

/// The reason of the error frame of a text that is not a command.
const INVALID_COMMAND: &str = "invalid command";

/// The reason of the error frame of a binary frame.
const BINARY: &str = "binary frames are not supported";

/// The reason of the error frame of a text above [`Session::MAX_COMMAND_BYTES`].
const TOO_LARGE: &str = "the command is too large";

/// What the pump does after an inbound message.
#[derive(Debug)]
pub(crate) enum Inbound {
    /// Nothing to write.
    Continue,
    /// Write this frame.
    Reply(Message),
    /// The client closed the connection.
    Close,
}

/// Where the frames of a connection come from.
#[derive(Debug)]
enum Source {
    /// The subscription alone.
    Plain(Box<Subscription>),
    /// The feed of a catch-up in front of the subscription.
    CatchUp(Box<CatchUpFeed>),
}

/// One WebSocket connection: its frames and the commands that change them.
#[derive(Debug)]
pub(crate) struct Session {
    source: Source,
}

impl Session {
    /// The largest command, in bytes: the largest valid command, an unsubscribe of 100 names of
    /// 128 characters, takes 13 134 bytes.
    pub(crate) const MAX_COMMAND_BYTES: usize = 16_384;

    /// The session of a subscription that the hub registered.
    pub(crate) fn new(subscription: Subscription) -> Self {
        Self {
            source: Source::Plain(Box::new(subscription)),
        }
    }

    /// The session of a catch-up whose subscription the hub registered.
    pub(crate) fn catching_up(feed: CatchUpFeed) -> Self {
        Self {
            source: Source::CatchUp(Box::new(feed)),
        }
    }

    /// The subscription of the connection.
    const fn subscription(&self) -> &Subscription {
        match &self.source {
            Source::Plain(subscription) => subscription,
            Source::CatchUp(feed) => feed.subscription(),
        }
    }

    /// The subscription of the connection, for the commands.
    fn subscription_mut(&mut self) -> &mut Subscription {
        match &mut self.source {
            Source::Plain(subscription) => subscription,
            Source::CatchUp(feed) => feed.subscription_mut(),
        }
    }

    /// Handles one inbound message: a text is a command, a binary frame is answered with an
    /// error frame, a ping or a pong changes nothing (the socket answers a ping itself) and a
    /// close frame closes the session.
    pub(crate) fn on_message(&mut self, message: Message) -> Inbound {
        match message {
            Message::Text(text) => match self.command(text.as_str()) {
                Ok(()) => Inbound::Continue,
                Err(reason) => Inbound::Reply(error_frame(reason)),
            },
            Message::Binary(_bytes) => Inbound::Reply(error_frame(BINARY)),
            Message::Ping(_payload) | Message::Pong(_payload) => Inbound::Continue,
            Message::Close(_frame) => Inbound::Close,
        }
    }

    /// One step of the subscription, which may wait for a permit and read a Kafka page: for a
    /// turn that polls it to its end.
    pub(crate) async fn step(&mut self) -> Step {
        match &mut self.source {
            Source::Plain(subscription) => subscription.step().await,
            Source::CatchUp(feed) => step_of(feed.step().await),
        }
    }

    /// One step of the subscription that never reads Kafka, for a turn that inbound frames and
    /// pings may cancel (see [`Subscription::step_live`]).
    pub(crate) async fn live_step(&mut self) -> Step {
        match &mut self.source {
            Source::Plain(subscription) => subscription.step_live().await,
            Source::CatchUp(feed) => step_of(feed.live_step().await),
        }
    }

    /// The next frame that is ready without awaiting (see [`Subscription::try_next`]), for the
    /// write batch that follows a frame.
    pub(crate) fn try_next(&mut self) -> Option<Arc<Frame>> {
        match &mut self.source {
            Source::Plain(subscription) => subscription.try_next(),
            Source::CatchUp(feed) => feed.try_next().map(FeedItem::into_frame),
        }
    }

    /// True when the next step reads Kafka: a permit wait and one page read, which no inbound
    /// frame may interrupt.
    pub(crate) fn replaying(&self) -> bool {
        match &self.source {
            Source::Plain(subscription) => subscription.replaying(),
            Source::CatchUp(feed) => feed.replaying(),
        }
    }

    /// The close frame of an ended subscription: 1001 when the hub closed, 1011 when a replay
    /// could not read Kafka (FR-11).
    pub(crate) const fn close_message(reason: EndReason) -> Message {
        let code = match reason {
            EndReason::HubClosed => close_code::AWAY,
            EndReason::TopicFailed => close_code::ERROR,
            EndReason::CatchUpReset => close_code::NORMAL,
            EndReason::Revoked => close_code::POLICY,
        };
        Message::Close(Some(CloseFrame {
            code,
            reason: Utf8Bytes::from_static(""),
        }))
    }

    /// Counts the connection as closed because the client did not take its data in time.
    pub(crate) fn note_slow_disconnect(&self) {
        self.subscription().note_slow_disconnect();
    }

    /// The number of event types the connection holds.
    pub(crate) fn type_count(&self) -> usize {
        self.subscription().type_count()
    }

    /// The highest id settled for the connection.
    pub(crate) const fn position(&self) -> Cursor {
        self.subscription().position()
    }

    /// The error chain of the read that ended the replay, once a step ended with
    /// [`EndReason::TopicFailed`].
    pub(crate) fn failure(&self) -> Option<&str> {
        self.subscription().failure()
    }

    /// Applies one command; the error is the reason of its error frame.
    fn command(&mut self, text: &str) -> Result<(), &'static str> {
        if text.len() > Self::MAX_COMMAND_BYTES {
            return Err(TOO_LARGE);
        }
        let command = serde_json::from_str::<Command>(text).map_err(|_invalid| INVALID_COMMAND)?;
        match command {
            Command::Subscribe { types } => {
                let types = event_types(&types)?;
                self.subscription_mut()
                    .subscribe(types)
                    .map_err(|_limit| TooManyTypes::MESSAGE)?;
            }
            Command::Unsubscribe { types } => {
                let types = event_types(&types)?;
                self.subscription_mut().unsubscribe(&types);
            }
        }
        // Only a command that was applied changes the view: a refused one changes nothing.
        self.view_changes();
        Ok(())
    }

    /// The view of the connection changes, so its frames stop carrying a cursor (decision D10).
    fn view_changes(&mut self) {
        if let Source::CatchUp(feed) = &mut self.source {
            feed.disable_cursors();
        }
    }
}

/// The step of the session for a step of the feed: a signal is a frame of its own kind and an
/// ended feed ends for the reason of its end.
fn step_of(step: FeedStep) -> Step {
    match step {
        FeedStep::Item(item) => Step::Frame(item.into_frame()),
        FeedStep::Idle => Step::Idle,
        FeedStep::End(end) => Step::End(end.reason()),
    }
}

/// The distinct event types of a command; the error is the reason of its error frame.
fn event_types(names: &[String]) -> Result<BTreeSet<EventType>, &'static str> {
    parse_names(names.iter().map(String::as_str)).map_err(TypesError::reason)
}

/// The error frame `{"error":"<reason>"}`.
fn error_frame(reason: &str) -> Message {
    Message::Text(Utf8Bytes::from(error_json(reason)))
}

#[cfg(test)]
mod tests;
