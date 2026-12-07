//! A [`StreamCloser`] that records the closures it is asked to apply, for the tests of the code
//! that drives the hub (the IAM tail of story 3.3).
//!
//! It lives in this crate and not in `test-support`, which may depend only on the domain layer,
//! while the trait is an application-layer port (D10, Component Placement).

use std::sync::{Mutex, PoisonError};

use event_stream_domain::{CloseWindow, Closure};

use super::StreamCloser;

/// Records each `(Closure, CloseWindow)` in order and answers a scripted count.
#[derive(Debug, Default)]
pub(crate) struct RecordingCloser {
    ended: usize,
    calls: Mutex<Vec<(Closure, CloseWindow)>>,
}

impl RecordingCloser {
    /// A closer that reports `ended` streams ended by every closure.
    pub(crate) fn answering(ended: usize) -> Self {
        Self {
            ended,
            calls: Mutex::new(Vec::new()),
        }
    }

    /// The closures applied so far, in order, with the window of each.
    pub(crate) fn calls(&self) -> Vec<(Closure, CloseWindow)> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl StreamCloser for RecordingCloser {
    fn close_streams(&self, closure: &Closure, window: CloseWindow) -> usize {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((closure.clone(), window));
        self.ended
    }
}

#[cfg(test)]
mod tests;
