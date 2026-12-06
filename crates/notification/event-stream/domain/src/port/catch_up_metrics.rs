//! The metrics port of the catch-up of a stream (decision D14).
//!
//! It counts how a catch-up stream went on after its replay, and how many frames the replay wrote;
//! the kind `floor_dropped` is kept registered and no longer counted.
//!
//! Every label value is of a fixed set; an owner, a cursor or a parameter is never a label.

use std::fmt::Debug;

/// How a catch-up stream went on after the check and the replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CatchUpOutcome {
    /// The replay finished and the stream resumed live with cursors.
    Live,
    /// The store was behind: the stream went on live without cursors.
    Behind,
    /// The cursor was unknown: the stream ended.
    Reset,
    /// The store could not be read: the stream ended without a frame.
    Unavailable,
}

impl CatchUpOutcome {
    /// Every outcome, in label order.
    pub const ALL: [Self; 4] = [Self::Behind, Self::Live, Self::Reset, Self::Unavailable];

    /// The label value: `live`, `behind`, `reset` or `unavailable`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Behind => "behind",
            Self::Reset => "reset",
            Self::Unavailable => "unavailable",
        }
    }
}

/// The kind of a frame the replay counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CatchUpFrame {
    /// A stored notification written as a frame.
    Replayed,
    /// Kept for compatibility, no longer emitted (always 0): since review 6 the replay writes every
    /// stored notification after the cursor, whatever the floor of the connection is. The series
    /// stays registered so that the `kind` label keeps its values.
    FloorDropped,
}

impl CatchUpFrame {
    /// Every kind, in label order.
    pub const ALL: [Self; 2] = [Self::FloorDropped, Self::Replayed];

    /// The label value: `replayed` or `floor_dropped`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Replayed => "replayed",
            Self::FloorDropped => "floor_dropped",
        }
    }
}

/// What the catch-up records. Every method is a plain update that never waits and never fails.
pub trait CatchUpMetrics: Debug + Send + Sync {
    /// A catch-up stream ended its check and replay with this outcome.
    fn stream(&self, outcome: CatchUpOutcome);

    /// The replay of a stream counted `count` frames of this kind.
    fn frames(&self, kind: CatchUpFrame, count: u64);
}

/// The metrics that record nothing: the default of a node wired without an exporter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoCatchUpMetrics;

impl CatchUpMetrics for NoCatchUpMetrics {
    fn stream(&self, _outcome: CatchUpOutcome) {}

    fn frames(&self, _kind: CatchUpFrame, _count: u64) {}
}

#[cfg(test)]
mod tests;
