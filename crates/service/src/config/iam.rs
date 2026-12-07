//! The settings of the IAM tail: whether it runs, its topic, the lookback and the grace of the
//! closures and whether readiness requires it (FR-13, D12). They are validated whether or not
//! `IAM_EVENTS_ENABLED` is set, so that `check-config` finds a fault before the tail is switched on.

use std::time::Duration;

use event_stream_application::IamSettings;

use super::{Collector, DurationRule, Parsed, ranged_duration, topic_named};
use crate::cli::IamArgs;

/// The validated settings of the IAM tail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IamEventsConfig {
    /// Whether the node reads the IAM topic (`IAM_EVENTS_ENABLED`).
    pub enabled: bool,
    /// The topic of the IAM events (`IAM_EVENTS_TOPIC`).
    pub topic: String,
    /// The lookback and the grace of the closures (`IAM_EVENTS_LOOKBACK`, `IAM_CLOSE_GRACE`).
    pub settings: IamSettings,
    /// Whether `GET /api/health` fails while the tail is not ready (`IAM_EVENTS_REQUIRED`).
    pub required: bool,
}

const IAM_EVENTS_LOOKBACK: DurationRule = DurationRule {
    default: Duration::from_mins(15),
    min: Duration::ZERO,
    max: Duration::from_hours(168),
    range: "0s to 168h",
};
const IAM_CLOSE_GRACE: DurationRule = DurationRule {
    default: Duration::from_secs(30),
    min: Duration::ZERO,
    max: Duration::from_mins(10),
    range: "0s to 10m",
};

/// The variables of the IAM settings, each `None` when it is invalid, so that a rule between two of
/// them is skipped only when one of its own two variables is invalid.
pub(super) struct ParsedIam {
    /// `IAM_EVENTS_ENABLED`, for the rule against `IAM_EVENTS_REQUIRED`.
    pub(super) enabled: Option<bool>,
    /// `IAM_EVENTS_TOPIC`, for the rule against `KAFKA_TOPIC`.
    pub(super) topic: Option<String>,
    /// `IAM_EVENTS_LOOKBACK`, for the rule against the grace.
    pub(super) lookback: Option<Duration>,
    /// `IAM_CLOSE_GRACE`, for the rule against the lookback.
    pub(super) grace: Option<Duration>,
    /// `IAM_EVENTS_REQUIRED`, for the rule against `IAM_EVENTS_ENABLED`.
    pub(super) required: Option<bool>,
}

impl ParsedIam {
    /// The settings when every variable is valid.
    pub(super) fn build(self) -> Option<IamEventsConfig> {
        Some(IamEventsConfig {
            enabled: self.enabled?,
            topic: self.topic?,
            settings: IamSettings {
                lookback: self.lookback?,
                grace: self.grace?,
            },
            required: self.required?,
        })
    }
}

/// Parses each variable of `args` and records its problem; the rules between variables are
/// applied by the caller.
pub(super) fn iam_settings(collector: &mut Collector, args: &IamArgs) -> ParsedIam {
    ParsedIam {
        enabled: collector.collect("IAM_EVENTS_ENABLED", flag(args.enabled.as_deref(), true)),
        topic: collector.collect(
            "IAM_EVENTS_TOPIC",
            topic_named(args.events_topic.as_deref(), "iam.events.v1"),
        ),
        lookback: collector.collect(
            "IAM_EVENTS_LOOKBACK",
            ranged_duration(args.lookback.as_deref(), &IAM_EVENTS_LOOKBACK),
        ),
        grace: collector.collect(
            "IAM_CLOSE_GRACE",
            ranged_duration(args.close_grace.as_deref(), &IAM_CLOSE_GRACE),
        ),
        required: collector.collect("IAM_EVENTS_REQUIRED", flag(args.required.as_deref(), false)),
    }
}

/// `true` or `false`, `default` when unset.
fn flag(raw: Option<&str>, default: bool) -> Parsed<bool> {
    match raw {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        Some(_) => Err("must be true or false".to_owned()),
    }
}
