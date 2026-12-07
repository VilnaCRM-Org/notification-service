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

/// Parses each variable of `args` and records its problem; the rules between variables are
/// applied by the caller.
pub(super) fn iam_settings(collector: &mut Collector, args: &IamArgs) -> Option<IamEventsConfig> {
    let enabled = collector.collect("IAM_EVENTS_ENABLED", flag(args.enabled.as_deref(), true));
    let topic = collector.collect(
        "IAM_EVENTS_TOPIC",
        topic_named(args.events_topic.as_deref(), "iam.events.v1"),
    );
    let lookback = collector.collect(
        "IAM_EVENTS_LOOKBACK",
        ranged_duration(args.lookback.as_deref(), &IAM_EVENTS_LOOKBACK),
    );
    let grace = collector.collect(
        "IAM_CLOSE_GRACE",
        ranged_duration(args.close_grace.as_deref(), &IAM_CLOSE_GRACE),
    );
    let required = collector.collect("IAM_EVENTS_REQUIRED", flag(args.required.as_deref(), false));
    Some(IamEventsConfig {
        enabled: enabled?,
        topic: topic?,
        settings: IamSettings {
            lookback: lookback?,
            grace: grace?,
        },
        required: required?,
    })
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
