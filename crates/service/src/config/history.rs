//! The settings of the notification history: the consumer group, the stored types and the
//! retention. They are validated whether or not `DATABASE_URL` enables the history, so that
//! `check-config` finds a fault before a database is added.

use std::time::Duration;

use history_application::{HistoryTypes, RetentionDays, SweepBatch, SweepInterval};
use history_infrastructure::kafka::{BatchMax, ConsumerGroup};

use super::{Collector, Parsed, parse_duration, parsed};
use crate::cli::HistoryArgs;

/// The validated settings of the notification history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryConfig {
    /// The consumer group (`HISTORY_CONSUMER_GROUP`).
    pub consumer_group: ConsumerGroup,
    /// The most records one round reads (`HISTORY_BATCH_MAX_RECORDS`).
    pub batch_max: BatchMax,
    /// The stored types and their parameters (`HISTORY_EVENT_TYPES`).
    pub types: HistoryTypes,
    /// How long a notification is kept (`HISTORY_RETENTION_DAYS`).
    pub retention: RetentionDays,
    /// The time between two sweeps (`HISTORY_SWEEP_INTERVAL`).
    pub sweep_interval: SweepInterval,
    /// The most rows one statement of the sweep removes (`HISTORY_SWEEP_BATCH`).
    pub sweep_batch: SweepBatch,
}

/// Parses each variable of `args` and records its problem.
pub(super) fn history_settings(
    collector: &mut Collector,
    args: &HistoryArgs,
) -> Option<HistoryConfig> {
    let consumer_group = collector.collect(
        ConsumerGroup::VARIABLE,
        consumer_group(args.consumer_group.as_deref()),
    );
    let batch_max = collector.collect(
        BatchMax::VARIABLE,
        batch_max(args.batch_max_records.as_deref()),
    );
    let types = collector.collect("HISTORY_EVENT_TYPES", types(args.types.as_deref()));
    let retention = collector.collect(
        RetentionDays::VARIABLE,
        retention(args.retention_days.as_deref()),
    );
    let sweep_interval = collector.collect(
        SweepInterval::VARIABLE,
        sweep_interval(args.sweep_interval.as_deref()),
    );
    let sweep_batch = collector.collect(
        SweepBatch::VARIABLE,
        sweep_batch(args.sweep_batch.as_deref()),
    );
    Some(HistoryConfig {
        consumer_group: consumer_group?,
        batch_max: batch_max?,
        types: types?,
        retention: retention?,
        sweep_interval: sweep_interval?,
        sweep_batch: sweep_batch?,
    })
}

/// `HISTORY_CONSUMER_GROUP`: 1 to 255 characters of `A-Za-z0-9._-`.
fn consumer_group(raw: Option<&str>) -> Parsed<ConsumerGroup> {
    let name = raw.unwrap_or(ConsumerGroup::DEFAULT).to_owned();
    ConsumerGroup::new(name)
        .map_err(|_invalid| "must be 1 to 255 characters of A-Z a-z 0-9 . _ -".to_owned())
}

/// `HISTORY_BATCH_MAX_RECORDS`: an integer from 1 to 10000.
fn batch_max(raw: Option<&str>) -> Parsed<BatchMax> {
    let reason = "must be an integer from 1 to 10000";
    let records = parsed(raw, BatchMax::DEFAULT.get(), reason)?;
    BatchMax::new(records).map_err(|_invalid| reason.to_owned())
}

/// `HISTORY_EVENT_TYPES`: unset or empty stores nothing; the reason never holds an entry.
fn types(raw: Option<&str>) -> Parsed<HistoryTypes> {
    HistoryTypes::parse(raw.unwrap_or_default()).map_err(|_invalid| {
        "must be a comma-separated list of `<type>` or `<type>:<member>+<member>` entries"
            .to_owned()
    })
}

/// `HISTORY_RETENTION_DAYS`: an integer from 1 to 3650.
fn retention(raw: Option<&str>) -> Parsed<RetentionDays> {
    let reason = "must be an integer from 1 to 3650";
    let days = parsed(raw, RetentionDays::DEFAULT.days(), reason)?;
    RetentionDays::new(days).map_err(|_invalid| reason.to_owned())
}

/// `HISTORY_SWEEP_INTERVAL`: a duration from 1 minute to 24 hours.
fn sweep_interval(raw: Option<&str>) -> Parsed<SweepInterval> {
    let reason = || "must be a duration from 1m to 24h".to_owned();
    let interval: Option<Duration> = raw.map_or(Some(SweepInterval::DEFAULT.get()), parse_duration);
    SweepInterval::new(interval.ok_or_else(reason)?).map_err(|_invalid| reason())
}

/// `HISTORY_SWEEP_BATCH`: an integer from 1 to 100000.
fn sweep_batch(raw: Option<&str>) -> Parsed<SweepBatch> {
    let reason = "must be an integer from 1 to 100000";
    let rows = parsed(raw, SweepBatch::DEFAULT.get(), reason)?;
    SweepBatch::new(rows).map_err(|_invalid| reason.to_owned())
}
