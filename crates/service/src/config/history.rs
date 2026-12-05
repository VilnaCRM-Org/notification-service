//! The settings of the notification history: the consumer group, the stored types and the
//! time to live and the cap. They are validated whether or not `VALKEY_URLS` enables the history, so that
//! `check-config` finds a fault before a cluster is added.

use std::time::Duration;

use history_application::{HistoryCap, HistoryTtl, HistoryTypes, ProgressRefresh};
use history_infrastructure::kafka::{BatchMax, ConsumerGroup, SessionTimeout};

use super::{Collector, Parsed, parse_duration, parsed};
use crate::cli::HistoryArgs;

/// The validated settings of the notification history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryConfig {
    /// The consumer group (`HISTORY_CONSUMER_GROUP`).
    pub consumer_group: ConsumerGroup,
    /// The most records one round reads (`HISTORY_BATCH_MAX_RECORDS`).
    pub batch_max: BatchMax,
    /// The session time-out of the consumer (`HISTORY_SESSION_TIMEOUT`).
    pub session_timeout: SessionTimeout,
    /// The stored types and their parameters (`HISTORY_EVENT_TYPES`).
    pub types: HistoryTypes,
    /// How long a notification lives (`HISTORY_TTL`).
    pub ttl: HistoryTtl,
    /// The most notifications an owner keeps (`HISTORY_CAP`).
    pub cap: HistoryCap,
    /// How often an unchanged progress mark is rewritten (`HISTORY_PROGRESS_REFRESH`).
    pub progress_refresh: ProgressRefresh,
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
    let session_timeout = collector.collect(
        SessionTimeout::VARIABLE,
        session_timeout(args.session_timeout.as_deref()),
    );
    let types = collector.collect("HISTORY_EVENT_TYPES", types(args.types.as_deref()));
    let ttl = collector.collect(HistoryTtl::VARIABLE, ttl(args.ttl.as_deref()));
    let cap = collector.collect(HistoryCap::VARIABLE, cap(args.cap.as_deref()));
    let progress_refresh = collector.collect(
        ProgressRefresh::VARIABLE,
        progress_refresh(args.progress_refresh.as_deref()),
    );
    Some(HistoryConfig {
        consumer_group: consumer_group?,
        batch_max: batch_max?,
        session_timeout: session_timeout?,
        types: types?,
        ttl: ttl?,
        cap: cap?,
        progress_refresh: progress_refresh?,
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

/// `HISTORY_SESSION_TIMEOUT`: a duration from 6 seconds to 5 minutes.
fn session_timeout(raw: Option<&str>) -> Parsed<SessionTimeout> {
    let reason = || "must be a duration from 6s to 5m".to_owned();
    let period: Option<Duration> = raw.map_or(Some(SessionTimeout::DEFAULT.get()), parse_duration);
    SessionTimeout::new(period.ok_or_else(reason)?).map_err(|_invalid| reason())
}

/// `HISTORY_EVENT_TYPES`: unset or empty stores nothing; the reason never holds an entry.
fn types(raw: Option<&str>) -> Parsed<HistoryTypes> {
    HistoryTypes::parse(raw.unwrap_or_default()).map_err(|_invalid| {
        "must be a comma-separated list of `<type>` or `<type>:<member>+<member>` entries"
            .to_owned()
    })
}

/// `HISTORY_TTL`: a duration from 1 minute to 7 days.
fn ttl(raw: Option<&str>) -> Parsed<HistoryTtl> {
    let reason = || "must be a duration from 1m to 168h".to_owned();
    let period: Option<Duration> = raw.map_or(Some(HistoryTtl::DEFAULT.get()), parse_duration);
    HistoryTtl::new(period.ok_or_else(reason)?).map_err(|_invalid| reason())
}

/// `HISTORY_CAP`: an integer from 10 to 100.
fn cap(raw: Option<&str>) -> Parsed<HistoryCap> {
    let reason = "must be an integer from 10 to 100";
    let notifications = parsed(raw, HistoryCap::DEFAULT.get(), reason)?;
    HistoryCap::new(notifications).map_err(|_invalid| reason.to_owned())
}

/// `HISTORY_PROGRESS_REFRESH`: a duration from 100 milliseconds to 10 seconds.
fn progress_refresh(raw: Option<&str>) -> Parsed<ProgressRefresh> {
    let reason = || "must be a duration from 100ms to 10s".to_owned();
    let period: Option<Duration> = raw.map_or(Some(ProgressRefresh::DEFAULT.get()), parse_duration);
    ProgressRefresh::new(period.ok_or_else(reason)?).map_err(|_invalid| reason())
}
