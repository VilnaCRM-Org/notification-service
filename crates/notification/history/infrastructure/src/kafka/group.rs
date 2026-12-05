//! The consumer group of the history.
//!
//! [`GroupSource`] joins the group of [`ConsumerGroup`] on the topic, starts
//! a new group at the earliest retained offset and commits only on request, after the caller has
//! stored the batch (at-least-once). It connects before its first poll and again after a call
//! that failed: the failed consumer is closed in the background, which leaves the group, and the
//! new one resumes after the last commit, so nothing is skipped because a batch failed.
//!
//! A poll, the connect of its first call included, ends within the request time-out plus the wait.
//!
//! A poll that returns nothing while the broker has not answered a fetch for longer than the
//! request time-out plus the wait fails, because the client retries a lost broker for ever. A broker
//! does not answer a fetch of an idle partition with the partition in it, so the age of the last
//! fetch alone would fail every poll of an idle topic: a partition that looks silent is asked for
//! its offsets, and only a broker that does not answer that fails the poll.
//!
//! A poll that follows a poll with no commit between them seeks back to the first record of the
//! uncommitted batch and reads it again; this also keeps the membership of the group alive while
//! the store is down.
//!
//! A source that is dropped, like one that failed, closes its consumer in the background, which
//! leaves the group.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use history_domain::{EventSource, HistoryError, HistoryMetrics, SourceRecord};
use krafka::consumer::{
    AutoOffsetReset, Consumer, IsolationLevel, OffsetAndMetadata, TopicPartition,
};
use krafka::{ConsumerRecord, KrafkaError, Offset, PartitionId};

use super::{
    BatchMax, Connector, ConsumerGroup, Failure, KafkaSettings, SessionTimeout, bounded, timed_out,
};

/// The offsets of the uncommitted records of one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Span {
    /// The offset of the first record that was handed out.
    first: Offset,
    /// The offset after the last record that was handed out: what a commit writes.
    next: Offset,
}

/// A consumer that is joined to the group, and what it handed out since the last commit.
struct Session {
    consumer: Consumer,
    uncommitted: BTreeMap<PartitionId, Span>,
    progress: Progress,
}

/// What a session knows of the end of the topic and of its own commits, so that the lag is the
/// records that are not committed, not the records that are not yet read: a batch that was handed
/// out and not stored is still behind.
#[derive(Debug, Default, PartialEq, Eq)]
struct Progress {
    /// The assigned partitions.
    assigned: BTreeSet<PartitionId>,
    /// The last high watermark that a fetch reported, per partition.
    ends: BTreeMap<PartitionId, Offset>,
    /// The offset after the last commit, or where the uncommitted batch starts, per partition.
    committed: BTreeMap<PartitionId, Offset>,
    /// The offset up to which the consumer finished, per partition: what the last commit wrote, or
    /// the position after a poll that left no batch pending. It does not move while a batch is
    /// pending, so it never exceeds the end of the last committed batch then.
    finished: BTreeMap<PartitionId, Offset>,
}

impl Progress {
    /// Takes what the client knows after a poll: `(partition, high watermark, position)` of every
    /// assigned partition. A partition with records that were handed out and not committed is
    /// committed up to where they start; any other one up to its position.
    fn observe(
        &mut self,
        partitions: impl IntoIterator<Item = (PartitionId, Option<Offset>, Option<Offset>)>,
        uncommitted: &BTreeMap<PartitionId, Span>,
    ) {
        self.assigned.clear();
        for (partition, end, position) in partitions {
            self.assigned.insert(partition);
            if let Some(end) = end {
                self.ends.insert(partition, end);
            }
            let start = uncommitted.get(&partition).map(|span| span.first);
            if let Some(committed) = start.or(position) {
                self.committed.insert(partition, committed);
            }
            if let Some(position) = position.filter(|_position| start.is_none()) {
                self.finished.insert(partition, position);
            }
        }
    }

    /// Takes the commit of `offsets`, `(partition, next offset)` pairs.
    fn commit(&mut self, offsets: impl IntoIterator<Item = (PartitionId, Offset)>) {
        for (partition, next) in offsets {
            self.committed.insert(partition, next);
            self.finished.insert(partition, next);
        }
    }

    /// How far the consumer finished: the lowest finished offset over the assigned partitions.
    /// It is `None` while nothing is assigned or an assigned partition has none yet, so that the
    /// caller keeps its last known value.
    fn position(&self) -> Option<u64> {
        let finished = self
            .assigned
            .iter()
            .map(|partition| self.finished.get(partition).copied())
            .collect::<Option<Vec<Offset>>>()?;
        let lowest = finished.into_iter().min()?;
        u64::try_from(lowest).ok()
    }

    /// The partitions that this session has seen, assigned or not.
    fn known(&self) -> Vec<PartitionId> {
        let seen: BTreeSet<PartitionId> = self
            .ends
            .keys()
            .chain(self.committed.keys())
            .copied()
            .collect();
        seen.into_iter().collect()
    }

    /// The records between the committed offset and the high watermark over the assigned
    /// partitions. It is `None` while the end or the commit of an assigned partition is unknown, so
    /// that the gauge keeps its last known value and never falls to 0 for want of an answer.
    fn behind(&self) -> Option<u64> {
        if self.assigned.is_empty() {
            return None;
        }
        self.assigned.iter().try_fold(0_u64, |total, partition| {
            let end = self.ends.get(partition)?;
            let committed = self.committed.get(partition)?;
            let behind = u64::try_from(end.saturating_sub(*committed)).unwrap_or(0);
            Some(total.saturating_add(behind))
        })
    }
}

/// The reader of the topic in the consumer group of the history.
pub struct GroupSource {
    connector: Connector,
    group: ConsumerGroup,
    batch_max: BatchMax,
    session_timeout: SessionTimeout,
    metrics: Arc<dyn HistoryMetrics>,
    session: Option<Session>,
    /// The partitions that a session of this source has seen, kept across sessions so that the lag is
    /// known while a new session has no partition yet.
    known: Vec<PartitionId>,
    /// The last position that a session knew, kept across sessions and failed calls.
    position: Option<u64>,
}

impl fmt::Debug for GroupSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GroupSource")
            .field("group", &self.group)
            .field("batch_max", &self.batch_max)
            .field("session_timeout", &self.session_timeout)
            .field("connected", &self.session.is_some())
            .finish_non_exhaustive()
    }
}

impl GroupSource {
    /// The source of the topic of `settings` for `group`. It builds no connection: the first poll
    /// connects. `metrics` receives the consumer lag after every poll and every commit.
    #[must_use]
    pub fn new(
        settings: KafkaSettings,
        group: ConsumerGroup,
        batch_max: BatchMax,
        metrics: Arc<dyn HistoryMetrics>,
    ) -> Self {
        Self::on(Connector::new(settings), group, batch_max, metrics)
    }

    /// The source on the handles of `connector`.
    pub(crate) fn on(
        connector: Connector,
        group: ConsumerGroup,
        batch_max: BatchMax,
        metrics: Arc<dyn HistoryMetrics>,
    ) -> Self {
        Self {
            connector,
            group,
            batch_max,
            session_timeout: SessionTimeout::DEFAULT,
            metrics,
            session: None,
            known: Vec::new(),
            position: None,
        }
    }

    /// The source with `timeout` as the session time-out of its consumer: how long the group waits for
    /// a heartbeat before it takes the partitions away, and so how long a rejoin after a restart of
    /// the broker can take.
    #[must_use]
    pub const fn with_session_timeout(mut self, timeout: SessionTimeout) -> Self {
        self.session_timeout = timeout;
        self
    }

    /// Connects a consumer, joins the group and subscribes to the topic.
    async fn join(&self) -> Result<Session, Failure> {
        let settings = &self.connector.settings;
        let kafka = self.connector.connect().await?;
        let consumer = kafka
            .consumer(self.group.as_str())
            .auto_offset_reset(AutoOffsetReset::Earliest)
            .enable_auto_commit(false)
            .isolation_level(IsolationLevel::ReadCommitted)
            .metrics_push(false)
            .fetch_max_wait(settings.fetch_wait)
            .session_timeout(self.session_timeout.get())
            .heartbeat_interval(
                self.session_timeout
                    .get()
                    .checked_div(3)
                    .unwrap_or_default(),
            )
            .lag_staleness_threshold(settings.request_timeout.saturating_add(settings.fetch_wait))
            .max_poll_records(i32::try_from(self.batch_max.get()).unwrap_or(i32::MAX))
            .build();
        let consumer = bounded(settings.request_timeout, consumer).await?;
        let subscribe = consumer.subscribe([settings.topic.as_str()]);
        bounded(settings.request_timeout, subscribe).await?;
        Ok(Session {
            consumer,
            uncommitted: BTreeMap::new(),
            progress: Progress::default(),
        })
    }

    /// The session, joined when there is none.
    async fn session(&mut self) -> Result<&mut Session, Failure> {
        if self.session.is_none() {
            self.session = Some(self.join().await?);
        }
        self.session.as_mut().ok_or(Failure::Broker)
    }

    /// Drops the session and closes its consumer in the background, so that the caller returns at
    /// once and the group is left. Without a runtime there is nothing to close it on, and the
    /// group notices the loss after its session time-out.
    fn discard(&mut self) {
        let Some(session) = self.session.take() else {
            return;
        };
        let limit = self.connector.settings.request_timeout;
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _closed = tokio::time::timeout(limit, session.consumer.close()).await;
            });
        }
    }

    /// One poll: rewinds to the uncommitted batch, reads, keeps `max_records` and reports the lag.
    /// The whole poll, a connect and a join included, shares one deadline of the request time-out
    /// plus the wait.
    async fn read(&mut self, max_records: usize) -> Result<Vec<SourceRecord>, Failure> {
        let settings = Arc::clone(&self.connector.settings);
        let limit = settings.request_timeout.saturating_add(settings.fetch_wait);
        let outcome = tokio::time::timeout(limit, self.fetched(&settings, max_records)).await;
        let (records, lag) = match outcome {
            Ok(Ok(fetched)) => fetched,
            Ok(Err(failure)) => {
                self.report_failed_round(&settings);
                return Err(failure);
            }
            Err(elapsed) => {
                self.report_failed_round(&settings);
                return Err(timed_out(elapsed));
            }
        };
        report(self.metrics.as_ref(), lag);
        Ok(records
            .into_iter()
            .map(|record| SourceRecord {
                value: record.value.map(Vec::from),
                offset: u64::try_from(record.offset).unwrap_or_default(),
            })
            .collect())
    }

    /// Reports the lag after a poll that failed, as far as the brokers answer within one request
    /// time-out: while the group rejoins after a broker restart every poll fails, and the gauge would
    /// stay on its last value, which is 0 when the group was caught up before. The ask runs on its own
    /// task and with a consumer that never joins the group, so that it neither delays the next round
    /// nor holds up the rebalance. When nothing answers the gauge keeps its last value.
    fn report_failed_round(&self, settings: &Arc<KafkaSettings>) {
        let mut seen = self
            .session
            .as_ref()
            .map_or_else(Vec::new, |session| session.progress.known());
        seen.extend_from_slice(&self.known);
        seen.sort_unstable();
        seen.dedup();
        let (connector, group) = (self.connector.clone(), self.group.clone());
        let (settings, metrics) = (Arc::clone(settings), Arc::clone(&self.metrics));
        tokio::spawn(async move {
            let ask = async {
                let kafka = connector.connect().await.ok()?;
                let probe = kafka.consumer(group.as_str()).metrics_push(false).build();
                let probe = bounded(settings.request_timeout, probe).await.ok()?;
                rejoining_lag(&probe, &settings, &seen).await
            };
            let lag = tokio::time::timeout(settings.request_timeout, ask).await;
            report(metrics.as_ref(), lag.unwrap_or(None));
        });
    }

    /// Joins when there is no session, then rewinds, polls and answers the records and the lag.
    async fn fetched(
        &mut self,
        settings: &KafkaSettings,
        max_records: usize,
    ) -> Result<(Vec<ConsumerRecord>, Option<u64>), Failure> {
        let known = self.known.clone();
        let fetched = fetch(self.session().await?, settings, max_records, &known).await?;
        let seen = self
            .session
            .as_ref()
            .map(|session| session.progress.known());
        if let Some(seen) = seen.filter(|seen| !seen.is_empty()) {
            self.known = seen;
        }
        self.remember_position();
        Ok(fetched)
    }

    /// One commit of the offsets after the records of the last poll.
    async fn write_commit(&mut self) -> Result<(), Failure> {
        let Some(session) = self.session.as_mut().filter(|s| !s.uncommitted.is_empty()) else {
            return Ok(());
        };
        let topic = self.connector.settings.topic.as_str();
        let offsets: Vec<(TopicPartition, OffsetAndMetadata)> = session
            .uncommitted
            .iter()
            .map(|(partition, span)| {
                (
                    TopicPartition::new(topic, *partition),
                    OffsetAndMetadata::new(span.next),
                )
            })
            .collect();
        let limit = self.connector.settings.request_timeout;
        bounded(limit, session.consumer.commit_offsets(offsets)).await?;
        let committed = session.uncommitted.iter().map(|(p, span)| (*p, span.next));
        session.progress.commit(committed);
        session.uncommitted.clear();
        report(self.metrics.as_ref(), session.progress.behind());
        self.remember_position();
        Ok(())
    }

    /// Takes the position of the session when it knows one; otherwise the last one stays.
    fn remember_position(&mut self) {
        let known = self
            .session
            .as_ref()
            .and_then(|session| session.progress.position());
        self.position = known.or(self.position);
    }
}

/// Gives `lag` to the gauge when it is known; an unknown lag leaves the last value in place.
fn report(metrics: &dyn HistoryMetrics, lag: Option<u64>) {
    if let Some(lag) = lag {
        metrics.consumer_lag(lag);
    }
}

/// Rewinds the session to its uncommitted batch, polls, keeps `max_records` of what came and
/// answers them with the lag of the consumer, when it is known; the dropped tail is read again by the
/// next poll.
async fn fetch(
    session: &mut Session,
    settings: &KafkaSettings,
    max_records: usize,
    known: &[PartitionId],
) -> Result<(Vec<ConsumerRecord>, Option<u64>), Failure> {
    let rewind = (session.uncommitted.iter())
        .map(|(partition, span)| (*partition, span.first))
        .collect();
    seek(&session.consumer, &settings.topic, rewind).await?;
    session.uncommitted.clear();
    let mut records = session.consumer.poll(settings.fetch_wait).await?;
    if records.is_empty() && is_silent(&session.consumer, settings).await {
        return Err(Failure::Broker);
    }
    let dropped = records.split_off(records.len().min(max_records));
    seek(&session.consumer, &settings.topic, first_offsets(&dropped)).await?;
    session.uncommitted = spans(&records);
    let partitions = session.consumer.lag().await;
    let unsettled = (partitions.values()).any(|lag| lag.stale || lag.high_watermark.is_none());
    session.progress.observe(
        partitions
            .iter()
            .map(|(partition, lag)| (partition.partition, lag.high_watermark, lag.position)),
        &session.uncommitted,
    );
    let behind = if session.progress.assigned.is_empty() || unsettled {
        let mut seen = session.progress.known();
        seen.extend_from_slice(known);
        seen.sort_unstable();
        seen.dedup();
        rejoining_lag(&session.consumer, settings, &seen).await
    } else {
        session.progress.behind()
    };
    Ok((records, behind))
}

/// The lag of a member that is not settled, which is the case while it rejoins the group after
/// a broker restart (up to the session time-out): it holds no partition, or it still holds the old
/// ones with end offsets that no fetch has refreshed, so that the cached lag would read 0. The
/// committed offsets that the coordinator holds against the end offsets that the brokers report,
/// over the `partitions` that the source has seen.
/// A partition that the group never committed counts from its log start. It is `None` when no
/// partition has been seen or a broker does not answer, so that the gauge keeps its last value.
async fn rejoining_lag(
    consumer: &Consumer,
    settings: &KafkaSettings,
    partitions: &[PartitionId],
) -> Option<u64> {
    if partitions.is_empty() {
        return None;
    }
    let topic = settings.topic.as_str();
    let asked: Vec<(&str, PartitionId)> = partitions.iter().map(|p| (topic, *p)).collect();
    let committed = bounded(settings.request_timeout, consumer.committed(&asked))
        .await
        .ok()?;
    let mut total = 0_u64;
    for partition in partitions {
        let marks = consumer.fetch_watermarks(topic, *partition);
        let (low, high) = bounded(settings.request_timeout, marks).await.ok()?;
        let from = committed
            .get(&(topic.to_owned(), *partition))
            .map_or(low, |position| position.offset);
        total = total.saturating_add(u64::try_from(high.saturating_sub(from)).unwrap_or(0));
    }
    Some(total)
}

/// Moves the consumer to `offsets`, `(partition, offset)` pairs. It is local state, with no request.
async fn seek(
    consumer: &Consumer,
    topic: &str,
    offsets: Vec<(PartitionId, Offset)>,
) -> Result<(), Failure> {
    let offsets: Vec<(TopicPartition, Offset)> = offsets
        .into_iter()
        .map(|(partition, offset)| (TopicPartition::new(topic, partition), offset))
        .collect();
    Ok(consumer.seek_many(offsets).await?)
}

/// The smallest offset of each partition among `records`, as the positions to seek back to.
fn first_offsets(records: &[ConsumerRecord]) -> Vec<(PartitionId, Offset)> {
    let mut firsts: BTreeMap<PartitionId, Offset> = BTreeMap::new();
    for record in records {
        let first = firsts.entry(record.partition).or_insert(record.offset);
        *first = (*first).min(record.offset);
    }
    firsts.into_iter().collect()
}

/// The first offset and the offset after the last one of each partition among `records`.
fn spans(records: &[ConsumerRecord]) -> BTreeMap<PartitionId, Span> {
    let mut spans: BTreeMap<PartitionId, Span> = BTreeMap::new();
    for record in records {
        let span = spans.entry(record.partition).or_insert(Span {
            first: record.offset,
            next: record.offset,
        });
        span.first = span.first.min(record.offset);
        span.next = span.next.max(record.offset.saturating_add(1));
    }
    spans
}

/// Whether a partition that was fetched before has not been fetched for longer than the request
/// time-out plus the wait and the broker does not answer a request for its offsets either: the
/// client retries a lost broker for ever and hands out nothing, so an empty poll is not told from
/// an idle topic without this. An idle partition is not fetched with an answer either, so the age
/// alone is no proof. A partition that was never fetched is not silent: it may have been assigned
/// a moment ago. Every stale partition is asked, in one batch with one request per leader, so one
/// lost leader of a cluster is found whatever the other leaders answer.
async fn is_silent(consumer: &Consumer, settings: &KafkaSettings) -> bool {
    let stale =
        stale_partitions(consumer.lag().await.iter().map(|(partition, lag)| {
            (partition.partition, lag.stale, lag.high_watermark.is_some())
        }));
    !stale.is_empty() && !answers(consumer, settings, &stale).await
}

/// The partitions to ask for their end offset, from `(partition, stale, has a high watermark)`
/// of each assigned partition: every stale one with a watermark, in ascending order. A stale
/// partition without a watermark was never answered by a fetch, so it is not proof of silence,
/// and one that is not stale was fetched lately.
fn stale_partitions(lag: impl IntoIterator<Item = (PartitionId, bool, bool)>) -> Vec<PartitionId> {
    let mut stale: Vec<PartitionId> = lag
        .into_iter()
        .filter(|(_, stale, watermark)| *stale && *watermark)
        .map(|(partition, _, _)| partition)
        .collect();
    stale.sort_unstable();
    stale
}

/// The timestamp that asks for the end offset of a partition.
const LATEST: i64 = -1;

/// Whether the brokers answer a request for the end offset of every one of `partitions` within
/// the request time-out; an error, a missing answer or an elapsed limit is no answer.
async fn answers(
    consumer: &Consumer,
    settings: &KafkaSettings,
    partitions: &[PartitionId],
) -> bool {
    let asked: Vec<(&str, PartitionId)> = partitions
        .iter()
        .map(|partition| (settings.topic.as_str(), *partition))
        .collect();
    let call = async { Ok::<_, KrafkaError>(consumer.offsets_for_times(&asked, LATEST).await) };
    let expected = partitions.len();
    (bounded(settings.request_timeout, call).await)
        .is_ok_and(|offsets| every_partition_answered(&offsets, expected))
}

/// Whether `offsets` holds an answer, not an error, for each of `expected` partitions.
fn every_partition_answered(
    offsets: &HashMap<(String, PartitionId), Result<Offset, KrafkaError>>,
    expected: usize,
) -> bool {
    offsets.len() == expected && offsets.values().all(Result::is_ok)
}

impl Drop for GroupSource {
    /// A node that stops leaves the group, so that the next node takes the partition at once.
    fn drop(&mut self) {
        self.discard();
    }
}

#[async_trait]
impl EventSource for GroupSource {
    async fn poll(&mut self, max_records: usize) -> Result<Vec<SourceRecord>, HistoryError> {
        let result = self.read(max_records).await;
        result.map_err(|failure| {
            self.discard();
            self.connector.failed(failure, "poll")
        })
    }

    async fn commit(&mut self) -> Result<(), HistoryError> {
        let result = self.write_commit().await;
        result.map_err(|failure| {
            self.discard();
            self.connector.failed(failure, "commit")
        })
    }

    fn position(&self) -> Option<u64> {
        self.position
    }
}

#[cfg(test)]
mod tests;
