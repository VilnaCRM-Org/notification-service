//! The catch-up read of an owner: the notifications after a cursor or since a time, in arrival
//! order, selected by a view (decisions D5, D6 and D11).

use std::collections::BTreeSet;
use std::sync::Arc;

use history_domain::{
    CatchUpItem, CatchUpMode, CatchUpOutcome, CatchUpQuery, CatchUpResult, CatchUpStart, Epoch,
    HistoryError, HistoryMetrics, NotificationRepository, OccurredAt, OwnerId, PageSize,
    SyncCursor, TypeCode,
};
use shared_domain::{ProjectScope, TypeFilter, View, matches};

use crate::owner::{NextCursor, NotificationPage, PageItem, sync_cursor_of};

/// How many notifications one call of the store is asked for: the walk reads the owner's entries
/// in chunks of this size until the page is full (decision D5).
pub const CHUNK: u32 = 100;

/// The project part of the view of a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectChoice {
    /// Neither `projectId` nor `withoutProject=true`: every notification of the types.
    All,
    /// `withoutProject=true`: the view of a stream opened without `projectId`.
    UserOnly,
    /// `projectId`: the view of a stream opened with this project.
    Project(OwnerId),
}

/// The view of a catch-up request: the types and the project part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewSpec {
    /// The types asked for; `None` selects every stored type.
    pub types: Option<BTreeSet<TypeCode>>,
    /// The project part.
    pub project: ProjectChoice,
}

impl ViewSpec {
    /// The view of a request that names no `types`, `projectId` or `withoutProject`.
    #[must_use]
    pub const fn all() -> Self {
        Self {
            types: None,
            project: ProjectChoice::All,
        }
    }

    /// Whether a stored notification of `type_code` and `project` belongs to the view.
    fn selects(&self, type_code: &TypeCode, project: Option<&OwnerId>) -> bool {
        let types: Vec<&str> = self.types.iter().flatten().map(TypeCode::as_str).collect();
        let view = View {
            types: if self.types.is_some() {
                TypeFilter::Only(&types)
            } else {
                TypeFilter::Every
            },
            project: match &self.project {
                ProjectChoice::All => ProjectScope::All,
                ProjectChoice::UserOnly => ProjectScope::UserOnly,
                ProjectChoice::Project(id) => ProjectScope::Project(id.as_str()),
            },
        };
        matches(&view, type_code.as_str(), project.map(OwnerId::as_str))
    }
}

/// What a catch-up request asks: where it starts, since when and for which view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatchUpSpec {
    /// `after`; `None` for a request with `since` only, which also lists the notifications that
    /// have no key.
    pub start: Option<CatchUpStart>,
    /// `since`: the earliest time of an event.
    pub since: Option<OccurredAt>,
    /// The view.
    pub view: ViewSpec,
}

/// Reads the notifications of an owner after a cursor or since a time.
#[derive(Debug, Clone)]
pub struct CatchUpNotifications {
    repository: Arc<dyn NotificationRepository>,
    metrics: Arc<dyn HistoryMetrics>,
}

impl CatchUpNotifications {
    /// The use case over the store and the metrics.
    #[must_use]
    pub fn new(
        repository: Arc<dyn NotificationRepository>,
        metrics: Arc<dyn HistoryMetrics>,
    ) -> Self {
        Self {
            repository,
            metrics,
        }
    }

    /// The page of at most `limit` notifications of `owner` that follow the start of `spec`, oldest
    /// key first, that match its view and, with `since`, occurred at or after it. The store is read
    /// in chunks until `limit + 1` notifications match or the owner has no more entries: the extra
    /// one says that another page exists and stays out of the page; the cursor of the last
    /// examined notification is the resume cursor of a last page, so a page that the view filtered
    /// to nothing still moves the client on.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::CursorUnknown`] for a cursor that belongs to no index of the owner
    /// and [`HistoryError::Unavailable`] when the store cannot be reached.
    pub async fn run(
        &self,
        owner: &OwnerId,
        spec: &CatchUpSpec,
        limit: PageSize,
    ) -> Result<NotificationPage, HistoryError> {
        let mode = if spec.start.is_some() {
            CatchUpMode::After
        } else {
            CatchUpMode::Since
        };
        let result = self.walk(owner, spec, limit).await;
        match &result {
            Ok(page) if page.retention_gap => {
                self.metrics
                    .catch_up_request(mode, CatchUpResult::RetentionGap);
            }
            Ok(_page) => self.metrics.catch_up_request(mode, CatchUpResult::Ok),
            Err(HistoryError::CursorUnknown) => self
                .metrics
                .catch_up_request(mode, CatchUpResult::CursorUnknown),
            Err(_failure) => {}
        }
        result
    }

    async fn walk(
        &self,
        owner: &OwnerId,
        spec: &CatchUpSpec,
        limit: PageSize,
    ) -> Result<NotificationPage, HistoryError> {
        let mut walk = Walk::new(spec, usize::try_from(limit.get()).unwrap_or(usize::MAX));
        let mut start = spec.start;
        loop {
            let query = CatchUpQuery {
                start,
                since: spec.since.clone(),
                limit: CHUNK,
                ensure_epoch: false,
            };
            let outcome = self.repository.catch_up(owner, query).await?;
            let CatchUpOutcome::Page(page) = outcome else {
                return Err(HistoryError::CursorUnknown);
            };
            walk.retention_gap |= page.retention_gap;
            walk.epoch = page.epoch;
            // The last entry that the store answered, a refused body included: the walk goes on
            // after it, so a chunk whose bodies were all refused cannot hold it.
            let last = page
                .last_key
                .map(|key| sync_cursor_of(walk.epoch, (key > 0).then_some(key)));
            if walk.take(page.items) {
                return Ok(walk.finish(true));
            }
            if let Some(Some(cursor)) = last {
                walk.examined = Some(CatchUpStart::After(cursor));
            }
            start = match (page.more, last) {
                (true, Some(Some(cursor))) => Some(CatchUpStart::After(cursor)),
                (true, Some(None)) if walk.examined == start => {
                    return Ok(walk.finish(false));
                }
                (true, Some(None)) => walk.examined,
                (true, None) | (false, _) => return Ok(walk.finish(false)),
            };
        }
    }
}

/// The state of the walk over the chunks of one request.
struct Walk<'a> {
    spec: &'a CatchUpSpec,
    want: usize,
    items: Vec<(CatchUpItem, Option<SyncCursor>)>,
    examined: Option<CatchUpStart>,
    epoch: Option<Epoch>,
    retention_gap: bool,
}

impl<'a> Walk<'a> {
    const fn new(spec: &'a CatchUpSpec, want: usize) -> Self {
        Self {
            spec,
            want,
            items: Vec::new(),
            examined: spec.start,
            epoch: None,
            retention_gap: false,
        }
    }

    /// Examines the items of a chunk in order; true when one more than the page holds matched.
    fn take(&mut self, chunk: Vec<CatchUpItem>) -> bool {
        for item in chunk {
            let cursor = sync_cursor_of(self.epoch, item.key);
            self.examined = Some(cursor.map_or_else(
                || self.examined.unwrap_or(CatchUpStart::Origin),
                CatchUpStart::After,
            ));
            let notification = &item.stored.notification;
            let selected = self
                .spec
                .view
                .selects(&notification.type_code, item.project_id.as_ref());
            if selected && self.items.len() == self.want {
                return true;
            }
            if selected {
                self.items.push((item, cursor));
            }
        }
        false
    }

    /// The answer; `more` says that the extra notification matched.
    fn finish(self, more: bool) -> NotificationPage {
        let last = self
            .items
            .last()
            .map(|(_, cursor)| cursor.map_or(CatchUpStart::Origin, CatchUpStart::After));
        let resume_cursor = if more { last } else { self.examined };
        NotificationPage {
            next_cursor: last.filter(|_last| more).map(NextCursor::Arrival),
            resume_cursor,
            retention_gap: self.retention_gap,
            items: self
                .items
                .into_iter()
                .map(|(item, sync_cursor)| PageItem {
                    notification: item.stored.notification,
                    sync_cursor,
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests;
