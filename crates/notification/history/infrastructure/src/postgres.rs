//! The PostgreSQL adapter of the store of notifications.
//!
//! Every statement is a `sqlx::query` with bound parameters, never a `query!` macro, so the crate
//! needs no offline query metadata. The crate reads no JSON: parameters are written as text that
//! the statement casts to `jsonb`, and read back as three arrays (names, kinds, texts) that
//! `jsonb_each` produces. A time is written as microseconds since the epoch and read back as text,
//! so the crate needs no time library either.
//!
//! The adapter owns the gauge `notification_history_database_up`: it is set after every statement,
//! whatever the caller, so the gauge never lags behind the last use of the database. An error is
//! logged as a fixed reason and the SQLSTATE, never as the message of the driver: the message of
//! a constraint violation can hold the owner id.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use history_domain::{
    HistoryCursor, HistoryError, HistoryMetrics, Notification, NotificationId,
    NotificationRepository, OccurredAt, OwnerId, ParameterValue, Parameters, StoreOutcome,
    StoredNotification, TypeCode, UnreadCount,
};
use sqlx::Error;
use sqlx::error::DatabaseError;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row as _};
use uuid::Uuid;

use self::statement::{DELETE, LIST, MARK_ALL_READ, MARK_READ, STORE, SWEEP, UNREAD_COUNT};

pub mod statement;

/// The store of notifications in the table `notifications`.
#[derive(Clone)]
pub struct PgNotificationRepository {
    pool: PgPool,
    metrics: Arc<dyn HistoryMetrics>,
}

impl fmt::Debug for PgNotificationRepository {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PgNotificationRepository")
            .finish_non_exhaustive()
    }
}

impl PgNotificationRepository {
    /// The store over `pool`, which may be lazy: nothing connects before the first call.
    #[must_use]
    pub fn new(pool: PgPool, metrics: Arc<dyn HistoryMetrics>) -> Self {
        Self { pool, metrics }
    }

    /// Records the outcome of a statement in the gauge and the log and maps it to the port's error.
    fn settle<T>(
        &self,
        operation: &'static str,
        result: Result<T, Error>,
    ) -> Result<T, HistoryError> {
        self.metrics.database_up(result.is_ok());
        result.map_err(|error| {
            let (reason, sqlstate) = (reason(&error), sqlstate(&error));
            tracing::warn!(operation, reason, sqlstate, "history database call failed");
            HistoryError::Unavailable
        })
    }

    /// Inserts the columns in one transaction and answers the pairs of the rows it made. When the
    /// database refuses the batch as data (SQLSTATE class 22 or 23), the rows are inserted one by
    /// one, each in a transaction of its own, and the refused ones are listed: a record that the
    /// database can never take must not stop the consumer for good.
    async fn insert(&self, columns: Columns) -> Result<Inserted, HistoryError> {
        match self.insert_rows(&columns).await {
            Err(error) if is_data_error(&error) => {
                self.refused(&error);
                self.insert_one_by_one(&columns).await
            }
            other => self.settle("store", other).map(|pairs| Inserted {
                pairs,
                rejected: Vec::new(),
            }),
        }
    }

    async fn insert_one_by_one(&self, columns: &Columns) -> Result<Inserted, HistoryError> {
        let mut inserted = Inserted::default();
        for position in 0..columns.owners.len() {
            match self.insert_rows(&columns.row(position)).await {
                Err(error) if is_data_error(&error) => {
                    self.refused(&error);
                    inserted.rejected.push(position);
                }
                other => inserted.pairs.extend(self.settle("store", other)?),
            }
        }
        Ok(inserted)
    }

    async fn insert_rows(&self, columns: &Columns) -> Result<Vec<(String, Uuid)>, Error> {
        let mut transaction = self.pool.begin().await?;
        let rows = sqlx::query(STORE)
            .bind(&columns.owners)
            .bind(&columns.ids)
            .bind(&columns.types)
            .bind(&columns.micros)
            .bind(&columns.parameters)
            .bind(&columns.read)
            .fetch_all(&mut *transaction)
            .await?;
        transaction.commit().await?;
        rows.iter()
            .map(|row| Ok((row.try_get("owner_id")?, row.try_get("id")?)))
            .collect()
    }

    /// The database answered and refused a row as data: the gauge stays up, and the log names the
    /// SQLSTATE, never the message of the driver.
    fn refused(&self, error: &Error) {
        self.metrics.database_up(true);
        let sqlstate = sqlstate(error);
        tracing::warn!(sqlstate, "history database refused a row as data");
    }

    /// A row that does not read back as a notification: the table holds what the checks and the
    /// domain refuse, which only a manual edit can cause.
    fn corrupt(&self, operation: &'static str) -> HistoryError {
        self.metrics.database_up(false);
        let reason = "invalid_row";
        tracing::warn!(operation, reason, "history database call failed");
        HistoryError::Unavailable
    }
}

/// A fixed word for a failed call. The message of the driver is never logged.
fn reason(error: &Error) -> &'static str {
    if matches!(error, Error::PoolTimedOut) {
        "pool_timeout"
    } else if is_connection(error) {
        "connection"
    } else if error.as_database_error().is_some() {
        "database"
    } else {
        "other"
    }
}

/// Whether the connection to the database failed: it could not be opened, was lost or is closed.
const fn is_connection(error: &Error) -> bool {
    matches!(error, Error::Io(_) | Error::Tls(_) | Error::PoolClosed)
}

/// Whether the database refused the data it was given: SQLSTATE class 22 (data exception, such as
/// `22P05` for a character that `jsonb` cannot hold) or 23 (integrity constraint violation). Such an
/// error repeats for the same row for ever, unlike a lost connection or a timeout.
fn is_data_error(error: &Error) -> bool {
    error
        .as_database_error()
        .and_then(DatabaseError::code)
        .is_some_and(|code| code.starts_with("22") || code.starts_with("23"))
}

/// The SQLSTATE of a database error, `none` for any other error.
fn sqlstate(error: &Error) -> String {
    error
        .as_database_error()
        .and_then(DatabaseError::code)
        .map_or_else(|| "none".to_owned(), Cow::into_owned)
}

/// A time as the microseconds since the epoch that the statements bind; a time before the epoch is
/// 0 and one beyond `i64` is the largest value.
fn micros(time: SystemTime) -> i64 {
    let elapsed = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    i64::try_from(elapsed.as_micros()).unwrap_or(i64::MAX)
}

/// The bound arrays of a batch.
#[derive(Default)]
struct Columns {
    owners: Vec<String>,
    ids: Vec<Uuid>,
    types: Vec<String>,
    micros: Vec<i64>,
    parameters: Vec<String>,
    read: Vec<bool>,
}

/// The entry of `values` at `position` as a list of one.
fn only<T: Clone>(values: &[T], position: usize) -> Vec<T> {
    values.iter().skip(position).take(1).cloned().collect()
}

/// What the insert of a batch made: the pairs of the new rows and the positions, among the rows
/// that were bound, that the database refused as data.
#[derive(Default)]
struct Inserted {
    pairs: Vec<(String, Uuid)>,
    rejected: Vec<usize>,
}

impl Columns {
    /// The columns of the row at `position` alone.
    fn row(&self, position: usize) -> Self {
        Self {
            owners: only(&self.owners, position),
            ids: only(&self.ids, position),
            types: only(&self.types, position),
            micros: only(&self.micros, position),
            parameters: only(&self.parameters, position),
            read: only(&self.read, position),
        }
    }

    fn push(&mut self, notification: &Notification) {
        self.owners.push(notification.owner.as_str().to_owned());
        self.ids.push(notification.id.as_uuid());
        self.types.push(notification.type_code.as_str().to_owned());
        self.micros.push(micros(notification.occurred_at.instant()));
        self.parameters.push(notification.parameters.to_json());
        self.read.push(notification.read);
    }
}

#[async_trait]
impl NotificationRepository for PgNotificationRepository {
    async fn store(
        &self,
        batch: &[Notification],
        not_before: SystemTime,
    ) -> Result<Vec<StoreOutcome>, HistoryError> {
        let mut columns = Columns::default();
        let live: Vec<bool> = batch
            .iter()
            .map(|notification| !notification.occurred_at.is_before(not_before))
            .collect();
        for (notification, _) in batch.iter().zip(&live).filter(|(_, live)| **live) {
            columns.push(notification);
        }
        let inserted = if columns.owners.is_empty() {
            Inserted::default()
        } else {
            self.insert(columns).await?
        };
        Ok(outcomes(batch, &live, &inserted))
    }

    async fn list(
        &self,
        owner: &OwnerId,
        before: Option<HistoryCursor>,
        limit: u32,
    ) -> Result<Vec<StoredNotification>, HistoryError> {
        let result = sqlx::query(LIST)
            .bind(owner.as_str())
            .bind(before.map_or(i64::MAX, HistoryCursor::value))
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await;
        self.settle("list", result)?
            .iter()
            .map(|row| stored(owner, row))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| self.corrupt("list"))
    }

    async fn unread_count(&self, owner: &OwnerId) -> Result<UnreadCount, HistoryError> {
        let result = sqlx::query_scalar::<_, i64>(UNREAD_COUNT)
            .bind(owner.as_str())
            .fetch_one(&self.pool)
            .await;
        self.settle("unread_count", result)
            .map(UnreadCount::from_signed)
    }

    async fn mark_read(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        let result = sqlx::query(MARK_READ)
            .bind(owner.as_str())
            .bind(id.as_uuid())
            .execute(&self.pool)
            .await;
        self.settle("mark_read", result)
            .map(|done| done.rows_affected())
    }

    async fn mark_all_read(&self, owner: &OwnerId) -> Result<(), HistoryError> {
        let result = sqlx::query(MARK_ALL_READ)
            .bind(owner.as_str())
            .execute(&self.pool)
            .await;
        self.settle("mark_all_read", result).map(drop)
    }

    async fn delete(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        let result = sqlx::query(DELETE)
            .bind(owner.as_str())
            .bind(id.as_uuid())
            .execute(&self.pool)
            .await;
        self.settle("delete", result)
            .map(|done| done.rows_affected())
    }

    async fn delete_expired(&self, before: SystemTime, limit: u32) -> Result<u64, HistoryError> {
        let result = sqlx::query(SWEEP)
            .bind(micros(before))
            .bind(i64::from(limit))
            .execute(&self.pool)
            .await;
        self.settle("delete_expired", result)
            .map(|done| done.rows_affected())
    }
}

/// One outcome per notification of the batch: expired, or refused as data, or stored when its pair
/// was inserted (the first time it occurs), or a duplicate.
fn outcomes(batch: &[Notification], live: &[bool], inserted: &Inserted) -> Vec<StoreOutcome> {
    let mut remaining: HashSet<(&str, Uuid)> = inserted
        .pairs
        .iter()
        .map(|(owner, id)| (owner.as_str(), *id))
        .collect();
    let mut position = 0_usize;
    let mut outcomes = Vec::with_capacity(batch.len());
    for (notification, live) in batch.iter().zip(live) {
        if !live {
            outcomes.push(StoreOutcome::Expired);
            continue;
        }
        let pair = (notification.owner.as_str(), notification.id.as_uuid());
        outcomes.push(if inserted.rejected.contains(&position) {
            StoreOutcome::Rejected
        } else if remaining.remove(&pair) {
            StoreOutcome::Stored
        } else {
            StoreOutcome::Duplicate
        });
        position = position.saturating_add(1);
    }
    outcomes
}

/// A row of the list as a stored notification, `None` when a column holds a value that the domain
/// refuses.
fn stored(owner: &OwnerId, row: &PgRow) -> Option<StoredNotification> {
    Some(StoredNotification {
        cursor: HistoryCursor::new(row.try_get("seq").ok()?).ok()?,
        notification: Notification {
            id: NotificationId::new(row.try_get("id").ok()?),
            owner: owner.clone(),
            type_code: TypeCode::new(row.try_get("type").ok()?).ok()?,
            occurred_at: OccurredAt::parse(row.try_get("occurred_at").ok()?).ok()?,
            parameters: parameters_of(row)?,
            read: row.try_get("is_read").ok()?,
        },
    })
}

/// The parameters of a row of the list, from its three arrays.
fn parameters_of(row: &PgRow) -> Option<Parameters> {
    let names: Vec<String> = row.try_get("names").ok()?;
    let kinds: Vec<String> = row.try_get("kinds").ok()?;
    let texts: Vec<String> = row.try_get("texts").ok()?;
    let mut members = BTreeMap::new();
    for ((name, kind), text) in names.into_iter().zip(kinds).zip(texts) {
        members.insert(name, parameter(&kind, text)?);
    }
    Parameters::new(members).ok()
}

/// A parameter of the kind `jsonb_typeof` names and the text the statement gave.
fn parameter(kind: &str, text: String) -> Option<ParameterValue> {
    match kind {
        "string" => ParameterValue::text(text).ok(),
        "number" => ParameterValue::number(text).ok(),
        "boolean" => Some(ParameterValue::flag(text == "true")),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
