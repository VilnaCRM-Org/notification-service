//! The statements of the store, public so that the integration tests can explain them.

/// Inserts a batch in the order of its ordinal, so that `seq` follows the batch, and answers the
/// owner and id of every row it made. A pair that exists, a tombstone included, is skipped.
pub const STORE: &str = "INSERT INTO notifications (owner_id, id, type, occurred_at, parameters, read_at) \
    SELECT item.owner_id, item.id, item.type, \
    TIMESTAMPTZ 'epoch' + item.micros * INTERVAL '1 microsecond', \
    item.parameters::jsonb, CASE WHEN item.is_read THEN now() END \
    FROM UNNEST($1::text[], $2::uuid[], $3::text[], $4::bigint[], $5::text[], $6::boolean[]) \
    WITH ORDINALITY AS item(owner_id, id, type, micros, parameters, is_read, ordinal) \
    ORDER BY item.ordinal \
    ON CONFLICT (owner_id, id) DO NOTHING \
    RETURNING owner_id, id";

/// One page of an owner, newest first, below a cursor.
///
/// `$2` is the cursor, the largest `i64` for the first page. The parameters of a row come as three arrays in the order of their names: the names, the
/// kinds that `jsonb_typeof` gives and the texts, a string without its quotes.
pub const LIST: &str = "SELECT notification.seq, notification.id, notification.type, \
    to_char(notification.occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS occurred_at, \
    (notification.read_at IS NOT NULL) AS is_read, parameter.names, parameter.kinds, parameter.texts \
    FROM notifications AS notification \
    CROSS JOIN LATERAL (SELECT \
    COALESCE(array_agg(entry.key ORDER BY entry.key), ARRAY[]::text[]) AS names, \
    COALESCE(array_agg(jsonb_typeof(entry.value) ORDER BY entry.key), ARRAY[]::text[]) AS kinds, \
    COALESCE(array_agg(CASE WHEN jsonb_typeof(entry.value) = 'string' THEN entry.value #>> '{}' \
    ELSE entry.value::text END ORDER BY entry.key), ARRAY[]::text[]) AS texts \
    FROM jsonb_each(notification.parameters) AS entry) AS parameter \
    WHERE notification.owner_id = $1 AND notification.deleted_at IS NULL AND notification.seq < $2 \
    ORDER BY notification.seq DESC LIMIT $3";

/// The exact unread count of an owner (`$1`).
pub const UNREAD_COUNT: &str = "SELECT COUNT(*) FROM notifications \
    WHERE owner_id = $1 AND read_at IS NULL AND deleted_at IS NULL";

/// Marks one notification (`$1` owner, `$2` id) read and keeps the first read time.
pub const MARK_READ: &str = "UPDATE notifications SET read_at = COALESCE(read_at, now()) \
    WHERE owner_id = $1 AND id = $2 AND deleted_at IS NULL";

/// Marks every unread notification of an owner (`$1`) read.
pub const MARK_ALL_READ: &str = "UPDATE notifications SET read_at = now() \
    WHERE owner_id = $1 AND read_at IS NULL AND deleted_at IS NULL";

/// Turns one notification (`$1` owner, `$2` id) into a tombstone.
pub const DELETE: &str = "UPDATE notifications SET deleted_at = now(), parameters = '{}'::jsonb \
    WHERE owner_id = $1 AND id = $2 AND deleted_at IS NULL";

/// Removes at most `$2` rows, tombstones included, that occurred before `$1` microseconds since
/// the epoch, oldest first, through the index of `occurred_at`.
pub const SWEEP: &str = "DELETE FROM notifications WHERE seq IN (SELECT seq FROM notifications \
    WHERE occurred_at < TIMESTAMPTZ 'epoch' + $1::bigint * INTERVAL '1 microsecond' \
    ORDER BY occurred_at LIMIT $2)";
