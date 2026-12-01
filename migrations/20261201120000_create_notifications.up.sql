-- The notification history: one row per notification of one owner (decisions D5 to D10 and D14 of
-- specs/17-notification-history/architecture.md).
--
-- `seq` orders the history of every owner, newest first, and is the page cursor. A deleted
-- notification stays as a tombstone (`deleted_at` set, no parameters) until it expires, so that a
-- replayed event does not bring it back.
CREATE TABLE notifications (
    seq BIGINT GENERATED ALWAYS AS IDENTITY,
    owner_id TEXT NOT NULL,
    id UUID NOT NULL,
    type TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    parameters JSONB NOT NULL DEFAULT '{}'::jsonb,
    read_at TIMESTAMPTZ,
    deleted_at TIMESTAMPTZ,
    CONSTRAINT notifications_pkey PRIMARY KEY (owner_id, id),
    CONSTRAINT notifications_seq_key UNIQUE (seq),
    CONSTRAINT notifications_owner_id_check
        CHECK (char_length(owner_id) BETWEEN 1 AND 128),
    CONSTRAINT notifications_type_check
        CHECK (char_length(type) BETWEEN 1 AND 128),
    -- 4096 bytes of compact JSON; the text form of jsonb has a space after each separator.
    CONSTRAINT notifications_parameters_check
        CHECK (jsonb_typeof(parameters) = 'object' AND octet_length(parameters::text) <= 8192),
    CONSTRAINT notifications_tombstone_check
        CHECK (deleted_at IS NULL OR parameters = '{}'::jsonb)
);

-- The list of one owner, newest first, and its pages by cursor.
CREATE INDEX notifications_owner_seq_idx ON notifications (owner_id, seq DESC);

-- The exact unread count of one owner.
CREATE INDEX notifications_owner_unread_idx ON notifications (owner_id)
    WHERE read_at IS NULL AND deleted_at IS NULL;

-- The retention sweep.
CREATE INDEX notifications_occurred_at_idx ON notifications (occurred_at);
