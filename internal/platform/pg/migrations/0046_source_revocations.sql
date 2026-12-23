CREATE TABLE source_revocations (
    end_user text NOT NULL,
    business_line text NOT NULL,
    source_kind text NOT NULL,
    source_id text NOT NULL,
    session_id text NOT NULL DEFAULT '',
    min_valid_epoch bigint NOT NULL,
    revoked_at timestamptz NOT NULL,
    reason text NOT NULL DEFAULT '',
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (end_user, business_line, source_kind, source_id)
);
CREATE INDEX source_revocations_session ON source_revocations (end_user, session_id) WHERE session_id <> '';
