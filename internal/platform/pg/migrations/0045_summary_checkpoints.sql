CREATE TABLE summary_checkpoints (
    session_id text NOT NULL,
    summary_id text NOT NULL,
    exec_id text NOT NULL DEFAULT '',
    biz_version text NOT NULL,
    strategy_version text NOT NULL,
    from_seq bigint NOT NULL,
    through_seq bigint NOT NULL,
    summary_ref text NOT NULL,
    source_deps_json jsonb NOT NULL,
    parent_summary_ids text[] NOT NULL,
    invalidated_at timestamptz,
    invalidation_reason text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL,
    PRIMARY KEY (session_id, summary_id)
);

CREATE TABLE summary_dependencies (
    session_id text NOT NULL,
    summary_id text NOT NULL,
    dep_kind text NOT NULL,
    dep_id text NOT NULL,
    dep_epoch bigint NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (session_id, summary_id, dep_kind, dep_id)
);

CREATE INDEX summary_dependencies_reverse ON summary_dependencies (session_id, dep_kind, dep_id, summary_id);

ALTER TABLE artifacts
    ADD COLUMN IF NOT EXISTS blocked_at timestamptz,
    ADD COLUMN IF NOT EXISTS purge_state text NOT NULL DEFAULT 'active';
