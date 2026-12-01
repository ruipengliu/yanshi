-- Protobuf 字符串允许 U+0000，派生表无损保存历史的键与关联字段。
-- B-tree 键只存定长摘要，原始字节留在表中供查询和更新核对。
CREATE TABLE interactions (
    session_id bytea NOT NULL,
    session_id_hash bytea GENERATED ALWAYS AS (sha256(session_id)) STORED,
    interaction_id bytea NOT NULL,
    interaction_id_hash bytea GENERATED ALWAYS AS (sha256(interaction_id)) STORED,
    exec_id bytea NOT NULL,
    kind bytea NOT NULL,
    version numeric(20,0) NOT NULL CHECK (version >= 0),
    responder_scope bytea[] NOT NULL,
    deadline timestamptz,
    -- PostgreSQL 时间戳精度为微秒，保留截止判定需要的剩余纳秒。
    deadline_ns_remainder smallint NOT NULL DEFAULT 0,
    consumed boolean NOT NULL DEFAULT false,
    response_digest bytea NOT NULL DEFAULT ''::bytea,
    source_run_id bytea NOT NULL,
    source_run_id_hash bytea GENERATED ALWAYS AS (sha256(source_run_id)) STORED,
    opened_seq bigint NOT NULL,
    response_id bytea NOT NULL DEFAULT ''::bytea,
    responded_seq bigint NOT NULL DEFAULT 0,
    invalidated_seq bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (session_id_hash, interaction_id_hash)
);

CREATE INDEX interactions_by_run ON interactions (session_id_hash, source_run_id_hash)
    WHERE NOT consumed AND invalidated_seq = 0;

CREATE TABLE interaction_index_state (
    session_id bytea NOT NULL,
    session_id_hash bytea GENERATED ALWAYS AS (sha256(session_id)) STORED,
    indexed_through_seq bigint NOT NULL,
    PRIMARY KEY (session_id_hash)
);

-- 回填可逐页继续。保留首次执行与来源 Run 的绑定，后续开启事件据此关联 Redo。
CREATE TABLE interaction_executions (
    session_id bytea NOT NULL,
    session_id_hash bytea GENERATED ALWAYS AS (sha256(session_id)) STORED,
    exec_id bytea NOT NULL,
    exec_id_hash bytea GENERATED ALWAYS AS (sha256(exec_id)) STORED,
    source_run_id bytea NOT NULL,
    PRIMARY KEY (session_id_hash, exec_id_hash)
);

ALTER TABLE outbox DROP CONSTRAINT outbox_check,
    ADD CONSTRAINT outbox_check CHECK (
        (kind = 'session_deleted' AND reason IS NOT NULL AND seq IS NULL AND end_user IS NULL
         AND run_id IS NULL AND call_id IS NULL AND agent IS NULL AND agent_version IS NULL)
        OR (kind IN ('run_completed', 'run_failed', 'question', 'approval_requested',
                     'background_settled', 'session_closed', 'effect_unknown', 'effect_reconciled',
                     'effect_reconciled_after_close', 'interaction_pending') AND seq IS NOT NULL AND seq > 0
            AND end_user IS NOT NULL AND reason IS NULL AND deletion_request_id IS NULL)
    ) NOT VALID;
