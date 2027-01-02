-- 纯 L0 内核初始化架构（yanshi.v1，精简单库基线版）。
-- 所有 protobuf 载荷均采用 yanshi.v1 协议编码；不包含模型代理、计费、语音、沙箱、在场、通知、合规或分片表。

-- ============================================================================
-- 1. 会话索引、事件日志与投影快照
-- ============================================================================

CREATE TABLE sessions (
    session_id       text        PRIMARY KEY,
    business_line    text        NOT NULL,
    end_user         text        NOT NULL,
    target_id        text        NOT NULL,
    created_at       timestamptz NOT NULL,
    last_input_at    timestamptz NOT NULL,
    closed_at        timestamptz,
    delete_at        timestamptz,
    next_due         timestamptz,
    hidden_from_list boolean     NOT NULL DEFAULT false
);
CREATE INDEX sessions_user ON sessions (business_line, end_user, last_input_at DESC, session_id DESC);
CREATE INDEX sessions_line ON sessions (business_line, last_input_at DESC, session_id DESC);
CREATE INDEX sessions_idle ON sessions (business_line, last_input_at) WHERE closed_at IS NULL;
CREATE INDEX sessions_closed ON sessions (business_line, closed_at) WHERE closed_at IS NOT NULL;
CREATE INDEX sessions_target_idle ON sessions (business_line, target_id, last_input_at) WHERE closed_at IS NULL;
CREATE INDEX sessions_target_closed ON sessions (business_line, target_id, closed_at) WHERE closed_at IS NOT NULL;
CREATE INDEX sessions_delete_at ON sessions (delete_at, business_line, session_id) WHERE delete_at IS NOT NULL;
CREATE INDEX sessions_stable_order ON sessions (business_line, end_user, session_id COLLATE "C");

-- Session Event 日志。data 为 protobuf 编码的 yanshi.v1.Event。
CREATE TABLE events (
    session_id     text        NOT NULL,
    seq            bigint      NOT NULL,
    data           bytea       NOT NULL,
    xid            xid8        NOT NULL DEFAULT pg_current_xact_id(),
    created_at     timestamptz NOT NULL DEFAULT now(),
    schema_version smallint    NOT NULL DEFAULT 1,
    PRIMARY KEY (session_id, seq)
);

-- Session 投影快照：加速加载的缓存，不是事实源；随 Session 删除。
CREATE TABLE session_snapshots (
    session_id text        PRIMARY KEY,
    seq        bigint      NOT NULL,
    data       bytea       NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- ============================================================================
-- 2. 生命周期、删除墓碑与会话屏障
-- ============================================================================

CREATE TABLE deletion_requests (
    request_id    text        PRIMARY KEY,
    business_line text        NOT NULL,
    created_at    timestamptz NOT NULL
);

CREATE TABLE session_tombstones (
    session_id    text        PRIMARY KEY,
    business_line text        NOT NULL,
    reason        text        NOT NULL,
    request_id    text,
    requested_at  timestamptz NOT NULL,
    completed_at  timestamptz
);
CREATE INDEX session_tombstones_request ON session_tombstones (request_id) WHERE request_id IS NOT NULL;
CREATE INDEX session_tombstones_pending ON session_tombstones (session_id) WHERE completed_at IS NULL;

CREATE TABLE end_user_tombstones (
    business_line text        NOT NULL,
    end_user      text        NOT NULL,
    request_id    text        NOT NULL,
    requested_at  timestamptz NOT NULL,
    sealed        boolean     NOT NULL DEFAULT false,
    session_ids   text[]      NOT NULL DEFAULT '{}',
    revision      bigint      NOT NULL DEFAULT 0,
    completed_at  timestamptz,
    expires_at    timestamptz,
    PRIMARY KEY (end_user, business_line)
);
CREATE INDEX end_user_tombstones_pending ON end_user_tombstones (business_line, end_user)
    WHERE sealed AND completed_at IS NULL;
CREATE INDEX end_user_tombstones_expiry ON end_user_tombstones (expires_at)
    WHERE completed_at IS NOT NULL;

CREATE TABLE session_creation_replays (
    session_id text PRIMARY KEY
);

-- 会话锁与墓碑表使用同一命名空间，用表 OID 隔离同库的不同 schema。
CREATE FUNCTION yanshi_lock_session(digest text) RETURNS void
LANGUAGE sql VOLATILE STRICT AS $$
    SELECT pg_advisory_xact_lock(hashtextextended(
        'session_tombstones'::regclass::oid::text || ':session:' || digest, 443447))
$$;

CREATE FUNCTION lock_session_deletion() RETURNS trigger LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM yanshi_lock_session(encode(sha256(convert_to(NEW.session_id, 'UTF8')), 'hex'));
    RETURN NEW;
END
$$;

CREATE FUNCTION yanshi_session_deleted(sid text) RETURNS boolean LANGUAGE plpgsql VOLATILE STRICT AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'session append requires read committed isolation';
    END IF;
    PERFORM yanshi_lock_session(encode(sha256(convert_to(sid, 'UTF8')), 'hex'));
    RETURN EXISTS (SELECT FROM session_tombstones WHERE session_id = sid);
END
$$;

DO $guard$
BEGIN
    EXECUTE format('ALTER FUNCTION %I.yanshi_lock_session(text) SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
    EXECUTE format('ALTER FUNCTION %I.lock_session_deletion() SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
    EXECUTE format('ALTER FUNCTION %I.yanshi_session_deleted(text) SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
END
$guard$;

CREATE TRIGGER session_deletion_lock BEFORE INSERT ON session_tombstones
    FOR EACH ROW EXECUTE FUNCTION lock_session_deletion();

-- ============================================================================
-- 3. 工作队列与事件唤醒通知
-- ============================================================================

CREATE SEQUENCE work_seq;
CREATE TABLE work_items (
    session_id    text        PRIMARY KEY,
    leased        boolean     NOT NULL DEFAULT false,
    holder        text,
    token         bigint,
    lease_expires timestamptz,
    dirty         boolean     NOT NULL DEFAULT false,
    parked_until  timestamptz,
    ord           bigint      NOT NULL,
    business_line text        NOT NULL DEFAULT '',
    priority      smallint    NOT NULL DEFAULT 2,
    ready_at      timestamptz NOT NULL DEFAULT now()
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

CREATE TABLE work_dues (
    session_id    text        PRIMARY KEY,
    business_line text        NOT NULL,
    priority      smallint    NOT NULL,
    ord           bigint      NOT NULL,
    due_at        timestamptz NOT NULL
);
CREATE INDEX work_dues_due ON work_dues (due_at, session_id) INCLUDE (ord);

CREATE TABLE janitor_items (LIKE work_items INCLUDING ALL)
    WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

ALTER TABLE work_items
    ADD COLUMN wake_seq bigint CHECK (wake_seq > 0),
    ADD COLUMN admission_user bytea CHECK (octet_length(admission_user) = 32);

CREATE INDEX work_items_ready ON work_items (priority DESC, ord)
    WHERE NOT leased AND parked_until IS NULL;
CREATE INDEX work_items_parked ON work_items (parked_until, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NOT NULL;
CREATE INDEX work_items_leased ON work_items (lease_expires, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE leased;
CREATE INDEX work_items_admission ON work_items (
    business_line, priority,
    (CASE WHEN leased THEN lease_expires ELSE coalesce(parked_until, '-infinity'::timestamptz) END)
);
CREATE INDEX work_items_admission_user ON work_items (admission_user, priority, business_line)
    WHERE admission_user IS NOT NULL;

CREATE INDEX janitor_items_ready ON janitor_items (priority DESC, ord)
    WHERE NOT leased AND parked_until IS NULL;
CREATE INDEX janitor_items_parked ON janitor_items (parked_until, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NOT NULL;
CREATE INDEX janitor_items_leased ON janitor_items (lease_expires, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE leased;

CREATE TABLE event_notifications (
    id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    enqueued_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    channel     text        NOT NULL CHECK (octet_length(channel) BETWEEN 1 AND 63),
    payload     text        NOT NULL CHECK (octet_length(payload) < 7900)
) WITH (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);

-- ============================================================================
-- 4. 节点目录与投递收件箱
-- ============================================================================

CREATE TABLE nodes (
    node_id       text        NOT NULL,
    business_line text        NOT NULL,
    end_user      text        NOT NULL,
    label         text        NOT NULL,
    kind          text        NOT NULL,
    host_app      text        NOT NULL,
    capabilities  bytea       NOT NULL,
    online        boolean     NOT NULL,
    last_seen     timestamptz NOT NULL,
    gen           bigint      NOT NULL,
    PRIMARY KEY (end_user, node_id),
    UNIQUE (business_line, end_user, label)
);

CREATE SEQUENCE inbox_seq;
CREATE TABLE inbox (
    node_id         text     NOT NULL,
    call_id         text     NOT NULL,
    data            bytea    NOT NULL,
    ord             bigint   NOT NULL,
    session_id      text,
    end_user        text     NOT NULL,
    payload_version smallint NOT NULL DEFAULT 0,
    PRIMARY KEY (end_user, node_id, call_id)
);
CREATE INDEX inbox_session ON inbox (session_id);
CREATE INDEX inbox_node ON inbox (node_id);

CREATE TABLE inbox_versions (
    node_id  text   NOT NULL,
    version  bigint NOT NULL,
    end_user text   NOT NULL,
    PRIMARY KEY (end_user, node_id)
);
CREATE INDEX inbox_versions_node ON inbox_versions (node_id);

-- ============================================================================
-- 5. 工件元数据
-- ============================================================================

CREATE TABLE artifacts (
    id                 text        PRIMARY KEY,
    session_id         text        NOT NULL,
    name               text        NOT NULL,
    mime_type          text        NOT NULL,
    size               bigint      NOT NULL,
    sha256             text        NOT NULL,
    created_at         timestamptz NOT NULL,
    blocked_at         timestamptz,
    purge_state        text        NOT NULL DEFAULT 'active',
    source_session_id  text        NOT NULL DEFAULT '',
    source_artifact_id text        NOT NULL DEFAULT '',
    source_effect_id   text        NOT NULL DEFAULT ''
);
CREATE INDEX artifacts_session ON artifacts (session_id, created_at);

-- ============================================================================
-- 6. Outbox 事件流
-- ============================================================================

CREATE TABLE outbox (
    id                  bigserial PRIMARY KEY,
    xid                 xid8      NOT NULL DEFAULT pg_current_xact_id(),
    envelope_id         text      NOT NULL UNIQUE,
    business_line       text      NOT NULL,
    session_id          text      NOT NULL,
    seq                 bigint,
    kind                text      NOT NULL,
    end_user            text,
    exec_id             text,
    target_id           text,
    target_version      text,
    reason              text,
    deletion_request_id text,
    proposal_id         text,
    effect_id           text,
    UNIQUE (session_id, seq, kind),
    CHECK (
        (kind = 'session_deleted' AND reason IS NOT NULL AND seq IS NULL AND end_user IS NULL
         AND exec_id IS NULL AND target_id IS NULL AND target_version IS NULL
         AND proposal_id IS NULL AND effect_id IS NULL)
        OR (kind IN ('execution_completed', 'execution_failed', 'session_closed')
            AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND reason IS NULL AND deletion_request_id IS NULL
            AND proposal_id IS NULL AND effect_id IS NULL)
        OR (kind IN ('approval_requested', 'effect_unknown', 'effect_reconciled',
                     'effect_reconciled_after_close', 'interaction_pending')
            AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND effect_id IS NOT NULL AND reason IS NULL AND deletion_request_id IS NULL
            AND proposal_id IS NULL)
        OR (kind = 'output_delivered' AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND exec_id IS NOT NULL AND proposal_id IS NOT NULL AND effect_id IS NOT NULL
            AND reason IS NULL AND deletion_request_id IS NULL)
        OR (kind = 'output_blocked' AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND exec_id IS NOT NULL AND reason IS NOT NULL
            AND deletion_request_id IS NULL)
    )
);
CREATE INDEX outbox_business_line_order ON outbox (business_line, id);
CREATE INDEX outbox_stream_order ON outbox (business_line, xid, id);
CREATE INDEX outbox_retention_order ON outbox (xid, id) INCLUDE (session_id);
CREATE INDEX outbox_session_xid ON outbox (session_id, xid, seq) WHERE seq IS NOT NULL;

CREATE TABLE outbox_stream (
    singleton    boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    stream_epoch text    NOT NULL DEFAULT gen_random_uuid()::text,
    cursor_key   text    NOT NULL DEFAULT gen_random_uuid()::text,
    floor        xid8    NOT NULL DEFAULT '0',
    prune_target xid8    NOT NULL DEFAULT '0'
);
INSERT INTO outbox_stream (singleton) VALUES (true);

CREATE TABLE outbox_checkpoints (
    safe_xmin   xid8        PRIMARY KEY,
    observed_at timestamptz NOT NULL
);
CREATE INDEX outbox_checkpoints_observed ON outbox_checkpoints (observed_at);

-- ============================================================================
-- 7. 执行回执、输入接收、副作用账本与交互索引
-- ============================================================================

CREATE TABLE proposal_receipts (
    session_id      text        NOT NULL,
    proposal_id     text        NOT NULL,
    proposal_digest text        NOT NULL,
    accepted_seq    bigint      NOT NULL,
    result_json     jsonb       NOT NULL,
    created_at      timestamptz NOT NULL,
    PRIMARY KEY (session_id, proposal_id)
);

CREATE TABLE input_acceptances (
    session_id      text        NOT NULL,
    input_id        text        NOT NULL,
    accepted_seq    bigint      NOT NULL,
    event_id        text        NOT NULL,
    exec_id         text        NOT NULL,
    kind            text        NOT NULL,
    causal_root_seq bigint      NOT NULL,
    created_at      timestamptz NOT NULL,
    PRIMARY KEY (session_id, input_id, accepted_seq)
);

CREATE TABLE input_acceptance_state (
    session_id          text        PRIMARY KEY,
    indexed_through_seq bigint      NOT NULL,
    current_exec_id     text        NOT NULL DEFAULT '',
    current_exec_seq    bigint      NOT NULL DEFAULT 0,
    updated_at          timestamptz NOT NULL
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

CREATE TABLE effects (
    session_id                 text        NOT NULL,
    effect_id                  text        NOT NULL,
    exec_id                    text        NOT NULL,
    adapter_id                 text        NOT NULL,
    capability_id              text        NOT NULL,
    capability_version         text        NOT NULL,
    idempotency_mode           smallint    NOT NULL,
    idempotency_window_seconds bigint      NOT NULL,
    reconcile_mode             smallint    NOT NULL,
    cancel_mode                smallint    NOT NULL,
    dispatch_stage             text        NOT NULL,
    outcome_knowledge          text        NOT NULL,
    cancel_disposition         text        NOT NULL,
    params_sha256              text        NOT NULL,
    projection_sha256          text        NOT NULL,
    approval_proof_id          text        NOT NULL,
    approval_consumed          boolean     NOT NULL,
    delivery_no                bigint      NOT NULL,
    dispatch_epoch             bigint      NOT NULL,
    recipient                  text        NOT NULL,
    resource                   text        NOT NULL,
    compensation_of            text        NOT NULL,
    next_reconcile_at          timestamptz,
    reconcile_until            timestamptz NOT NULL,
    reconcile_claim            bigint      NOT NULL,
    last_retry_claim           bigint      NOT NULL,
    reconcile_lease_until      timestamptz,
    accepts_late_evidence      boolean     NOT NULL,
    dispatched_at              timestamptz,
    updated_at                 timestamptz NOT NULL,
    created_at                 timestamptz NOT NULL,
    proposal_id                text        NOT NULL DEFAULT '',
    params_json                bytea,
    safety_projection_proto    bytea,
    approval_proof_token       text        NOT NULL DEFAULT '',
    approval_approver          text        NOT NULL DEFAULT '',
    approval_revocation_epoch  bigint      NOT NULL DEFAULT 0,
    target_effect_id           text        NOT NULL DEFAULT '',
    authorization_epoch        bigint      NOT NULL DEFAULT 1,
    execution_proof_id         text        NOT NULL DEFAULT '',
    execution_proof_expires_at timestamptz,
    consumed_delivery_no       bigint      NOT NULL DEFAULT 0,
    prepared_command           bytea,
    display_manifest_jcs       bytea,
    resource_version           text        NOT NULL DEFAULT '',
    PRIMARY KEY (session_id, effect_id)
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
CREATE INDEX effects_due_reconcile ON effects (next_reconcile_at, session_id COLLATE "C", effect_id COLLATE "C")
    WHERE next_reconcile_at IS NOT NULL AND dispatch_stage = 'dispatch_started';
CREATE INDEX effects_unknown ON effects (session_id)
    WHERE dispatch_stage = 'dispatch_started' AND outcome_knowledge = 'unknown';

CREATE TABLE effect_receipts (
    session_id          text        NOT NULL,
    effect_id           text        NOT NULL,
    receiver_receipt_id text        NOT NULL,
    dispatch_epoch      bigint      NOT NULL,
    outcome_knowledge   text        NOT NULL,
    cancel_disposition  text        NOT NULL,
    evidence_ref        text        NOT NULL,
    metadata_sha256     text        NOT NULL DEFAULT ''
        CHECK (metadata_sha256 IN ('unknown', '') OR metadata_sha256 ~ '^[0-9a-f]{64}$'),
    created_at          timestamptz NOT NULL,
    PRIMARY KEY (session_id, effect_id, receiver_receipt_id),
    FOREIGN KEY (session_id, effect_id) REFERENCES effects (session_id, effect_id) ON DELETE CASCADE
);

CREATE TABLE interactions (
    session_id            text          NOT NULL,
    interaction_id        bytea         NOT NULL,
    interaction_id_hash   bytea         GENERATED ALWAYS AS (sha256(interaction_id)) STORED,
    exec_id               bytea         NOT NULL,
    kind                  bytea         NOT NULL,
    version               numeric(20,0) NOT NULL CHECK (version >= 0),
    responder_scope       bytea[]       NOT NULL,
    deadline              timestamptz,
    deadline_ns_remainder smallint      NOT NULL DEFAULT 0,
    consumed              boolean       NOT NULL DEFAULT false,
    response_digest       bytea         NOT NULL DEFAULT ''::bytea,
    source_exec_id        bytea         NOT NULL,
    source_exec_id_hash   bytea         GENERATED ALWAYS AS (sha256(source_exec_id)) STORED,
    opened_seq            bigint        NOT NULL,
    response_id           bytea         NOT NULL DEFAULT ''::bytea,
    responded_seq         bigint        NOT NULL DEFAULT 0,
    invalidated_seq       bigint        NOT NULL DEFAULT 0,
    PRIMARY KEY (session_id, interaction_id_hash)
);
CREATE INDEX interactions_by_exec ON interactions (session_id, source_exec_id_hash)
    WHERE NOT consumed AND invalidated_seq = 0;

CREATE TABLE interaction_index_state (
    session_id          text   NOT NULL,
    indexed_through_seq bigint NOT NULL,
    PRIMARY KEY (session_id)
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

CREATE TABLE interaction_executions (
    session_id     text  NOT NULL,
    exec_id        bytea NOT NULL,
    exec_id_hash   bytea GENERATED ALWAYS AS (sha256(exec_id)) STORED,
    source_exec_id bytea NOT NULL,
    PRIMARY KEY (session_id, exec_id_hash)
);
