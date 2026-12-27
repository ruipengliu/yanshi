-- 纯 L0 内核初始化架构（yanshi.v2，基线合并版）。
-- 所有 protobuf 载荷均采用 yanshi.v2 协议编码；本文件不包含向量扩展或领域记忆表。

-- ============================================================================
-- 1. 分片身份
-- ============================================================================

-- 每个物理分片库各一行；instance_id 随备库复制保持不变，不以机器或连接地址作为身份。
CREATE TABLE IF NOT EXISTS public.shard_identity (
    singleton   boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    instance_id uuid    NOT NULL,
    shard_id    integer NOT NULL CHECK (shard_id >= 0)
);

-- ============================================================================
-- 2. 会话索引、事件日志与投影快照
-- ============================================================================

-- Session 索引：日志的投影，可由日志重建。
-- next_due 仅缓存定时的最早到期时间，日志仍是事实源。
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

-- Session Event 日志。data 为 protobuf 编码的 yanshi.v2.Event。
-- schema_version 默认为 1，纯 yanshi.v2 写入显式标记为 2；读取遇到非 2 行时 fail-closed。
CREATE TABLE events (
    session_id     text        NOT NULL,
    seq            bigint      NOT NULL,
    data           bytea       NOT NULL,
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
-- 3. 生命周期、删除与跨业务线授权
-- ============================================================================

-- 删除请求记录：不含 EndUser，进度由 session_tombstones 汇总。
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

CREATE TABLE end_user_tiers (
    business_line text        NOT NULL,
    end_user      text        NOT NULL,
    tier          text        NOT NULL,
    updated_at    timestamptz NOT NULL,
    PRIMARY KEY (business_line, end_user)
);

CREATE TABLE end_user_consents (
    business_line text        NOT NULL,
    end_user      text        NOT NULL,
    kind          text        NOT NULL,
    granted_at    timestamptz NOT NULL,
    PRIMARY KEY (business_line, end_user, kind)
);

CREATE TABLE source_revocations (
    end_user        text        NOT NULL,
    business_line   text        NOT NULL,
    source_kind     text        NOT NULL,
    source_id       text        NOT NULL,
    session_id      text        NOT NULL DEFAULT '',
    min_valid_epoch bigint      NOT NULL,
    revoked_at      timestamptz NOT NULL,
    reason          text        NOT NULL DEFAULT '',
    updated_at      timestamptz NOT NULL,
    PRIMARY KEY (end_user, business_line, source_kind, source_id)
);
CREATE INDEX source_revocations_session ON source_revocations (end_user, session_id) WHERE session_id <> '';

-- 领域中立跨业务线授权：按 EndUser 分片，L0 不解读 scope 业务语义。
CREATE TABLE data_grants (
    id         text        PRIMARY KEY,
    end_user   text        NOT NULL,
    from_line  text        NOT NULL,
    to_line    text        NOT NULL,
    scopes     text[]      NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz,
    revoked_at timestamptz
);
CREATE INDEX data_grants_reader ON data_grants (end_user, to_line);
CREATE INDEX data_grants_owner ON data_grants (end_user, from_line);

-- ============================================================================
-- 4. 工作队列
-- ============================================================================

-- 按 Session 发放租约的工作队列。work_seq 必须保持 CACHE 1，确保跨连接单调递增。
-- priority：Background 0、Resumed 1、Interactive 2（默认交互优先级）。
-- ready_at 记录工作变为可认领的时刻，用于计算排队等待时长。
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

-- 远期停放不参与认领扫描；ord 保留 Park 后的同优先级顺序。
CREATE TABLE work_dues (
    session_id    text        PRIMARY KEY,
    business_line text        NOT NULL,
    priority      smallint    NOT NULL,
    ord           bigint      NOT NULL,
    due_at        timestamptz NOT NULL
);
CREATE INDEX work_dues_due ON work_dues (due_at, session_id) INCLUDE (ord);

-- 沙箱队列与 Janitor 队列：在向 work_items 追加 wake_seq/admission_user 之前复制基础列。
CREATE TABLE sandbox_items (LIKE work_items INCLUDING ALL)
    WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

CREATE TABLE janitor_items (LIKE work_items INCLUDING ALL)
    WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

-- wake_seq 与 admission_user 仅属于会话主队列 work_items。
ALTER TABLE work_items
    ADD COLUMN wake_seq bigint CHECK (wake_seq > 0),
    ADD COLUMN admission_user bytea CHECK (octet_length(admission_user) = 32);

CREATE INDEX work_items_ready ON work_items (priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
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

CREATE INDEX sandbox_items_ready ON sandbox_items (priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NULL;
CREATE INDEX sandbox_items_parked ON sandbox_items (parked_until, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NOT NULL;
CREATE INDEX sandbox_items_leased ON sandbox_items (lease_expires, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE leased;

CREATE INDEX janitor_items_ready ON janitor_items (priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NULL;
CREATE INDEX janitor_items_parked ON janitor_items (parked_until, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NOT NULL;
CREATE INDEX janitor_items_leased ON janitor_items (lease_expires, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE leased;

-- ============================================================================
-- 5. 沙箱
-- ============================================================================

-- 沙箱控制器共享的 call_id 去重账本。result 为 protobuf 编码的 yanshi.v2.InvokeResult。
CREATE TABLE sandbox_ledger (
    call_id                text        NOT NULL,
    state                  smallint    NOT NULL,
    result                 bytea,
    session_id             text        NOT NULL,
    updated_at             timestamptz NOT NULL DEFAULT now(),
    effect_id              text        NOT NULL DEFAULT '',
    dispatch_epoch         bigint      NOT NULL DEFAULT 0,
    delivery_no            bigint      NOT NULL DEFAULT 0,
    execution_jti          text        NOT NULL DEFAULT '',
    approval_jti           text        NOT NULL DEFAULT '',
    command_binding_sha256 text        NOT NULL DEFAULT '',
    first_started_at       timestamptz,
    PRIMARY KEY (session_id, call_id)
);
CREATE INDEX sandbox_ledger_updated ON sandbox_ledger (updated_at);

-- 沙箱最近活跃时间，用于空闲回收。
CREATE TABLE sandbox_activity (
    sandbox_id  text        PRIMARY KEY,
    last_active timestamptz NOT NULL
);

-- ============================================================================
-- 6. 节点目录与投递收件箱
-- ============================================================================

-- Node 目录。capabilities 为 protobuf 编码的 yanshi.v2.CapabilitySet。
-- Node ID 仅在 EndUser 内唯一，业务线属于 Scope 授权条件。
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

-- Node Inbox。data 为 protobuf 编码的 yanshi.v2.Invoke。inbox_seq 保持 CACHE 1。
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
-- 7. 在场与推送设备
-- ============================================================================

-- 在场：哪些设备正在查看某个 Session。易失、带有效期，由 Janitor 按 Session 删除。
CREATE TABLE presence (
    session_id   text        NOT NULL,
    conn_id      text        NOT NULL,
    device_id    text        NOT NULL,
    label        text        NOT NULL,
    kind         text        NOT NULL,
    focused      boolean     NOT NULL,
    typing_until timestamptz,
    expires_at   timestamptz NOT NULL,
    PRIMARY KEY (session_id, conn_id)
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
CREATE INDEX presence_expires ON presence (expires_at);

-- 每个 Session 在场内容的版本号：内容变化时递增并 NOTIFY。
CREATE TABLE presence_versions (
    session_id text   PRIMARY KEY,
    version    bigint NOT NULL
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

-- 推送设备：属于 EndUser 数据，注销账号时删除。
CREATE TABLE push_devices (
    business_line text        NOT NULL,
    end_user      text        NOT NULL,
    device_id     text        NOT NULL,
    label         text        NOT NULL,
    kind          text        NOT NULL,
    platform      text        NOT NULL,
    token         text        NOT NULL,
    last_active   timestamptz NOT NULL,
    PRIMARY KEY (business_line, end_user, device_id)
);

-- ============================================================================
-- 8. 工件元数据
-- ============================================================================

-- 工件元数据；字节内容保存在对象存储中。
CREATE TABLE artifacts (
    id          text        PRIMARY KEY,
    session_id  text        NOT NULL,
    name        text        NOT NULL,
    mime_type   text        NOT NULL,
    size        bigint      NOT NULL,
    sha256      text        NOT NULL,
    created_at  timestamptz NOT NULL,
    blocked_at  timestamptz,
    purge_state text        NOT NULL DEFAULT 'active'
);
CREATE INDEX artifacts_session ON artifacts (session_id, created_at);

-- ============================================================================
-- 9. 用量与配额聚合
-- ============================================================================

-- 用量记录：独立于 Event 日志长期保存，不含 Session 与内容；
-- 注销 EndUser 时其标识改为匿名值 '~'，并保留 idempotency_key 防止重投递重复计费。
CREATE TABLE usage_entries (
    id                  text        PRIMARY KEY,
    business_line       text        NOT NULL,
    end_user            text        NOT NULL,
    kind                text        NOT NULL,
    model               text        NOT NULL,
    input_tokens        bigint      NOT NULL,
    output_tokens       bigint      NOT NULL,
    sandbox_millis      bigint      NOT NULL,
    cost                bigint      NOT NULL,
    at                  timestamptz NOT NULL,
    target_id           text        NOT NULL DEFAULT '',
    cached_input_tokens bigint      NOT NULL DEFAULT 0,
    idempotency_key     text        NOT NULL
);
CREATE INDEX usage_entries_business_line ON usage_entries (business_line, at);
CREATE INDEX usage_entries_end_user ON usage_entries (business_line, end_user);
CREATE INDEX usage_entries_at ON usage_entries (at);
CREATE UNIQUE INDEX usage_entries_idempotency_key ON usage_entries (idempotency_key);

-- 按小时（UTC）聚合，配额检查只读它；end_user = '' 为业务线合计行，按 shard 0..15 分散行锁热点。
CREATE TABLE usage_hourly (
    business_line  text        NOT NULL,
    end_user       text        NOT NULL,
    hour           timestamptz NOT NULL,
    cost           bigint      NOT NULL,
    input_tokens   bigint      NOT NULL,
    output_tokens  bigint      NOT NULL,
    sandbox_millis bigint      NOT NULL,
    shard          smallint    NOT NULL DEFAULT 0,
    PRIMARY KEY (business_line, end_user, hour, shard)
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
CREATE INDEX usage_hourly_hour ON usage_hourly (hour);

-- ============================================================================
-- 10. Outbox 事件流
-- ============================================================================

-- 普通信封随 Session 清理，删除信封无 EndUser、无 Event seq，独立保留。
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
    call_id             text,
    target_id           text,
    target_version      text,
    reason              text,
    deletion_request_id text,
    proposal_id         text,
    effect_id           text,
    UNIQUE (session_id, seq, kind),
    CHECK (
        (kind = 'session_deleted' AND reason IS NOT NULL AND seq IS NULL AND end_user IS NULL
         AND exec_id IS NULL AND call_id IS NULL AND target_id IS NULL AND target_version IS NULL
         AND proposal_id IS NULL AND effect_id IS NULL)
        OR (kind IN ('execution_completed', 'execution_failed', 'approval_requested',
                     'session_closed', 'effect_unknown', 'effect_reconciled',
                     'effect_reconciled_after_close', 'interaction_pending')
            AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND reason IS NULL AND deletion_request_id IS NULL
            AND proposal_id IS NULL AND effect_id IS NULL)
        OR (kind = 'output_delivered' AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND exec_id IS NOT NULL AND proposal_id IS NOT NULL AND effect_id IS NOT NULL
            AND call_id IS NULL AND reason IS NULL AND deletion_request_id IS NULL)
        OR (kind = 'output_blocked' AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND exec_id IS NOT NULL AND reason IS NOT NULL
            AND call_id IS NULL AND deletion_request_id IS NULL)
    )
);
CREATE INDEX outbox_business_line_order ON outbox (business_line, id);
CREATE INDEX outbox_stream_order ON outbox (business_line, xid, id);
CREATE INDEX outbox_retention_order ON outbox (xid, id) INCLUDE (session_id);

-- 每个物理分片一份，不含 Session 内容。恢复数据库后须显式换世代再开放消费。
CREATE TABLE outbox_stream (
    singleton    boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    stream_epoch text    NOT NULL DEFAULT gen_random_uuid()::text,
    cursor_key   text    NOT NULL DEFAULT gen_random_uuid()::text,
    floor        xid8    NOT NULL DEFAULT '0',
    prune_target xid8    NOT NULL DEFAULT '0'
);
INSERT INTO outbox_stream (singleton) VALUES (true);

-- 同一水位只保存首次观察时间；Janitor 停机只会延长保留。
CREATE TABLE outbox_checkpoints (
    safe_xmin   xid8        PRIMARY KEY,
    observed_at timestamptz NOT NULL
);
CREATE INDEX outbox_checkpoints_observed ON outbox_checkpoints (observed_at);

-- ============================================================================
-- 11. 执行回执、输入接收与摘要检查点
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
    session_id       text        NOT NULL,
    input_id         text        NOT NULL,
    accepted_seq     bigint      NOT NULL,
    event_id         text        NOT NULL,
    exec_id          text        NOT NULL,
    kind             text        NOT NULL,
    answered_call_id text        NOT NULL DEFAULT '',
    causal_root_seq  bigint      NOT NULL,
    created_at       timestamptz NOT NULL,
    PRIMARY KEY (session_id, input_id, accepted_seq)
);

CREATE TABLE input_acceptance_state (
    session_id          text        PRIMARY KEY,
    indexed_through_seq bigint      NOT NULL,
    current_exec_id     text        NOT NULL DEFAULT '',
    current_exec_seq    bigint      NOT NULL DEFAULT 0,
    updated_at          timestamptz NOT NULL
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

CREATE TABLE summary_checkpoints (
    session_id          text        NOT NULL,
    summary_id          text        NOT NULL,
    exec_id             text        NOT NULL DEFAULT '',
    biz_version         text        NOT NULL,
    strategy_version    text        NOT NULL,
    from_seq            bigint      NOT NULL,
    through_seq         bigint      NOT NULL,
    summary_ref         text        NOT NULL,
    source_deps_json    jsonb       NOT NULL,
    parent_summary_ids  text[]      NOT NULL,
    invalidated_at      timestamptz,
    invalidation_reason text        NOT NULL DEFAULT '',
    created_at          timestamptz NOT NULL,
    PRIMARY KEY (session_id, summary_id)
);

CREATE TABLE summary_dependencies (
    session_id text        NOT NULL,
    summary_id text        NOT NULL,
    dep_kind   text        NOT NULL,
    dep_id     text        NOT NULL,
    dep_epoch  bigint      NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (session_id, summary_id, dep_kind, dep_id)
);
CREATE INDEX summary_dependencies_reverse ON summary_dependencies (session_id, dep_kind, dep_id, summary_id);

-- ============================================================================
-- 12. 外部副作用与执行预算
-- ============================================================================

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
    created_at          timestamptz NOT NULL,
    PRIMARY KEY (session_id, effect_id, receiver_receipt_id),
    FOREIGN KEY (session_id, effect_id) REFERENCES effects (session_id, effect_id) ON DELETE CASCADE
);

CREATE TABLE execution_budgets (
    business_line   text        NOT NULL,
    end_user        text        NOT NULL,
    root_exec_id    text        NOT NULL,
    root_session_id text        NOT NULL,
    limits_json     jsonb       NOT NULL,
    consumed_json   jsonb       NOT NULL,
    reserved_json   jsonb       NOT NULL,
    created_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL,
    PRIMARY KEY (business_line, end_user, root_exec_id)
);
CREATE INDEX execution_budgets_root_session ON execution_budgets (end_user, root_session_id);

CREATE TABLE budget_reservations (
    business_line   text        NOT NULL,
    end_user        text        NOT NULL,
    root_exec_id    text        NOT NULL,
    effect_id       text        NOT NULL,
    dimension       text        NOT NULL,
    session_id      text        NOT NULL,
    reserved_amount bigint      NOT NULL,
    settled_amount  bigint      NOT NULL DEFAULT 0,
    state           text        NOT NULL,
    created_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL,
    proposal_origin jsonb       NOT NULL DEFAULT '{}',
    next_check_at   timestamptz NOT NULL DEFAULT '-infinity',
    PRIMARY KEY (business_line, end_user, root_exec_id, effect_id, dimension),
    FOREIGN KEY (business_line, end_user, root_exec_id)
        REFERENCES execution_budgets (business_line, end_user, root_exec_id) ON DELETE CASCADE
);
CREATE INDEX budget_reservations_session ON budget_reservations (end_user, session_id);
CREATE INDEX budget_reservations_due
    ON budget_reservations (next_check_at, business_line, end_user, root_exec_id, effect_id, dimension)
    WHERE state IN ('reserved', 'unknown_held');
CREATE INDEX budget_reservations_open
    ON budget_reservations (business_line, end_user, root_exec_id, effect_id, dimension)
    WHERE state IN ('reserved', 'unknown_held');

-- ============================================================================
-- 13. 交互索引与模型流
-- ============================================================================

-- Protobuf 字符串允许 U+0000，派生表无损保存来自事件的键与关联字段。
-- 这些键在 B-tree 中只存定长摘要，原始字节留在表中供查询和更新核对。
CREATE TABLE interactions (
    session_id            text          NOT NULL,
    interaction_id        bytea         NOT NULL,
    interaction_id_hash   bytea         GENERATED ALWAYS AS (sha256(interaction_id)) STORED,
    exec_id               bytea         NOT NULL,
    kind                  bytea         NOT NULL,
    version               numeric(20,0) NOT NULL CHECK (version >= 0),
    responder_scope       bytea[]       NOT NULL,
    deadline              timestamptz,
    -- PostgreSQL 时间戳精度为微秒，保留截止判定需要的剩余纳秒。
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

-- 保留首次执行与来源执行的绑定，后续开启事件据此关联 Redo。
CREATE TABLE interaction_executions (
    session_id     text  NOT NULL,
    exec_id        bytea NOT NULL,
    exec_id_hash   bytea GENERATED ALWAYS AS (sha256(exec_id)) STORED,
    source_exec_id bytea NOT NULL,
    PRIMARY KEY (session_id, exec_id_hash)
);

CREATE TABLE model_streams (
    session_id        text          NOT NULL,
    stream_key        text          NOT NULL,
    exec_id           text          NOT NULL,
    exec_epoch        numeric(20,0) NOT NULL,
    generation        numeric(20,0) NOT NULL,
    stream_kind       text          NOT NULL CHECK (stream_kind IN ('model', 'call', 'speech')),
    owner             text          NOT NULL,
    owner_epoch       bigint        NOT NULL CHECK (owner_epoch > 0),
    lease_until       timestamptz   NOT NULL,
    cancel_id         text          NOT NULL,
    cancel_at         timestamptz,
    cancel_reason     text          NOT NULL,
    status            text          NOT NULL CHECK (status IN ('active', 'ended', 'termination_unknown')),
    terminal_evidence text          NOT NULL CHECK (terminal_evidence IN ('', 'not_started', 'provider_completed', 'owner_closed')),
    pending_usage     jsonb,
    CHECK ((cancel_id = '') = (cancel_at IS NULL)),
    CHECK ((status = 'ended') = (terminal_evidence <> '')),
    CHECK (status <> 'active' OR pending_usage IS NULL),
    PRIMARY KEY (session_id, stream_key, exec_id, exec_epoch, generation)
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
CREATE INDEX model_streams_expired ON model_streams (lease_until, session_id)
    WHERE status = 'active';
CREATE INDEX model_streams_pending_usage ON model_streams (lease_until, session_id)
    WHERE pending_usage IS NOT NULL;

-- ============================================================================
-- 14. 槽位归属、两阶段围栏与触发器守卫
-- ============================================================================

-- 每个固定槽位（0..1023）常驻一行：'' 活跃、'draining' 排空中（禁止新会话与新租约）、'fenced' 已封写。
CREATE TABLE slot_fences (
    slot         int         PRIMARY KEY CHECK (slot >= 0 AND slot < 1024),
    state        text        NOT NULL CHECK (state IN ('', 'draining', 'fenced')),
    target_shard int         NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    generation   bigint      NOT NULL DEFAULT 0 CHECK (generation >= 0),
    slot_id      uuid        NOT NULL DEFAULT gen_random_uuid(),
    peer_id      uuid,
    bound        boolean     NOT NULL DEFAULT false,
    move_id      uuid,
    incoming_id  uuid,
    move_size    integer     CHECK (move_size BETWEEN 1 AND 1024),
    CONSTRAINT slot_move_bound CHECK ((move_id IS NULL) = (move_size IS NULL))
);
INSERT INTO slot_fences (slot, state, target_shard)
    SELECT i, '', 0 FROM generate_series(0, 1023) AS i;
CREATE INDEX slot_fences_blocked ON slot_fences (slot) WHERE state = 'fenced';

CREATE FUNCTION yanshi_user_slot(k text) RETURNS int
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE h bytea := sha256(convert_to(k, 'UTF8'));
BEGIN
    RETURN (get_byte(h, 6) & 3) * 256 + get_byte(h, 7);
END $$;

CREATE FUNCTION yanshi_session_slot(k text) RETURNS int
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE pos int := CASE WHEN starts_with(k, 'sbx_') THEN 13 ELSE 9 END;
BEGIN
    IF k COLLATE "C" !~ '^(sbx_)?ses_v1_0[0-9a-v]{2}_0[0-9a-v]{2}_[A-Za-z0-9_-]+$' THEN
        RETURN NULL;
    END IF;
    RETURN (strpos('0123456789abcdefghijklmnopqrstuv', substr(k, pos, 1)) - 1) * 32
           + strpos('0123456789abcdefghijklmnopqrstuv', substr(k, pos + 1, 1)) - 1;
END $$;

-- 共享锁持有到事务结束。迁槽排他锁等待已写入事务，之后的写入重新检查当前归属。
CREATE FUNCTION yanshi_guard_slot(s int) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT AS $$
DECLARE current_state text;
BEGIN
    SELECT state INTO current_state FROM slot_fences WHERE slot = s FOR SHARE;
    IF current_state IS NULL OR current_state = 'fenced' THEN
        RAISE EXCEPTION USING ERRCODE = 'YS001', MESSAGE = 'slot is not writable';
    END IF;
    RETURN true;
END $$;

CREATE FUNCTION guard_slot_write() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    old_key text;
    new_key text;
    before_slot integer;
    after_slot integer;
    current_phase text;
    k integer;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        IF TG_ARGV[0]='end_user' THEN
            old_key := OLD.end_user;
            IF TG_TABLE_NAME='usage_entries' THEN old_key := nullif(old_key,'~');
            ELSIF TG_TABLE_NAME='usage_hourly' THEN old_key := nullif(old_key,'');
            END IF;
            before_slot := yanshi_user_slot(old_key);
        ELSIF TG_ARGV[0]='sandbox_id' THEN before_slot := yanshi_session_slot(OLD.sandbox_id);
        ELSE before_slot := yanshi_session_slot(OLD.session_id);
        END IF;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        IF TG_ARGV[0]='end_user' THEN
            new_key := NEW.end_user;
            IF TG_TABLE_NAME='usage_entries' THEN new_key := nullif(new_key,'~');
            ELSIF TG_TABLE_NAME='usage_hourly' THEN new_key := nullif(new_key,'');
            END IF;
            after_slot := yanshi_user_slot(new_key);
        ELSIF TG_ARGV[0]='sandbox_id' THEN after_slot := yanshi_session_slot(NEW.sandbox_id);
        ELSE after_slot := yanshi_session_slot(NEW.session_id);
        END IF;
    END IF;
    FOREACH k IN ARRAY ARRAY[least(before_slot,after_slot),greatest(before_slot,after_slot)] LOOP
        IF k IS NULL THEN EXIT; END IF;
        SELECT state INTO current_phase FROM slot_fences WHERE slot=k FOR SHARE;
        IF current_phase IS NULL OR current_phase NOT IN ('','draining') THEN
            RAISE EXCEPTION 'slot is sealed' USING ERRCODE='YS001';
        END IF;
        -- 排空期禁止新建会话（events.seq=1）及新租约/续租，允许在途会话提交收尾事件并归还租约。
        IF current_phase='draining' AND TG_OP<>'DELETE' THEN
            IF TG_TABLE_NAME='events' THEN
                IF TG_OP='INSERT' AND NEW.seq=1 THEN
                    RAISE EXCEPTION 'new session fenced during slot drain' USING ERRCODE='YS001';
                END IF;
            ELSIF TG_TABLE_NAME IN ('work_items','sandbox_items','janitor_items') THEN
                IF NEW.leased AND (TG_OP='INSERT' OR NEW.token IS DISTINCT FROM OLD.token
                    OR NEW.lease_expires > OLD.lease_expires) THEN
                    RAISE EXCEPTION 'queue lease fenced' USING ERRCODE='YS001';
                END IF;
            ELSIF TG_TABLE_NAME='effects' THEN
                IF NEW.reconcile_lease_until IS NOT NULL AND (TG_OP='INSERT'
                    OR NEW.reconcile_claim IS DISTINCT FROM OLD.reconcile_claim
                    OR NEW.reconcile_lease_until IS DISTINCT FROM OLD.reconcile_lease_until) THEN
                    RAISE EXCEPTION 'reconcile lease fenced' USING ERRCODE='YS001';
                END IF;
            ELSIF TG_TABLE_NAME='model_streams' THEN
                IF NEW.status='active' AND (TG_OP='INSERT' OR NEW.owner_epoch<>OLD.owner_epoch
                    OR NEW.lease_until>OLD.lease_until) THEN
                    RAISE EXCEPTION 'model lease fenced' USING ERRCODE='YS001';
                END IF;
            END IF;
        END IF;
        EXIT WHEN before_slot IS NULL OR after_slot IS NULL OR before_slot=after_slot;
    END LOOP;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END
$$;

-- 跨 schema 清理或运维写入也必须使用表所属 schema 的锁点和槽位函数；将 pg_temp 置后防止临时表遮蔽。
DO $guard$
BEGIN
    EXECUTE format('ALTER FUNCTION %I.yanshi_guard_slot(int) SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
    EXECUTE format('ALTER FUNCTION %I.guard_slot_write() SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
END
$guard$;

-- 与 pg.Tables 对照检查。outbox 的删除只影响库内游标保留，不迁移历史 xid。
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON artifacts FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON budget_reservations FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON data_grants FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON effect_receipts FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON effects FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON end_user_consents FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON end_user_tiers FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON end_user_tombstones FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON events FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON execution_budgets FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON inbox FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON inbox_versions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON input_acceptance_state FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON input_acceptances FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON interaction_executions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON interaction_index_state FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON interactions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON janitor_items FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON model_streams FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON nodes FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE ON outbox FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON presence FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON presence_versions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON proposal_receipts FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON push_devices FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON sandbox_activity FOR EACH ROW EXECUTE FUNCTION guard_slot_write('sandbox_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON sandbox_items FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON sandbox_ledger FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON session_snapshots FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON session_tombstones FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON sessions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON source_revocations FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON summary_checkpoints FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON summary_dependencies FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON usage_entries FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON usage_hourly FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON work_dues FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON work_items FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
