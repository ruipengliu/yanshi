CREATE TABLE effects (
    session_id text NOT NULL,
    effect_id text NOT NULL,
    exec_id text NOT NULL,
    adapter_id text NOT NULL,
    capability_id text NOT NULL,
    capability_version text NOT NULL,
    idempotency_mode smallint NOT NULL,
    idempotency_window_seconds bigint NOT NULL,
    reconcile_mode smallint NOT NULL,
    cancel_mode smallint NOT NULL,
    dispatch_stage text NOT NULL,
    outcome_knowledge text NOT NULL,
    cancel_disposition text NOT NULL,
    params_sha256 text NOT NULL,
    projection_sha256 text NOT NULL,
    approval_proof_id text NOT NULL,
    approval_consumed boolean NOT NULL,
    delivery_no bigint NOT NULL,
    dispatch_epoch bigint NOT NULL,
    recipient text NOT NULL,
    resource text NOT NULL,
    compensation_of text NOT NULL,
    next_reconcile_at timestamptz,
    reconcile_until timestamptz NOT NULL,
    reconcile_claim bigint NOT NULL,
    last_retry_claim bigint NOT NULL,
    reconcile_lease_until timestamptz,
    accepts_late_evidence boolean NOT NULL,
    dispatched_at timestamptz,
    updated_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (session_id, effect_id)
);

CREATE INDEX effects_due_reconcile ON effects (next_reconcile_at, session_id COLLATE "C", effect_id COLLATE "C")
    WHERE next_reconcile_at IS NOT NULL AND dispatch_stage = 'dispatch_started';

CREATE TABLE effect_receipts (
    session_id text NOT NULL,
    effect_id text NOT NULL,
    receiver_receipt_id text NOT NULL,
    dispatch_epoch bigint NOT NULL,
    outcome_knowledge text NOT NULL,
    cancel_disposition text NOT NULL,
    evidence_ref text NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (session_id, effect_id, receiver_receipt_id),
    FOREIGN KEY (session_id, effect_id) REFERENCES effects (session_id, effect_id) ON DELETE CASCADE
);

-- 原约束已覆盖全部历史行；扩大允许集合后无需在持锁期间重新扫描。
ALTER TABLE outbox DROP CONSTRAINT outbox_check,
    ADD CONSTRAINT outbox_check CHECK (
        (kind = 'session_deleted' AND reason IS NOT NULL AND seq IS NULL AND end_user IS NULL
         AND run_id IS NULL AND call_id IS NULL AND agent IS NULL AND agent_version IS NULL)
        OR (kind IN ('run_completed', 'run_failed', 'question', 'approval_requested',
                     'background_settled', 'session_closed', 'effect_unknown', 'effect_reconciled',
                     'effect_reconciled_after_close') AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND reason IS NULL AND deletion_request_id IS NULL)
    ) NOT VALID;
