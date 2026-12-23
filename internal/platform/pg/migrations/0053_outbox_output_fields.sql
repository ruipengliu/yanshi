ALTER TABLE outbox
    ADD COLUMN proposal_id text,
    ADD COLUMN effect_id text;

-- 原约束已覆盖全部历史行；扩大允许集合后无需在持锁期间重新扫描。
ALTER TABLE outbox DROP CONSTRAINT outbox_check,
    ADD CONSTRAINT outbox_check CHECK (
        (kind = 'session_deleted' AND reason IS NOT NULL AND seq IS NULL AND end_user IS NULL
         AND run_id IS NULL AND call_id IS NULL AND agent IS NULL AND agent_version IS NULL
         AND proposal_id IS NULL AND effect_id IS NULL)
        OR (kind IN ('run_completed', 'run_failed', 'question', 'approval_requested',
                     'background_settled', 'session_closed', 'effect_unknown', 'effect_reconciled',
                     'effect_reconciled_after_close', 'interaction_pending')
            AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND reason IS NULL AND deletion_request_id IS NULL
            AND proposal_id IS NULL AND effect_id IS NULL)
        OR (kind = 'output_delivered' AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND run_id IS NOT NULL AND proposal_id IS NOT NULL AND effect_id IS NOT NULL
            AND call_id IS NULL AND reason IS NULL AND deletion_request_id IS NULL)
        OR (kind = 'output_blocked' AND seq IS NOT NULL AND seq > 0 AND end_user IS NOT NULL
            AND run_id IS NOT NULL AND reason IS NOT NULL
            AND call_id IS NULL AND deletion_request_id IS NULL)
    ) NOT VALID;
