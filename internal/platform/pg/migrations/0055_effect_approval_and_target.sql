ALTER TABLE effects
    ADD COLUMN IF NOT EXISTS approval_proof_token text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS approval_approver text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS approval_revocation_epoch bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS target_effect_id text NOT NULL DEFAULT '';
