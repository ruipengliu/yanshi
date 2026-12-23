ALTER TABLE sandbox_ledger
    ADD COLUMN effect_id text NOT NULL DEFAULT '',
    ADD COLUMN dispatch_epoch bigint NOT NULL DEFAULT 0,
    ADD COLUMN delivery_no bigint NOT NULL DEFAULT 0,
    ADD COLUMN execution_jti text NOT NULL DEFAULT '',
    ADD COLUMN approval_jti text NOT NULL DEFAULT '',
    ADD COLUMN command_binding_sha256 text NOT NULL DEFAULT '',
    ADD COLUMN first_started_at timestamptz;
