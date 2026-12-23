ALTER TABLE effects
    ADD COLUMN authorization_epoch bigint NOT NULL DEFAULT 1,
    ADD COLUMN execution_proof_id text NOT NULL DEFAULT '',
    ADD COLUMN execution_proof_expires_at timestamptz,
    ADD COLUMN consumed_delivery_no bigint NOT NULL DEFAULT 0,
    ADD COLUMN prepared_command bytea,
    ADD COLUMN display_manifest_jcs bytea,
    ADD COLUMN resource_version text NOT NULL DEFAULT '';

ALTER TABLE inbox
    ADD COLUMN payload_version smallint NOT NULL DEFAULT 0;
