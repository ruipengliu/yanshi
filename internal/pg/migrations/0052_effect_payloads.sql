ALTER TABLE effects
    ADD COLUMN proposal_id text NOT NULL DEFAULT '',
    ADD COLUMN params_json bytea,
    ADD COLUMN safety_projection_proto bytea;
