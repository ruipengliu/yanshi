CREATE TABLE proposal_receipts (
    session_id text NOT NULL,
    proposal_id text NOT NULL,
    proposal_digest text NOT NULL,
    accepted_seq bigint NOT NULL,
    result_json jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (session_id, proposal_id)
);
