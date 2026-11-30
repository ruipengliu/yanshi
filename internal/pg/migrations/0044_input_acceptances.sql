CREATE TABLE input_acceptances (
    session_id text NOT NULL,
    input_id text NOT NULL,
    accepted_seq bigint NOT NULL,
    event_id text NOT NULL,
    run_id text NOT NULL,
    kind text NOT NULL,
    answered_call_id text NOT NULL DEFAULT '',
    causal_root_seq bigint NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (session_id, input_id, accepted_seq)
);

CREATE TABLE input_acceptance_state (
    session_id text PRIMARY KEY,
    indexed_through_seq bigint NOT NULL,
    current_run_id text NOT NULL DEFAULT '',
    current_run_seq bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL
);
