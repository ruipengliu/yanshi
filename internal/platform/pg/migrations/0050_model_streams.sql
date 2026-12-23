CREATE TABLE model_streams (
    session_id text NOT NULL,
    stream_key text NOT NULL,
    exec_id text NOT NULL,
    exec_epoch numeric(20,0) NOT NULL,
    generation numeric(20,0) NOT NULL,
    stream_kind text NOT NULL CHECK (stream_kind IN ('model', 'call', 'speech')),
    owner text NOT NULL,
    owner_epoch bigint NOT NULL CHECK (owner_epoch > 0),
    lease_until timestamptz NOT NULL,
    cancel_id text NOT NULL,
    cancel_at timestamptz,
    cancel_reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('active', 'ended', 'termination_unknown')),
    terminal_evidence text NOT NULL CHECK (terminal_evidence IN ('', 'not_started', 'provider_completed', 'owner_closed')),
    pending_usage jsonb,
    CHECK ((cancel_id = '') = (cancel_at IS NULL)),
    CHECK ((status = 'ended') = (terminal_evidence <> '')),
    CHECK (status <> 'active' OR pending_usage IS NULL),
    PRIMARY KEY (session_id, stream_key, exec_id, exec_epoch, generation)
);
CREATE INDEX model_streams_expired ON model_streams (lease_until, session_id)
    WHERE status = 'active';
CREATE INDEX model_streams_pending_usage ON model_streams (lease_until, session_id)
    WHERE pending_usage IS NOT NULL;
