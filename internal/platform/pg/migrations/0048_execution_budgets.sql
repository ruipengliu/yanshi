CREATE TABLE execution_budgets (
    business_line text NOT NULL,
    end_user text NOT NULL,
    root_exec_id text NOT NULL,
    root_session_id text NOT NULL,
    limits_json jsonb NOT NULL,
    consumed_json jsonb NOT NULL,
    reserved_json jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (business_line, end_user, root_exec_id)
);
CREATE INDEX execution_budgets_root_session ON execution_budgets (end_user, root_session_id);

CREATE TABLE budget_reservations (
    business_line text NOT NULL,
    end_user text NOT NULL,
    root_exec_id text NOT NULL,
    effect_id text NOT NULL,
    dimension text NOT NULL,
    session_id text NOT NULL,
    reserved_amount bigint NOT NULL,
    settled_amount bigint NOT NULL DEFAULT 0,
    state text NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (business_line, end_user, root_exec_id, effect_id, dimension),
    FOREIGN KEY (business_line, end_user, root_exec_id)
        REFERENCES execution_budgets (business_line, end_user, root_exec_id) ON DELETE CASCADE
);
CREATE INDEX budget_reservations_session ON budget_reservations (end_user, session_id);
