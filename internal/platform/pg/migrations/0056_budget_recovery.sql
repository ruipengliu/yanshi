ALTER TABLE budget_reservations
    ADD COLUMN proposal_origin jsonb NOT NULL DEFAULT '{}',
    ADD COLUMN next_check_at timestamptz NOT NULL DEFAULT '-infinity';
