ALTER TABLE sessions
    ADD COLUMN hidden_from_list boolean NOT NULL DEFAULT false;
