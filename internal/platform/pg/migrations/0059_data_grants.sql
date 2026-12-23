-- 领域中立跨业务线授权（ADR-0064、ADR-0079）：按 EndUser 分片，L0 不解读 scope 业务语义。
CREATE TABLE data_grants (
    id         text        PRIMARY KEY,
    end_user   text        NOT NULL,
    from_line  text        NOT NULL,
    to_line    text        NOT NULL,
    scopes     text[]      NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz,
    revoked_at timestamptz
);
CREATE INDEX data_grants_reader ON data_grants (end_user, to_line);
CREATE INDEX data_grants_owner ON data_grants (end_user, from_line);
