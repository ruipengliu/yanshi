-- yanshi:min-compatible-version=1
-- 封存冷归档不可变分段清单表（按会话与起始序号聚簇有序）。

CREATE TABLE IF NOT EXISTS session_archives (
    session_id TEXT NOT NULL,
    from_seq BIGINT NOT NULL CHECK (from_seq > 0),
    to_seq BIGINT NOT NULL CHECK (to_seq >= from_seq),
    blob_key TEXT NOT NULL UNIQUE,
    sha256 TEXT NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes > 0),
    sealed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (session_id, from_seq),
    UNIQUE (session_id, to_seq)
);
