-- yanshi:min-compatible-version=1
-- 封存冷归档清单表（Expand 迁移，完全向前兼容 v1 进程零停机滚动升级）。

CREATE TABLE IF NOT EXISTS session_archives (
    session_id TEXT PRIMARY KEY,
    archived_through_seq BIGINT NOT NULL CHECK (archived_through_seq > 0),
    blob_key TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    sealed_at TIMESTAMPTZ NOT NULL
);
