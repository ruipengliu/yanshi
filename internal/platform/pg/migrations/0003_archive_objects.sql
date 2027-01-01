-- yanshi:min-compatible-version=1
-- 封存冷归档对象生命周期账本（Expand 迁移，完全向前兼容 v1/v2 进程零停机滚动升级）。
-- 记录每次冷段上传（staging）、当前生效（active）与待回收（obsolete）的对象键，
-- 使 PurgeArchive 与 Janitor 周期对账可安全枚举并物理清除上传崩溃、旧段删除失败、
-- 提交回包丢失以及墓碑并发竞态遗留的全部冷对象。

CREATE TABLE IF NOT EXISTS session_archive_objects (
    blob_key TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('staging', 'active', 'obsolete')),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS session_archive_objects_session_idx
    ON session_archive_objects (session_id);

CREATE INDEX IF NOT EXISTS session_archive_objects_reclaim_idx
    ON session_archive_objects (state, expires_at)
    WHERE state IN ('staging', 'obsolete');
