-- 显式标记事件日志的协议主版本（ADR-0080）：旧库中存量 v1/混合事件默认标记为 1，
-- 纯 L0 yanshi.v2 写入标记为 2；读取遇到非 2 行时 fail-closed，避免将旧字节误解码为 v2.Event。
ALTER TABLE events ADD COLUMN schema_version smallint NOT NULL DEFAULT 1;
