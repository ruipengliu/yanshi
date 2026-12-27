-- 每个数据库独立的临时唤醒记录。与事件原子写入，在批量 NOTIFY 成功提交时删除。
-- 不存放事件内容、会话原始标识或用户标识。授权、撤销与删除的通知不经过这里。
CREATE TABLE event_notifications (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    enqueued_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    channel text NOT NULL CHECK (octet_length(channel) BETWEEN 1 AND 63),
    payload text NOT NULL CHECK (octet_length(payload) < 7900)
) WITH (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);
