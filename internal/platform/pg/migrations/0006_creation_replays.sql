-- 同键重放成功前记录确认。首个请求的补偿即使在别的进程也不能撤回已确认的会话。
-- 只存会话 ID，每个发生重放的会话至多一行。真实删除与此行的清理同事务提交。
CREATE TABLE session_creation_replays (
    session_id text PRIMARY KEY
);

CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON session_creation_replays
    FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
