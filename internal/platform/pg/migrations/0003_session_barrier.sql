-- 会话锁与墓碑表使用同一命名空间。摘要由绑定参数或固定长度十六进制产生。
-- 用表 OID 隔离同库的不同 schema，不依赖调用者的 search_path。
CREATE FUNCTION yanshi_lock_session(digest text) RETURNS void
LANGUAGE sql VOLATILE STRICT AS $$
    SELECT pg_advisory_xact_lock(hashtextextended(
        'session_tombstones'::regclass::oid::text || ':session:' || digest, 443447))
$$;

-- 包括其他进程直接插入的墓碑，也必须和已开始的会话事务排定顺序。
CREATE FUNCTION lock_session_deletion() RETURNS trigger LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM yanshi_lock_session(encode(sha256(convert_to(NEW.session_id, 'UTF8')), 'hex'));
    RETURN NEW;
END
$$;

-- 独立追加只有一次往返。在 VOLATILE 函数中分开加锁与查询，让等待者在读已提交
-- 隔离级别下取得新快照。把两个动作合并进普通 CTE 会读到等待前的状态。
CREATE FUNCTION yanshi_session_deleted(sid text) RETURNS boolean LANGUAGE plpgsql VOLATILE STRICT AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'session append requires read committed isolation';
    END IF;
    PERFORM yanshi_lock_session(encode(sha256(convert_to(sid, 'UTF8')), 'hex'));
    RETURN EXISTS (SELECT FROM session_tombstones WHERE session_id = sid);
END
$$;

DO $guard$
BEGIN
    EXECUTE format('ALTER FUNCTION %I.yanshi_lock_session(text) SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
    EXECUTE format('ALTER FUNCTION %I.lock_session_deletion() SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
    EXECUTE format('ALTER FUNCTION %I.yanshi_session_deleted(text) SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
END
$guard$;

CREATE TRIGGER session_deletion_lock BEFORE INSERT ON session_tombstones
    FOR EACH ROW EXECUTE FUNCTION lock_session_deletion();
