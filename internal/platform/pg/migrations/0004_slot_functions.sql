-- 每行写入和迁槽扫描都会计算槽位。直接计算表达式，避免为派生表反复执行查询计划。
-- 保留原函数签名，迁移不改动分片归属、行锁或触发器。无效会话编号仍返回 NULL。
CREATE OR REPLACE FUNCTION yanshi_user_slot(k text) RETURNS int
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE h bytea := sha256(convert_to(k, 'UTF8'));
BEGIN
    RETURN (get_byte(h, 6) & 3) * 256 + get_byte(h, 7);
END $$;

CREATE OR REPLACE FUNCTION yanshi_session_slot(k text) RETURNS int
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE pos int := CASE WHEN starts_with(k, 'sbx_') THEN 13 ELSE 9 END;
BEGIN
    IF k COLLATE "C" !~ '^(sbx_)?ses_v1_0[0-9a-v]{2}_0[0-9a-v]{2}_[A-Za-z0-9_-]+$' THEN
        RETURN NULL;
    END IF;
    RETURN (strpos('0123456789abcdefghijklmnopqrstuv', substr(k, pos, 1)) - 1) * 32
           + strpos('0123456789abcdefghijklmnopqrstuv', substr(k, pos + 1, 1)) - 1;
END $$;
