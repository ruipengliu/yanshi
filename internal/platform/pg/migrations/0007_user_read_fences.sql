-- 同时覆盖初始绑定、手动围栏和直接 SQL。归属可变，槽号不可重排。
CREATE FUNCTION lock_slot_change() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.slot <> NEW.slot THEN
        RAISE EXCEPTION 'slot number is immutable';
    END IF;
    IF TG_OP = 'DELETE' THEN
        PERFORM pg_advisory_xact_lock(TG_RELID::int, OLD.slot);
        RETURN OLD;
    END IF;
    PERFORM pg_advisory_xact_lock(TG_RELID::int, NEW.slot);
    RETURN NEW;
END
$$;

CREATE TRIGGER slot_change BEFORE INSERT OR UPDATE OR DELETE ON slot_fences
    FOR EACH ROW EXECUTE FUNCTION lock_slot_change();
ALTER TABLE slot_fences ENABLE ALWAYS TRIGGER slot_change;

-- 防止并发修改触发器，所有槽位的正常读写仍可并行。
CREATE FUNCTION yanshi_require_slot_guard() RETURNS void
LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    LOCK TABLE slot_fences IN ROW EXCLUSIVE MODE;
    IF NOT EXISTS (
        SELECT FROM pg_trigger
        WHERE tgrelid = 'slot_fences'::regclass AND tgname = 'slot_change'
          AND tgfoid = 'lock_slot_change()'::regprocedure AND tgenabled = 'A'
          AND tgtype = 31 AND tgqual IS NULL AND tgattr = ''::int2vector AND tgnargs = 0
    ) THEN
        RAISE EXCEPTION 'invalid slot change guard';
    END IF;
END
$$;

-- 独立的用户权威查询只锁归属，不写入槽位行。两整数的事务锁以表 OID 区分
-- 同库不同 schema，和会话、队列使用的 bigint 锁不重叠。写事务仍先锁行。
CREATE FUNCTION yanshi_guard_user_read(s int, joined boolean) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed'
       OR current_setting('transaction_read_only')::boolean OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'user lookup requires a writable primary and read committed isolation';
    END IF;
    IF joined THEN
        RETURN yanshi_guard_slot(s);
    END IF;
    PERFORM yanshi_require_slot_guard();
    PERFORM pg_advisory_xact_lock_shared('slot_fences'::regclass::int, s);
    -- 等待交接后在新快照上判定。缺行与封写都不能作为无撤回记录处理。
    IF NOT EXISTS (SELECT FROM slot_fences WHERE slot = s AND state <> 'fenced') THEN
        RAISE EXCEPTION USING ERRCODE = 'YS001', MESSAGE = 'slot is not readable';
    END IF;
    RETURN true;
END
$$;

DO $guard$
BEGIN
    EXECUTE format('ALTER FUNCTION %I.yanshi_require_slot_guard() SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
    EXECUTE format('ALTER FUNCTION %I.yanshi_guard_user_read(int, boolean) SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
END
$guard$;
