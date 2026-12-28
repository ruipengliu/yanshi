-- 用事务级共享咨询锁（yanshi_lock_slot）替代 39 张业务表写触发器与 yanshi_guard_slot 中的
-- slot_fences FOR SHARE 行锁，消除高并发写入下的 MultiXact 争用、缓冲页污染与冗余 WAL；
-- slot_fences 的所有变更均受 slot_change 触发器（ENABLE ALWAYS）及迁槽 lockOwners 排他咨询锁串行化。

CREATE OR REPLACE FUNCTION yanshi_guard_slot(s int) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT AS $$
DECLARE current_state text;
BEGIN
    PERFORM yanshi_lock_slot(s, false);
    SELECT state INTO current_state FROM slot_fences WHERE slot = s;
    IF current_state IS NULL OR current_state = 'fenced' THEN
        RAISE EXCEPTION USING ERRCODE = 'YS001', MESSAGE = 'slot is not writable';
    END IF;
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION guard_slot_write() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    old_key text;
    new_key text;
    before_slot integer;
    after_slot integer;
    current_phase text;
    k integer;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        IF TG_ARGV[0]='end_user' THEN
            old_key := OLD.end_user;
            IF TG_TABLE_NAME='usage_entries' THEN old_key := nullif(old_key,'~');
            ELSIF TG_TABLE_NAME='usage_hourly' THEN old_key := nullif(old_key,'');
            END IF;
            before_slot := yanshi_user_slot(old_key);
        ELSIF TG_ARGV[0]='sandbox_id' THEN before_slot := yanshi_session_slot(OLD.sandbox_id);
        ELSE before_slot := yanshi_session_slot(OLD.session_id);
        END IF;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        IF TG_ARGV[0]='end_user' THEN
            new_key := NEW.end_user;
            IF TG_TABLE_NAME='usage_entries' THEN new_key := nullif(new_key,'~');
            ELSIF TG_TABLE_NAME='usage_hourly' THEN new_key := nullif(new_key,'');
            END IF;
            after_slot := yanshi_user_slot(new_key);
        ELSIF TG_ARGV[0]='sandbox_id' THEN after_slot := yanshi_session_slot(NEW.sandbox_id);
        ELSE after_slot := yanshi_session_slot(NEW.session_id);
        END IF;
    END IF;
    FOREACH k IN ARRAY ARRAY[least(before_slot,after_slot),greatest(before_slot,after_slot)] LOOP
        IF k IS NULL THEN EXIT; END IF;
        PERFORM yanshi_lock_slot(k, false);
        SELECT state INTO current_phase FROM slot_fences WHERE slot = k;
        IF current_phase IS NULL OR current_phase NOT IN ('','draining') THEN
            RAISE EXCEPTION 'slot is sealed' USING ERRCODE='YS001';
        END IF;
        -- 排空期禁止新建会话（events.seq=1）及新租约/续租，允许在途会话提交收尾事件并归还租约。
        IF current_phase='draining' AND TG_OP<>'DELETE' THEN
            IF TG_TABLE_NAME='events' THEN
                IF TG_OP='INSERT' AND NEW.seq=1 THEN
                    RAISE EXCEPTION 'new session fenced during slot drain' USING ERRCODE='YS001';
                END IF;
            ELSIF TG_TABLE_NAME IN ('work_items','sandbox_items','janitor_items') THEN
                IF NEW.leased AND (TG_OP='INSERT' OR NEW.token IS DISTINCT FROM OLD.token
                    OR NEW.lease_expires > OLD.lease_expires) THEN
                    RAISE EXCEPTION 'queue lease fenced' USING ERRCODE='YS001';
                END IF;
            ELSIF TG_TABLE_NAME='effects' THEN
                IF NEW.reconcile_lease_until IS NOT NULL AND (TG_OP='INSERT'
                    OR NEW.reconcile_claim IS DISTINCT FROM OLD.reconcile_claim
                    OR NEW.reconcile_lease_until IS DISTINCT FROM OLD.reconcile_lease_until) THEN
                    RAISE EXCEPTION 'reconcile lease fenced' USING ERRCODE='YS001';
                END IF;
            ELSIF TG_TABLE_NAME='model_streams' THEN
                IF NEW.status='active' AND (TG_OP='INSERT' OR NEW.owner_epoch<>OLD.owner_epoch
                    OR NEW.lease_until>OLD.lease_until) THEN
                    RAISE EXCEPTION 'model lease fenced' USING ERRCODE='YS001';
                END IF;
            END IF;
        END IF;
        EXIT WHEN before_slot IS NULL OR after_slot IS NULL OR before_slot=after_slot;
    END LOOP;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END
$$;

DO $guard$
BEGIN
    EXECUTE format('ALTER FUNCTION %I.yanshi_guard_slot(int) SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
    EXECUTE format('ALTER FUNCTION %I.guard_slot_write() SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
END
$guard$;
