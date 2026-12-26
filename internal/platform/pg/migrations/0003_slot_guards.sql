-- 每个槽位有一个永久锁点。普通写事务持有共享行锁至提交，迁移独占同一行后
-- 再读租约、修改状态。锁定读会重检新版本，在旧的可重复读快照下则序列化失败。
CREATE TABLE slot_guards (
    slot integer PRIMARY KEY CHECK (slot BETWEEN 0 AND 1023),
    store_id uuid NOT NULL,
    phase text NOT NULL DEFAULT 'open' CHECK (phase IN ('open','draining','sealed','receiving','owned')),
    move_id uuid,
    peer_id uuid,
    target_shard integer,
    CHECK ((phase = 'open' AND move_id IS NULL AND peer_id IS NULL AND target_shard IS NULL)
        OR (phase <> 'open' AND move_id IS NOT NULL AND peer_id IS NOT NULL AND target_shard IS NOT NULL))
);
WITH store AS (SELECT gen_random_uuid() AS id)
INSERT INTO slot_guards(slot, store_id) SELECT s, id FROM generate_series(0,1023) s, store;

CREATE FUNCTION session_slot(id text) RETURNS integer
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT CASE WHEN sid COLLATE "C" ~ '^ses_v1_0[0-9a-v]{2}_0[0-9a-v]{2}_[A-Za-z0-9_-]+$'
        THEN (strpos('0123456789abcdefghijklmnopqrstuv', substr(sid,9,1))-1)*32
           + strpos('0123456789abcdefghijklmnopqrstuv', substr(sid,10,1))-1 END
    FROM (SELECT CASE WHEN left(id,4)='sbx_' THEN substr(id,5) ELSE id END AS sid) s
$$;

CREATE FUNCTION end_user_slot(id text) RETURNS integer
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT CASE WHEN id NOT IN ('','~') THEN (get_byte(h,6) & 3)*256 + get_byte(h,7) END
    FROM (SELECT sha256(convert_to(id,'UTF8')) AS h) s
$$;

CREATE FUNCTION guard_slot_write() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    before_slot integer;
    after_slot integer;
    current_phase text;
    k integer;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        IF TG_ARGV[0]='end_user' THEN before_slot := end_user_slot(OLD.end_user);
        ELSIF TG_ARGV[0]='sandbox_id' THEN before_slot := session_slot(OLD.sandbox_id);
        ELSE before_slot := session_slot(OLD.session_id);
        END IF;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        IF TG_ARGV[0]='end_user' THEN after_slot := end_user_slot(NEW.end_user);
        ELSIF TG_ARGV[0]='sandbox_id' THEN after_slot := session_slot(NEW.sandbox_id);
        ELSE after_slot := session_slot(NEW.session_id);
        END IF;
    END IF;
    FOREACH k IN ARRAY ARRAY[least(before_slot,after_slot),greatest(before_slot,after_slot)] LOOP
        IF k IS NULL THEN EXIT; END IF;
        SELECT phase INTO current_phase FROM slot_guards WHERE slot=k FOR SHARE;
        IF current_phase IS NULL OR current_phase NOT IN ('open','draining','owned') THEN
            RAISE EXCEPTION 'slot is sealed' USING ERRCODE='YS001';
        END IF;
        -- 旧快照可能已选中候选。锁定读后再拒绝新令牌与续租，允许原持有者归还。
        IF current_phase='draining' AND TG_OP<>'DELETE' THEN
            IF TG_TABLE_NAME IN ('work_items','sandbox_items','janitor_items') THEN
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

-- 跨 schema 清理或运维写入也必须使用表所属 schema 的锁点和槽位函数。
-- 显式将 pg_temp 置后，避免临时表遮蔽锁点。
DO $guard$
BEGIN
    EXECUTE format('ALTER FUNCTION %I.guard_slot_write() SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
END
$guard$;

-- 与 pg.Tables 对照检查。outbox 的删除只影响库内游标保留，不迁移历史 xid。
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON artifacts FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON budget_reservations FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON data_grants FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON effect_receipts FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON effects FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON end_user_consents FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON end_user_tiers FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON end_user_tombstones FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON events FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON execution_budgets FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON inbox FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON inbox_versions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON input_acceptance_state FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON input_acceptances FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON interaction_executions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON interaction_index_state FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON interactions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON janitor_items FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON model_streams FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON nodes FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE ON outbox FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON presence FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON presence_versions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON proposal_receipts FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON push_devices FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON sandbox_activity FOR EACH ROW EXECUTE FUNCTION guard_slot_write('sandbox_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON sandbox_items FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON sandbox_ledger FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON session_snapshots FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON session_tombstones FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON sessions FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON source_revocations FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON summary_checkpoints FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON summary_dependencies FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON usage_entries FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON usage_hourly FOR EACH ROW EXECUTE FUNCTION guard_slot_write('end_user');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON work_dues FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
CREATE TRIGGER slot_guard BEFORE INSERT OR UPDATE OR DELETE ON work_items FOR EACH ROW EXECUTE FUNCTION guard_slot_write('session_id');
