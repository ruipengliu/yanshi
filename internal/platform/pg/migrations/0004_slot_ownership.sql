-- 以 0003 的常驻行和槽位归属为准，在一次事务中合并两套锁点。
-- 旧协议正在排空或接收时必须先用原工具完成切换，不能猜测哪端已经提交。
LOCK TABLE slot_guards, slot_fences IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF (SELECT count(*) FROM slot_guards) <> 1024 OR
       EXISTS (SELECT FROM slot_guards WHERE phase IN ('draining','receiving')) THEN
        RAISE EXCEPTION 'incomplete slot transfer or missing guards, finish the previous transfer first';
    END IF;
END $$;

-- 每个槽位有一条常驻记录。没有围栏时也必须能锁行，避免“查不到记录”与迁槽并发。
ALTER TABLE slot_fences
    DROP CONSTRAINT slot_fences_state_check,
    ADD CHECK (state IN ('', 'migrating', 'fenced')),
    ADD COLUMN generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    ADD COLUMN slot_id uuid NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN peer_id uuid,
    ADD COLUMN bound boolean NOT NULL DEFAULT false,
    ADD COLUMN move_id uuid,
    ADD COLUMN incoming_id uuid,
    ADD COLUMN move_size integer CHECK (move_size BETWEEN 1 AND 1024),
    ADD CONSTRAINT slot_move_bound CHECK ((move_id IS NULL) = (move_size IS NULL));
INSERT INTO slot_fences (slot, state, target_shard)
    SELECT i, '', 0 FROM generate_series(0, 1023) AS i ON CONFLICT DO NOTHING;
CREATE INDEX slot_fences_blocked ON slot_fences(slot) WHERE state = 'fenced';

-- 已完成的批次保持原库身份、对端、迁移号与封写方向，防止重试覆盖新库。
UPDATE slot_fences f
SET state = CASE WHEN g.phase = 'sealed' THEN 'fenced' ELSE '' END,
    slot_id = g.store_id, peer_id = g.peer_id, target_shard = g.target_shard,
    bound = true, generation = 1, move_id = g.move_id, move_size = g.batch_size
FROM (SELECT *, count(*) OVER (PARTITION BY move_id) AS batch_size FROM slot_guards
      WHERE phase IN ('sealed','owned')) g WHERE g.slot=f.slot;
DROP TABLE slot_guards;

CREATE FUNCTION yanshi_user_slot(k text) RETURNS int
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE h bytea := sha256(convert_to(k, 'UTF8'));
BEGIN
    RETURN (get_byte(h, 6) & 3) * 256 + get_byte(h, 7);
END $$;

CREATE FUNCTION yanshi_session_slot(k text) RETURNS int
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE pos int := CASE WHEN starts_with(k, 'sbx_') THEN 13 ELSE 9 END;
BEGIN
    IF k COLLATE "C" !~ '^(sbx_)?ses_v1_0[0-9a-v]{2}_0[0-9a-v]{2}_[A-Za-z0-9_-]+$' THEN
        RETURN NULL;
    END IF;
    RETURN (strpos('0123456789abcdefghijklmnopqrstuv', substr(k, pos, 1)) - 1) * 32
           + strpos('0123456789abcdefghijklmnopqrstuv', substr(k, pos + 1, 1)) - 1;
END $$;

-- 共享锁持有到事务结束。迁槽排他锁等待已写入事务，之后的写入重新检查当前归属。
-- 只在同一个事务内开放目标库，撤销事务会连同可写状态一起回滚。
CREATE FUNCTION yanshi_guard_slot(s int) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT AS $$
DECLARE current_state text;
BEGIN
    SELECT state INTO current_state FROM slot_fences WHERE slot = s FOR SHARE;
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
        SELECT state INTO current_phase FROM slot_fences WHERE slot=k FOR SHARE;
        IF current_phase IS NULL OR current_phase NOT IN ('','migrating') THEN
            RAISE EXCEPTION 'slot is sealed' USING ERRCODE='YS001';
        END IF;
        -- 旧快照可能已选中候选。锁定读后再拒绝新令牌与续租，允许原持有者归还。
        IF current_phase='migrating' AND TG_OP<>'DELETE' THEN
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
    EXECUTE format('ALTER FUNCTION %I.yanshi_guard_slot(int) SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
    EXECUTE format('ALTER FUNCTION %I.guard_slot_write() SET search_path = pg_catalog, %I, pg_temp',
                   current_schema(), current_schema());
END
$guard$;

DROP FUNCTION session_slot(text), end_user_slot(text);
