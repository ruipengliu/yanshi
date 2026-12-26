-- 每个槽位有一条常驻记录。没有围栏时也必须能锁行，避免“查不到记录”与迁槽并发。
ALTER TABLE slot_fences
    DROP CONSTRAINT slot_fences_state_check,
    ADD CHECK (state IN ('', 'migrating', 'fenced')),
    ADD COLUMN generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    ADD COLUMN slot_id uuid NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN peer_id uuid,
    ADD COLUMN bound boolean NOT NULL DEFAULT false;
INSERT INTO slot_fences (slot, state, target_shard)
    SELECT i, '', 0 FROM generate_series(0, 1023) AS i ON CONFLICT DO NOTHING;
CREATE INDEX slot_fences_blocked ON slot_fences(slot) WHERE state = 'fenced';

-- 与 shard.Hash 和 shard.SessionSlotOf 共用测试向量。按用户汇总的空键和匿名用量留在原库。
CREATE FUNCTION yanshi_user_slot(k text) RETURNS int
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT (get_byte(h, 6) & 3) * 256 + get_byte(h, 7)
    FROM (SELECT sha256(convert_to(k, 'UTF8')) AS h) AS digest
$$;
CREATE FUNCTION yanshi_session_slot(k text) RETURNS int
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT CASE WHEN k COLLATE "C" ~ '^(sbx_)?ses_v1_0[0-9a-v]{2}_0[0-9a-v]{2}_[A-Za-z0-9_-]+$'
        THEN (strpos('0123456789abcdefghijklmnopqrstuv', substr(k, pos, 1)) - 1) * 32
           + strpos('0123456789abcdefghijklmnopqrstuv', substr(k, pos + 1, 1)) - 1 END
    FROM (SELECT CASE WHEN starts_with(k, 'sbx_') THEN 13 ELSE 9 END AS pos) AS offs
$$;

-- 共享锁持有到事务结束。迁槽排他锁等待已写入事务，之后的写入重新检查当前归属。
-- 只在同一个事务内开放目标库，撤销事务会连同可写状态一起回滚。
CREATE FUNCTION yanshi_guard_slot(s int) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SET search_path FROM CURRENT AS $$
DECLARE current_state text;
BEGIN
    SELECT state INTO current_state FROM slot_fences WHERE slot = s FOR SHARE;
    IF current_state IS NULL OR current_state = 'fenced' THEN
        RAISE EXCEPTION USING ERRCODE = 'YS001', MESSAGE = 'slot is not writable';
    END IF;
    RETURN true;
END $$;

CREATE FUNCTION yanshi_check_write() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE before_key text; after_key text; by_user boolean := TG_ARGV[0] = 'end_user';
BEGIN
    IF TG_OP <> 'INSERT' THEN
        CASE TG_ARGV[0]
            WHEN 'end_user' THEN before_key := OLD.end_user;
            WHEN 'sandbox_id' THEN before_key := OLD.sandbox_id;
            ELSE before_key := OLD.session_id;
        END CASE;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        CASE TG_ARGV[0]
            WHEN 'end_user' THEN after_key := NEW.end_user;
            WHEN 'sandbox_id' THEN after_key := NEW.sandbox_id;
            ELSE after_key := NEW.session_id;
        END CASE;
    END IF;
    IF TG_TABLE_NAME = 'usage_entries' THEN
        before_key := nullif(before_key, '~');
        after_key := nullif(after_key, '~');
    ELSIF TG_TABLE_NAME = 'usage_hourly' THEN
        before_key := nullif(before_key, '');
        after_key := nullif(after_key, '');
    END IF;
    IF before_key IS NOT NULL THEN
        PERFORM yanshi_guard_slot(CASE WHEN by_user THEN yanshi_user_slot(before_key)
            ELSE yanshi_session_slot(before_key) END);
    END IF;
    IF after_key IS NOT NULL AND after_key IS DISTINCT FROM before_key THEN
        PERFORM yanshi_guard_slot(CASE WHEN by_user THEN yanshi_user_slot(after_key)
            ELSE yanshi_session_slot(after_key) END);
    END IF;
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;

-- 主键以外的更新、按条件删除及跨槽改键也受保护。库内独立保留的 outbox 按本库水位清理。
DO $$
DECLARE item record;
BEGIN
    FOR item IN SELECT * FROM (VALUES
        ('artifacts', 'session_id'),
        ('budget_reservations', 'end_user'),
        ('data_grants', 'end_user'),
        ('effect_receipts', 'session_id'),
        ('effects', 'session_id'),
        ('end_user_consents', 'end_user'),
        ('end_user_tiers', 'end_user'),
        ('end_user_tombstones', 'end_user'),
        ('events', 'session_id'),
        ('execution_budgets', 'end_user'),
        ('inbox', 'end_user'),
        ('inbox_versions', 'end_user'),
        ('input_acceptance_state', 'session_id'),
        ('input_acceptances', 'session_id'),
        ('interaction_executions', 'session_id'),
        ('interaction_index_state', 'session_id'),
        ('interactions', 'session_id'),
        ('janitor_items', 'session_id'),
        ('model_streams', 'session_id'),
        ('nodes', 'end_user'),
        ('presence', 'session_id'),
        ('presence_versions', 'session_id'),
        ('proposal_receipts', 'session_id'),
        ('push_devices', 'end_user'),
        ('sandbox_activity', 'sandbox_id'),
        ('sandbox_items', 'session_id'),
        ('sandbox_ledger', 'session_id'),
        ('session_snapshots', 'session_id'),
        ('session_tombstones', 'session_id'),
        ('sessions', 'end_user'),
        ('source_revocations', 'end_user'),
        ('summary_checkpoints', 'session_id'),
        ('summary_dependencies', 'session_id'),
        ('usage_entries', 'end_user'),
        ('usage_hourly', 'end_user'),
        ('work_dues', 'session_id'),
        ('work_items', 'session_id')
    ) AS mapping(tbl, col) LOOP
        EXECUTE format('CREATE TRIGGER enforce_slot_owner BEFORE INSERT OR UPDATE OR DELETE ON %I
            FOR EACH ROW EXECUTE FUNCTION yanshi_check_write(%L)', item.tbl, item.col);
    END LOOP;
END $$;
