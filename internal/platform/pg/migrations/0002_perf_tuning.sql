-- 性能调优迁移（增量、无 public. 限定、可在空 schema 单事务快速引导中执行）。

-- ============================================================================
-- 1. 序列缓存必须保持 CACHE 1
-- ============================================================================
-- work_seq 与 inbox_seq 必须保持 CACHE 1，确保跨连接 nextval() 单调递增，
-- 维护 pgqueue 的 ord/token 与 pgnode 的 ord 全局 FIFO 顺序。

-- ============================================================================
-- 2. 重建队列部分索引并覆盖 ready_at，使 Claim 避免回表读取 ready_at
-- ============================================================================
DROP INDEX IF EXISTS work_items_ready;
DROP INDEX IF EXISTS work_items_parked;
DROP INDEX IF EXISTS work_items_leased;
DROP INDEX IF EXISTS sandbox_items_ready;
DROP INDEX IF EXISTS sandbox_items_parked;
DROP INDEX IF EXISTS sandbox_items_leased;
DROP INDEX IF EXISTS janitor_items_ready;
DROP INDEX IF EXISTS janitor_items_parked;
DROP INDEX IF EXISTS janitor_items_leased;

CREATE INDEX work_items_ready ON work_items (priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NULL;
CREATE INDEX work_items_parked ON work_items (parked_until, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NOT NULL;
CREATE INDEX work_items_leased ON work_items (lease_expires, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE leased;

CREATE INDEX sandbox_items_ready ON sandbox_items (priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NULL;
CREATE INDEX sandbox_items_parked ON sandbox_items (parked_until, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NOT NULL;
CREATE INDEX sandbox_items_leased ON sandbox_items (lease_expires, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE leased;

CREATE INDEX janitor_items_ready ON janitor_items (priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NULL;
CREATE INDEX janitor_items_parked ON janitor_items (parked_until, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE NOT leased AND parked_until IS NOT NULL;
CREATE INDEX janitor_items_leased ON janitor_items (lease_expires, priority DESC, ord) INCLUDE (session_id, business_line, ready_at)
    WHERE leased;

-- ============================================================================
-- 3. 清理冗余/未使用索引，补充查询与对账部分索引
-- ============================================================================
DROP INDEX IF EXISTS sandbox_ledger_session;
DROP INDEX IF EXISTS presence_conn;

CREATE INDEX IF NOT EXISTS inbox_node ON inbox (node_id);
CREATE INDEX IF NOT EXISTS inbox_versions_node ON inbox_versions (node_id);
CREATE INDEX IF NOT EXISTS effects_unknown ON effects (session_id)
    WHERE dispatch_stage = 'dispatch_started' AND outcome_knowledge = 'unknown';

-- ============================================================================
-- 4. 高频原地更新表调优 fillfactor 与 autovacuum 阈值
-- ============================================================================
ALTER TABLE presence SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE presence_versions SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE model_streams SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE usage_hourly SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE input_acceptance_state SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE interaction_index_state SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE effects SET (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
