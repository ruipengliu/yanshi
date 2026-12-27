-- 认领与路由都要排除排空中和已封写的槽位。空闲 Worker 只读异常槽位，
-- 不在每次轮询时遍历全部 1024 行。
CREATE INDEX slot_fences_inactive ON slot_fences (slot) INCLUDE (state) WHERE state <> '';
DROP INDEX slot_fences_blocked;
ANALYZE slot_fences;

-- 认领胜者必须回表锁定。宽覆盖索引的旧页会把交互池的空查询推成顺序扫描，
-- 只保留优先级与顺序键。升级窗口中排空并停写后执行。
DROP INDEX work_items_ready;
CREATE INDEX work_items_ready ON work_items (priority DESC, ord)
    WHERE NOT leased AND parked_until IS NULL;
DROP INDEX sandbox_items_ready;
CREATE INDEX sandbox_items_ready ON sandbox_items (priority DESC, ord)
    WHERE NOT leased AND parked_until IS NULL;
DROP INDEX janitor_items_ready;
CREATE INDEX janitor_items_ready ON janitor_items (priority DESC, ord)
    WHERE NOT leased AND parked_until IS NULL;
