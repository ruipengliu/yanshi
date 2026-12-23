-- 清理已退役的旧 L1 向量记忆表（ADR-0080）：旧库升级时删除遗留表，避免残留不再被 Janitor 擦除的终端用户 PII（ADR-0015、0019）。
DROP TABLE IF EXISTS memory_internal_access, memory_access, memory_grants, memories CASCADE;
