-- 按业务线与优先级查找已经可认领的工作。未租出且未停放的项随时可领。
-- 与 pgqueue.CheckCapacity 的条件保持一致，只需要找到上限处的一项。
CREATE INDEX work_items_admission ON work_items (
    business_line, priority,
    (CASE WHEN leased THEN lease_expires ELSE coalesce(parked_until, '-infinity'::timestamptz) END)
);
