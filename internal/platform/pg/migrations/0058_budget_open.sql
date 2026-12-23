-- yanshi:no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS budget_reservations_open
    ON budget_reservations (business_line, end_user, root_exec_id, effect_id, dimension)
    WHERE state IN ('reserved', 'unknown_held');
