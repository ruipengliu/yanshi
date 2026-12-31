package pglifecycle

import (
	"context"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

// VisibilitySQL 在同一个语句快照里校验会话与用户两层删除屏障。
const VisibilitySQL = `
	SELECT (EXISTS (SELECT FROM session_tombstones WHERE session_id = $1)
	     OR ($3::text <> '' AND EXISTS (SELECT FROM end_user_tombstones WHERE business_line = $2 AND end_user = $3))) AS deleted`

func VisibilityArgs(s lifecycle.Scope) []any {
	return []any{s.SessionID, s.BusinessLine, s.EndUser}
}

func (d Deletions) Blocked(ctx context.Context, scope lifecycle.Scope) (bool, error) {
	tx, joined, err := pg.Tx(ctx, d.Pool)
	if err != nil {
		return false, err
	}
	query := d.Pool.QueryRow
	if joined {
		query = tx.QueryRow
	}
	var deleted bool
	if err := query(ctx, VisibilitySQL, VisibilityArgs(scope)...).Scan(&deleted); err != nil {
		return false, err
	}
	return deleted, nil
}

// LiveHeadSQL 的第四个参数是调用者投影的序号。联合查询在同一语句视图中检查首尾。
const LiveHeadSQL = `WITH live AS (` + VisibilitySQL + `)
	SELECT live.deleted, (SELECT coalesce(max(seq), 0) FROM events WHERE session_id = $1) = $4 AS at_head
	FROM live`
