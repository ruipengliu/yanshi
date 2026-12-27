package pglifecycle

import (
	"context"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// VisibilitySQL 供直接检查和摘要联合查询共用，在同一个语句快照里校验两层屏障及槽位归属。
// 只有路由层已经在另一个分片核验用户后，才在会话库省略用户部分。
const VisibilitySQL = `
	SELECT (EXISTS (SELECT FROM session_tombstones WHERE session_id = $1)
	     OR ($3::text <> '' AND EXISTS (SELECT FROM end_user_tombstones WHERE business_line = $2 AND end_user = $3))) AS deleted,
	       (($4::int >= 0 AND NOT EXISTS (SELECT FROM slot_fences WHERE slot = $4 AND state <> 'fenced'))
	     OR ($3::text <> '' AND NOT EXISTS (SELECT FROM slot_fences WHERE slot = $5 AND state <> 'fenced'))) AS fenced`

func VisibilityArgs(s lifecycle.Scope) []any {
	return []any{s.SessionID, s.BusinessLine, s.EndUser, pg.SessionSlotArg(s.SessionID), shard.Hash(s.EndUser)}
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
	var deleted, fenced bool
	if err := query(ctx, VisibilitySQL, VisibilityArgs(scope)...).Scan(&deleted, &fenced); err != nil {
		return false, err
	}
	if fenced {
		return false, shard.ErrSlotFenced
	}
	return deleted, nil
}

// LiveHeadSQL 的第六个参数是调用者投影的序号。联合查询在同一语句视图中检查首尾，
// 空日志只能匹配空投影。摘要与直接校验共享这份条件。
const LiveHeadSQL = `WITH live AS (` + VisibilitySQL + `)
	SELECT live.*, (SELECT coalesce(max(seq), 0) FROM events WHERE session_id = $1) = $6 AS at_head
	FROM live`
