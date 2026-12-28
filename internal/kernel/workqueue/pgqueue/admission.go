package pgqueue

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
)

// CheckCapacity 只拦新执行，不拦插话、定时恢复或租约接管。两个上限都启用时，
// 始终先检查用户再检查业务线。用户已满时不占用业务线的锁。
func (q *Queue) CheckCapacity(ctx context.Context, tx pgx.Tx, sid string, wake workqueue.Wake) error {
	if q.table != Sessions || !wake.Enabled() {
		return errors.New("pgqueue: capacity check requires a bounded session wake")
	}
	priority := int16(wake.Class.Priority)
	line := wake.Class.BusinessLine
	if wake.MaxActivePerUser > 0 {
		// 用户锁与业务线锁使用不重叠的第一键，标签已经包含业务线。
		const userLockNamespace int32 = 1 << 16
		// 正在归还的同一会话可以继续使用自己的名额。
		check := func() pgx.Row {
			return tx.QueryRow(ctx, userCapacitySQL, line, priority, wake.UserTag.Bytes(), sid, wake.MaxActivePerUser-1)
		}
		if err := checkCapacity(ctx, tx, userLockNamespace+int32(priority), hex.EncodeToString(wake.UserTag[:]), check); err != nil {
			return err
		}
	}
	if wake.MaxReady > 0 {
		return checkCapacity(ctx, tx, int32(priority), line, func() pgx.Row {
			return tx.QueryRow(ctx, atCapacitySQL, line, priority, q.Now(), wake.MaxReady-1)
		})
	}
	return nil
}

// 容量锁只串行化可能获准的请求。竞争时，已提交的满额快照足以拒绝，
// 有空位则必须等到持锁后用独立语句重新计数，防止并发请求共用最后一个名额。
func checkCapacity(ctx context.Context, tx pgx.Tx, scope int32, key string, count func() pgx.Row) error {
	const lockKey = `$1::int, hashtext(current_schema() || ':cap:' || $2::text)`
	var isolation string
	var locked bool
	err := tx.QueryRow(ctx, `SELECT current_setting('transaction_isolation'), pg_try_advisory_xact_lock(`+lockKey+`)`,
		scope, key).Scan(&isolation, &locked)
	if err != nil {
		return err
	}
	if isolation != "read committed" {
		return errors.New("pgqueue: admission requires read committed")
	}
	if !locked {
		if err := checkRoom(count()); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(`+lockKey+`)`, scope, key); err != nil {
			return err
		}
	}
	return checkRoom(count())
}

func checkRoom(row pgx.Row) error {
	var full bool
	if err := row.Scan(&full); err != nil {
		return err
	}
	if full {
		return workqueue.ErrFull
	}
	return nil
}

const userCapacitySQL = `
	SELECT EXISTS (
		SELECT 1 FROM work_items
		WHERE business_line = $1 AND priority = $2 AND admission_user = $3 AND session_id <> $4
		LIMIT 1 OFFSET $5
	)`

const atCapacitySQL = `
	SELECT EXISTS (
		SELECT 1 FROM work_items
		WHERE business_line = $1 AND priority = $2
		  AND CASE WHEN leased THEN lease_expires ELSE coalesce(parked_until, '-infinity'::timestamptz) END <= $3
		  AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_session_slot(session_id) AND f.state = 'fenced')
		LIMIT 1 OFFSET $4
	)`
