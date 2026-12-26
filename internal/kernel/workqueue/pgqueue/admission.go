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
		if err := lockCapacity(ctx, tx, userLockNamespace+int32(priority), hex.EncodeToString(wake.UserTag[:])); err != nil {
			return err
		}
		// 正在归还的同一会话可以继续使用自己的名额。
		if err := checkRoom(tx.QueryRow(ctx, userCapacitySQL, line, priority, wake.UserTag.Bytes(), sid, wake.MaxActivePerUser-1)); err != nil {
			return err
		}
	}
	if wake.MaxReady > 0 {
		if err := lockCapacity(ctx, tx, int32(priority), line); err != nil {
			return err
		}
		return checkRoom(tx.QueryRow(ctx, atCapacitySQL, line, priority, q.Now(), wake.MaxReady-1))
	}
	return nil
}

// 锁与查询必须分成两条语句，后者的新快照才能看到前任的提交。
// 使用双整数键，与会话锁分属不同空间。碰撞只会让两个无关请求串行，计数按完整键查询。
func lockCapacity(ctx context.Context, tx pgx.Tx, scope int32, key string) error {
	var isolation string
	err := tx.QueryRow(ctx, `
		SELECT current_setting('transaction_isolation'),
			pg_advisory_xact_lock($1::int, hashtext('work_items'::regclass::oid::text || ':' || $2::text))`,
		scope, key).Scan(&isolation, nil)
	if err != nil {
		return err
	}
	if isolation != "read committed" {
		return errors.New("pgqueue: admission requires read committed")
	}
	return nil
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
		LIMIT 1 OFFSET $4
	)`
