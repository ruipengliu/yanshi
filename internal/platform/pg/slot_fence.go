package pg

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// SetSlotFences 写入或更新指定固定槽位的迁槽围栏状态。
func SetSlotFences(ctx context.Context, pool *pgxpool.Pool, slots []int, state shard.SlotState, targetShard int) error {
	if len(slots) == 0 {
		return nil
	}
	if state != shard.SlotMigrating && state != shard.SlotFenced {
		return fmt.Errorf("pg: invalid slot fence state %q", state)
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		for _, slot := range slots {
			if slot < 0 || slot >= shard.SlotCount {
				return fmt.Errorf("pg: invalid slot %d", slot)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO slot_fences (slot, state, target_shard, updated_at)
				VALUES ($1, $2, $3, now())
				ON CONFLICT (slot) DO UPDATE SET state = EXCLUDED.state, target_shard = EXCLUDED.target_shard, updated_at = now()`,
				slot, string(state), targetShard); err != nil {
				return err
			}
		}
		return nil
	})
}

// ClearSlotFences 清除指定固定槽位的迁槽围栏记录。
func ClearSlotFences(ctx context.Context, pool *pgxpool.Pool, slots []int) error {
	if len(slots) == 0 {
		return nil
	}
	_, err := pool.Exec(ctx, `DELETE FROM slot_fences WHERE slot = ANY($1::int[])`, slots)
	return err
}

// ListSlotFences 返回数据库中当前存在的所有围栏槽位状态。
func ListSlotFences(ctx context.Context, pool *pgxpool.Pool) (map[int]shard.SlotState, error) {
	rows, err := pool.Query(ctx, `SELECT slot, state FROM slot_fences`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int]shard.SlotState)
	for rows.Next() {
		var slot int
		var st string
		if err := rows.Scan(&slot, &st); err != nil {
			return nil, err
		}
		out[slot] = shard.SlotState(st)
	}
	return out, rows.Err()
}

// SessionSlotArg 返回可用于 SQL 围栏判断的固定槽位编号（兼容 sbx_ 前缀）；非标准 ID 返回 -1。
func SessionSlotArg(sessionID string) int {
	slot, err := shard.SessionSlotOf(strings.TrimPrefix(sessionID, "sbx_"))
	if err != nil {
		return -1
	}
	return slot
}

// CheckSlotFence 检查会话所在固定槽位在 slot_fences 中是否处于 fenced 状态；
// 对无法解析槽位的非标准 ID 跳过检查。
func CheckSlotFence(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, sessionID string) error {
	slot := SessionSlotArg(sessionID)
	if slot < 0 {
		return nil
	}
	var fenced bool
	if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM slot_fences WHERE slot = $1 AND state = 'fenced')`, slot).Scan(&fenced); err != nil {
		return err
	}
	if fenced {
		return shard.ErrSlotFenced
	}
	return nil
}
