package pg

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// BindShardSlots 首次分片部署登记写入归属。旧配置重启或重跑初始化不能恢复迁出槽位。
func BindShardSlots(ctx context.Context, pool *pgxpool.Pool, loc shard.Locator, id int) error {
	if !slices.Contains(loc.Shards(), id) {
		return fmt.Errorf("pg: unknown shard %d", id)
	}
	_, err := pool.Exec(ctx, `UPDATE slot_fences SET bound=true,
        state = CASE WHEN slot=ANY($1::int[]) THEN state ELSE 'fenced' END
        WHERE NOT bound AND generation=0`, loc.Slots(id))
	return err
}

// SetSlotFences 只允许在尚未绑定归属的独立库设围栏。迁槽必须经过带版本校验的交接。
func SetSlotFences(ctx context.Context, pool *pgxpool.Pool, slots []int, state shard.SlotState, targetShard int) error {
	if state != shard.SlotDraining && state != shard.SlotFenced {
		return fmt.Errorf("pg: invalid slot fence state %q", state)
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE slot_fences SET state=$2,target_shard=$3,updated_at=now()
            WHERE slot=ANY($1::int[]) AND generation=0 AND NOT bound AND state<>'fenced'`, slots, string(state), targetShard)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(len(slots)) {
			return fmt.Errorf("pg: invalid or bound slots")
		}
		return nil
	})
}

// ListSlotFences 返回数据库中当前存在的所有围栏槽位状态。
func ListSlotFences(ctx context.Context, pool *pgxpool.Pool) (map[int]shard.SlotState, error) {
	rows, err := pool.Query(ctx, `SELECT slot, state FROM slot_fences WHERE state <> ''`)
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
	if err := q.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM slot_fences WHERE slot = $1 AND state <> 'fenced')`, slot).Scan(&fenced); err != nil {
		return err
	}
	if fenced {
		return shard.ErrSlotFenced
	}
	return nil
}

// UserSlotArg 返回可用于 SQL 围栏判断的 EndUser 固定槽位编号；空串或匿名占位返回 -1。
func UserSlotArg(endUser string) int {
	if endUser == "" || endUser == "~" {
		return -1
	}
	return shard.Hash(endUser)
}

// CheckUserSlotFence 检查 EndUser 所在固定槽位在 slot_fences 中是否处于 fenced 或缺失状态；
// 对空串或匿名占位跳过检查。
func CheckUserSlotFence(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, endUser string) error {
	slot := UserSlotArg(endUser)
	if slot < 0 {
		return nil
	}
	var fenced bool
	if err := q.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM slot_fences WHERE slot = $1 AND state <> 'fenced')`, slot).Scan(&fenced); err != nil {
		return err
	}
	if fenced {
		return shard.ErrSlotFenced
	}
	return nil
}
