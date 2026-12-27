package pg

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DatabaseID 随数据复制保持不变；只允许迁移入口初始化，serve 永远只读核对。
type DatabaseID struct {
	Instance string
	Shard    int
}

func DatabaseIdentity(ctx context.Context, pool rowQuerier) (DatabaseID, string, error) {
	var id DatabaseID
	var schema string
	err := pool.QueryRow(ctx, `SELECT instance_id::text, shard_id, current_schema()
		FROM public.shard_identity WHERE singleton`).Scan(&id.Instance, &id.Shard, &schema)
	return id, schema, err
}

// InitShardIdentity 不覆盖已有身份，重复迁移或两个 DSN 指向同一库都不能重新绑定分片号。
func InitShardIdentity(ctx context.Context, pool *pgxpool.Pool, shardID int) error {
	if shardID < 0 {
		return fmt.Errorf("pg: invalid shard identity")
	}
	_, err := pool.Exec(ctx, `INSERT INTO public.shard_identity(singleton,instance_id,shard_id)
		VALUES(true,gen_random_uuid(),$1) ON CONFLICT(singleton) DO NOTHING`, shardID)
	if err != nil {
		return err
	}
	id, _, err := DatabaseIdentity(ctx, pool)
	if err != nil {
		return err
	}
	if id.Shard != shardID {
		return fmt.Errorf("pg: shard identity mismatch")
	}
	return nil
}

// CheckShardAssignments 在首条迁移 DDL 前检查全部目标。新库可能没有身份表，
// 对每个目标持有同一随机事务锁即可识别同一物理数据库的多个地址。
func CheckShardAssignments(ctx context.Context, pools map[int]*pgxpool.Pool) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	key := rand.Text()
	seen := make(map[string]bool, len(pools))
	for _, id := range slices.Sorted(maps.Keys(pools)) {
		tx, err := pools[id].Begin(ctx)
		if err != nil {
			return fmt.Errorf("shard %d preflight unavailable", id)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		var locked, assignedTable bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0)), to_regclass('public.shard_identity') IS NOT NULL`, key).Scan(&locked, &assignedTable); err != nil || !locked {
			return fmt.Errorf("shard %d duplicate or unverified database", id)
		}
		if !assignedTable {
			continue
		}
		current, _, err := DatabaseIdentity(ctx, tx)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil || current.Shard != id || seen[current.Instance] {
			return fmt.Errorf("shard %d existing identity mismatch", id)
		}
		seen[current.Instance] = true
	}
	return nil
}
