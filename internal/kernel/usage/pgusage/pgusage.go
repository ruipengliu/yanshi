// Package pgusage 是 usage.Store 的 PostgreSQL 实现（迁移 0001_init.sql）。
package pgusage

import (
	"context"
	"errors"
	"hash/fnv"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

type Store struct{ Pool *pgxpool.Pool }

var _ usage.Store = Store{}

// totalShards 是业务线合计行的分片数（迁移 0009）：同一业务线的并发记录分散到不同的行上，避免行锁排队。
const totalShards = 16

func shardOf(id string) int16 {
	h := fnv.New32a()
	h.Write([]byte(id))
	return int16(h.Sum32() % totalShards)
}

func uint64ToInt64(v uint64) (int64, error) {
	if v > math.MaxInt64 {
		return 0, errors.New("usage: counter exceeds int64 range")
	}
	return int64(v), nil
}

// Record 在一条语句中插入明细，并仅在插入成功（非重复）时累加 EndUser 行与业务线合计行（按 ID 散列分片），
// 因此重复记录不会重复计入，聚合与明细也不会出现部分写入。
func (s Store) Record(ctx context.Context, e *usage.Entry) error {
	if err := e.Validate(); err != nil {
		return err
	}
	inputTokens, err := uint64ToInt64(e.InputTokens)
	if err != nil {
		return err
	}
	outputTokens, err := uint64ToInt64(e.OutputTokens)
	if err != nil {
		return err
	}
	sandboxMillis, err := uint64ToInt64(e.SandboxMillis)
	if err != nil {
		return err
	}
	cachedInputTokens, err := uint64ToInt64(e.CachedInputTokens)
	if err != nil {
		return err
	}
	_, err = s.Pool.Exec(ctx, `
		WITH ins AS (
			INSERT INTO usage_entries (id, business_line, end_user, kind, model, input_tokens, output_tokens, sandbox_millis, cost, at, target_id, cached_input_tokens, idempotency_key)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $13, $14)
			ON CONFLICT DO NOTHING
			RETURNING business_line, end_user, date_trunc('hour', at, 'UTC') AS hour, cost, input_tokens, output_tokens, sandbox_millis
		)
		INSERT INTO usage_hourly AS h (business_line, end_user, hour, shard, cost, input_tokens, output_tokens, sandbox_millis)
		SELECT ins.business_line, u.end_user, ins.hour, u.shard, ins.cost, ins.input_tokens, ins.output_tokens, ins.sandbox_millis
		FROM ins CROSS JOIN LATERAL (VALUES (ins.end_user, 0::smallint), ('', $12::smallint)) AS u(end_user, shard)
		ON CONFLICT (business_line, end_user, hour, shard) DO UPDATE SET
			cost = h.cost + EXCLUDED.cost, input_tokens = h.input_tokens + EXCLUDED.input_tokens,
			output_tokens = h.output_tokens + EXCLUDED.output_tokens, sandbox_millis = h.sandbox_millis + EXCLUDED.sandbox_millis`,
		e.ID, e.BusinessLine, e.EndUser, string(e.Kind), e.Model, inputTokens, outputTokens, sandboxMillis, e.Cost, e.At, e.TargetID, shardOf(e.ID), cachedInputTokens, e.DedupKey())
	return err
}

func (s Store) Spent(ctx context.Context, businessLine, endUser string, from, to time.Time) (int64, error) {
	var sum int64
	err := s.Pool.QueryRow(ctx, `SELECT COALESCE(sum(cost), 0)::bigint FROM usage_hourly
		WHERE business_line = $1 AND end_user = $2 AND hour >= $3 AND hour < $4
		AND ($2 = '' OR $2 = '~' OR NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot($2) AND f.state = 'fenced'))`,
		businessLine, endUser, from, to).Scan(&sum)
	return sum, err
}

func (s Store) Report(ctx context.Context, q usage.Query) ([]usage.Row, error) {
	loc := q.Location
	if loc == nil {
		loc = time.UTC
	}
	var key string
	args := []any{q.BusinessLine, q.EndUser, q.From, q.To}
	switch q.GroupBy {
	case usage.ByDay:
		key = `to_char(at AT TIME ZONE $5, 'YYYY-MM-DD')`
		args = append(args, loc.String())
	case usage.ByEndUser:
		key = `end_user`
	case usage.ByModel:
		key = `model`
	case usage.ByTarget:
		key = `target_id`
	default:
		return nil, errors.New("usage: unknown group_by")
	}
	// 按字节序排序，与内存实现一致（匿名值 '~' 排在最后）。
	// 排除源库已围栏未清空的用户明细，避免分片汇总重复计数。
	rows, err := s.Pool.Query(ctx, `
		SELECT * FROM (
			SELECT `+key+` AS k, count(*), sum(cost)::bigint, sum(input_tokens)::bigint, sum(output_tokens)::bigint, sum(sandbox_millis)::bigint,
				sum(cached_input_tokens)::bigint
			FROM usage_entries
			WHERE business_line = $1 AND ($2 = '' OR end_user = $2) AND at >= $3 AND at < $4
				AND (end_user = '~' OR NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced'))
			GROUP BY k
		) t ORDER BY k COLLATE "C"`, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (usage.Row, error) {
		var row usage.Row
		var in, out, ms, cached int64
		err := r.Scan(&row.Key, &row.Calls, &row.Cost, &in, &out, &ms, &cached)
		if err != nil {
			return row, err
		}
		if in < 0 || out < 0 || ms < 0 || cached < 0 {
			return row, errors.New("pgusage: negative usage counter")
		}
		row.InputTokens, row.OutputTokens, row.SandboxMillis, row.CachedInputTokens = uint64(in), uint64(out), uint64(ms), uint64(cached)
		return row, nil
	})
}

// DeleteEndUser 把明细与聚合中的 EndUser 改为匿名值，宽限期复扫时沿用屏障事务。
func (s Store) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	return s.anonymize(ctx, endUser, businessLine, `business_line = $3`, `h.business_line = $3`)
}

// AnonymizeEntry 原子地移走明细及其聚合差量，后到的重复匿名化不会再次移动。
func (s Store) AnonymizeEntry(ctx context.Context, endUser, id string) error {
	return s.anonymize(ctx, endUser, id, `(id = $3 OR idempotency_key = $3)`, `d.hour IS NOT NULL`)
}

func (s Store) anonymize(ctx context.Context, endUser, key, entryFilter, hourlyFilter string) error {
	if endUser == "" || endUser == usage.Anonymous {
		return errors.New("usage: invalid end user")
	}
	// 只减实际改写的明细，保留并发 Record 已计入聚合、还未改写的用量。
	// 先锁聚合行读取最新余额，再按余额选择 UPDATE 或 DELETE，每行只修改一次。
	// Record 的实名行只在 shard 0，只有业务线合计按用量 ID 散列。
	// 写匿名行前经 balances 锁住实名行，聚合已被保留清理移除时仍转移明细的差量。
	_, err := pg.Exec(ctx, s.Pool, `
		WITH moved AS (
			UPDATE usage_entries SET end_user = $2 WHERE end_user = $1 AND `+entryFilter+`
			RETURNING business_line, date_trunc('hour', at, 'UTC') AS hour, cost, input_tokens, output_tokens, sandbox_millis
		), deltas AS (
			SELECT business_line, hour, sum(cost)::bigint AS cost, sum(input_tokens)::bigint AS input_tokens,
				sum(output_tokens)::bigint AS output_tokens, sum(sandbox_millis)::bigint AS sandbox_millis
			FROM moved GROUP BY business_line, hour
		), balances AS (
			SELECT h.business_line, h.end_user, h.hour, h.shard,
				h.cost - COALESCE(d.cost, 0) AS cost, h.input_tokens - COALESCE(d.input_tokens, 0) AS input_tokens,
				h.output_tokens - COALESCE(d.output_tokens, 0) AS output_tokens,
				h.sandbox_millis - COALESCE(d.sandbox_millis, 0) AS sandbox_millis
			FROM usage_hourly h LEFT JOIN deltas d ON h.business_line = d.business_line AND h.hour = d.hour
			WHERE h.end_user = $1 AND h.shard = 0 AND `+hourlyFilter+`
			ORDER BY h.business_line, h.hour FOR UPDATE OF h
		), removable AS (
			SELECT *, (cost = 0 AND input_tokens = 0 AND output_tokens = 0 AND sandbox_millis = 0) AS remove
			FROM balances
		), removed AS (
			DELETE FROM usage_hourly h USING removable b
			WHERE (h.business_line, h.end_user, h.hour, h.shard) = (b.business_line, b.end_user, b.hour, b.shard) AND b.remove
		), decremented AS (
			UPDATE usage_hourly h SET cost = b.cost, input_tokens = b.input_tokens,
				output_tokens = b.output_tokens, sandbox_millis = b.sandbox_millis
			FROM removable b
			WHERE (h.business_line, h.end_user, h.hour, h.shard) = (b.business_line, b.end_user, b.hour, b.shard) AND NOT b.remove
		)
		INSERT INTO usage_hourly AS h (business_line, end_user, hour, shard, cost, input_tokens, output_tokens, sandbox_millis)
		SELECT d.business_line, $2, COALESCE(b.hour, d.hour), 0, d.cost, d.input_tokens, d.output_tokens, d.sandbox_millis
		FROM deltas d LEFT JOIN balances b ON b.business_line = d.business_line AND b.hour = d.hour
		ORDER BY d.business_line, d.hour
		ON CONFLICT (business_line, end_user, hour, shard) DO UPDATE SET
			cost = h.cost + EXCLUDED.cost, input_tokens = h.input_tokens + EXCLUDED.input_tokens,
			output_tokens = h.output_tokens + EXCLUDED.output_tokens, sandbox_millis = h.sandbox_millis + EXCLUDED.sandbox_millis`,
		endUser, usage.Anonymous, key)
	return err
}

const pruneBatchSize = 5000

func (s Store) Prune(ctx context.Context, before time.Time) error {
	before = before.Truncate(time.Hour)
	// before 已对齐整点，at < before 与"所在整点早于 before"等价，且能使用索引；分批删除避免触及分片 2s 语句超时。
	if err := s.pruneBatched(ctx, `WITH dead AS (
		SELECT ctid FROM usage_entries WHERE at < $1 LIMIT $2
	) DELETE FROM usage_entries u USING dead WHERE u.ctid = dead.ctid`, before); err != nil {
		return err
	}
	return s.pruneBatched(ctx, `WITH dead AS (
		SELECT ctid FROM usage_hourly WHERE hour < $1 LIMIT $2
	) DELETE FROM usage_hourly u USING dead WHERE u.ctid = dead.ctid`, before)
}

func (s Store) pruneBatched(ctx context.Context, sql string, before time.Time) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		tag, err := s.Pool.Exec(ctx, sql, before, pruneBatchSize)
		if err != nil {
			return err
		}
		if tag.RowsAffected() < pruneBatchSize {
			return nil
		}
	}
}
