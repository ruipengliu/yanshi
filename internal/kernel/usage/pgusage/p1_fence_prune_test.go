package pgusage_test

import (
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/usage/pgusage"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestSpentAndReportExcludeFencedUserAndBatchedPrune(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	store := pgusage.Store{Pool: pool}
	now := time.Unix(1700000000, 0).UTC().Truncate(time.Hour)

	if err := store.Record(ctx, &usage.Entry{
		ID: "u_e1", BusinessLine: "bl", EndUser: "fenced-user", Kind: usage.Model, Model: "m", Cost: 500, At: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Record(ctx, &usage.Entry{
		ID: "u_e2", BusinessLine: "bl", EndUser: "active-user", Kind: usage.Model, Model: "m", Cost: 200, At: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pg.SetSlotFences(ctx, pool, []int{shard.Hash("fenced-user")}, shard.SlotFenced, 2); err != nil {
		t.Fatal(err)
	}
	spent, err := store.Spent(ctx, "bl", "fenced-user", now, now.Add(time.Hour))
	if err != nil || spent != 0 {
		t.Fatalf("Spent on fenced user = (%d, %v), want (0, nil)", spent, err)
	}
	rows, err := store.Report(ctx, usage.Query{BusinessLine: "bl", From: now, To: now.Add(time.Hour), GroupBy: usage.ByEndUser})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Key != "active-user" || rows[0].Cost != 200 {
		t.Fatalf("Report = %+v, want only active-user=200", rows)
	}

	// 验证分批 Prune 能跨批次清理 > 5000 行过期明细而不超时。
	oldAt := now.Add(-10 * 24 * time.Hour)
	if _, err := pool.Exec(ctx, `INSERT INTO usage_entries (id, business_line, end_user, kind, model, input_tokens, output_tokens, sandbox_millis, cost, at, target_id, idempotency_key)
		SELECT 'old_' || g, 'bl', 'active-user', 'model', 'm', 0, 0, 0, 1, $1, '', 'idk_' || g FROM generate_series(1, 5200) g`, oldAt); err != nil {
		t.Fatal(err)
	}
	if err := store.Prune(ctx, now); err != nil {
		t.Fatalf("batched Prune: %v", err)
	}
	var remaining int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM usage_entries WHERE at < $1`, now).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("remaining expired usage_entries = %d, want 0", remaining)
	}
}
