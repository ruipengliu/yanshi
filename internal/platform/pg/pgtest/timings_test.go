package pgtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestTimingsAttributeStartPhaseAndOmitPrivateData(t *testing.T) {
	const marker = "private-timing-fixture"
	var stats pgtest.Timings
	stats.SetPhase("copy")
	query := stats.TraceQueryStart(t.Context(), nil, pgx.TraceQueryStartData{SQL: "SELECT yanshi_lock_session($1) -- " + marker, Args: []any{marker}})
	acquire := stats.TraceAcquireStart(t.Context(), nil, pgxpool.TraceAcquireStartData{})
	stats.SetPhase("freeze")
	stats.TraceQueryEnd(query, nil, pgx.TraceQueryEndData{Err: errors.Join(context.DeadlineExceeded, errors.New(marker))})
	stats.TraceAcquireEnd(acquire, nil, pgxpool.TraceAcquireEndData{Err: errors.New(marker)})
	batch := stats.TraceBatchStart(t.Context(), nil, pgx.TraceBatchStartData{})
	stats.TraceBatchEnd(batch, nil, pgx.TraceBatchEndData{})
	write := stats.TraceQueryStart(t.Context(), nil, pgx.TraceQueryStartData{SQL: "WITH h AS (SELECT coalesce(max(seq), 0) FROM events) INSERT INTO events ..."})
	stats.TraceQueryEnd(write, nil, pgx.TraceQueryEndData{})
	got := stats.Snapshot()
	if got["freeze/append/ok"].Count != 1 {
		t.Error("append with a head check was misclassified")
	}
	if got["copy/session_lock/timeout"].Count != 1 || got["copy/acquire/error"].Count != 1 || got["freeze/batch/ok"].Count != 1 {
		t.Fatal("database operation was lost or assigned to the wrong phase")
	}
	raw, err := json.Marshal(got)
	if err != nil || strings.Contains(string(raw), marker) {
		t.Fatal("unsafe timing report")
	}
}

func TestTracedWriterRecordsPoolWaitAndTransaction(t *testing.T) {
	var stats pgtest.Timings
	stats.SetPhase("drill")
	pool, _ := pgtest.FreshAtTraced(t, pgtest.DSN(t), &stats)
	ctx := t.Context()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT yanshi_lock_session('test')"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	snapshot := stats.Snapshot()
	for _, op := range []string{"connect", "acquire", "begin", "session_lock", "commit"} {
		if snapshot["drill/"+op+"/ok"].Count == 0 {
			t.Errorf("missing %s", op)
		}
	}
}
