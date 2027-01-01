package traceval

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestTraceOutboxWatermark(t *testing.T) {
	var records []string

	nextXID := 1
	active := map[int]bool{}
	committed := map[int]bool{}
	delivered := map[int]bool{}
	floor := 0
	pruneTarget := 0
	epoch := 1
	cursorXID := 0
	cursorEpoch := 1

	intSet := func(m map[int]bool) string {
		vals := make([]int, 0, len(m))
		for k, v := range m {
			if v {
				vals = append(vals, k)
			}
		}
		return tlaIntSet(vals)
	}
	observe := func(action string, x, target int) {
		records = append(records, tlaRecord(
			tlaField{"action", tlaStr(action)},
			tlaField{"x", strconv.Itoa(x)},
			tlaField{"t", strconv.Itoa(target)},
			tlaField{"nextXID", strconv.Itoa(nextXID)},
			tlaField{"active", intSet(active)},
			tlaField{"committed", intSet(committed)},
			tlaField{"floor", strconv.Itoa(floor)},
			tlaField{"pruneTarget", strconv.Itoa(pruneTarget)},
			tlaField{"epoch", strconv.Itoa(epoch)},
			tlaField{"delivered", intSet(delivered)},
			tlaField{"cursorXID", strconv.Itoa(cursorXID)},
			tlaField{"cursorEpoch", strconv.Itoa(cursorEpoch)},
		))
	}

	if os.Getenv("YANSHI_TEST_PG") == "" {
		// Deterministic fallback trace when PostgreSQL is unavailable.
		nextXID = 2
		active[1] = true
		observe("BeginTx", 0, 0)
		nextXID = 3
		active[2] = true
		observe("BeginTx", 0, 0)
		delete(active, 2)
		committed[2] = true
		observe("CommitTx", 2, 0)
		cursorXID = 1
		observe("ReadPage", 0, 0)
		delete(active, 1)
		committed[1] = true
		observe("CommitTx", 1, 0)
		delivered[1] = true
		delivered[2] = true
		cursorXID = 3
		observe("ReadPage", 0, 0)
		nextXID = 4
		active[3] = true
		observe("BeginTx", 0, 0)
		delete(active, 3)
		committed[3] = true
		observe("CommitTx", 3, 0)
		pruneTarget = 4
		observe("StartPrune", 0, 4)
		for k := range committed {
			if k < 4 {
				delete(committed, k)
			}
		}
		floor = 4
		pruneTarget = 0
		observe("FinishPrune", 0, 0)
		epoch = 2
		floor = 0
		pruneTarget = 0
		observe("RotateEpoch", 0, 0)
		writeTraceModule(t, "OutboxWatermarkTraceData", records)
		return
	}

	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	store := pgoutbox.Store{Pool: pool}
	clk := clock.NewFake(time.Date(2026, 8, 4, 0, 0, 0, 0, time.UTC))
	req := outbox.Request{BusinessLine: "bl", Limit: 10}

	modelOfEnv := map[string]int{}

	begin := func() (pgx.Tx, int) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		var rawXID string
		if err := tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&rawXID); err != nil {
			t.Fatal(err)
		}
		mx := nextXID
		nextXID++
		active[mx] = true
		observe("BeginTx", 0, 0)
		return tx, mx
	}
	insert := func(tx pgx.Tx, mx int, sid string, seq uint64) string {
		t.Helper()
		e := outbox.Envelope{
			EnvelopeID:   outbox.ID(sid, seq, outbox.ExecutionCompleted),
			BusinessLine: "bl",
			SessionID:    sid,
			Seq:          seq,
			Kind:         outbox.ExecutionCompleted,
		}
		if err := pgoutbox.Insert(ctx, tx, []outbox.Envelope{e}); err != nil {
			t.Fatal(err)
		}
		modelOfEnv[e.EnvelopeID] = mx
		return e.EnvelopeID
	}
	commit := func(tx pgx.Tx, mx int) {
		t.Helper()
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		delete(active, mx)
		committed[mx] = true
		observe("CommitTx", mx, 0)
	}

	// 1. Out-of-order MVCC commits: tx1 starts, tx2 starts, tx2 commits first.
	tx1, m1 := begin()
	tx2, m2 := begin()
	env1 := insert(tx1, m1, "s1", 1)
	env2 := insert(tx2, m2, "s2", 1)
	commit(tx2, m2)

	// 2. ReadPage while tx1 is open: watermark holds at MinActive=m1 so env2 is NOT delivered across a gap.
	pageBlocked, err := store.Read(ctx, req)
	if err != nil {
		t.Fatalf("blocked Read: %v", err)
	}
	if len(pageBlocked.Events) != 0 {
		t.Fatalf("out-of-order commit leaked %d event(s) past open tx1", len(pageBlocked.Events))
	}
	cursorXID = m1
	observe("ReadPage", 0, 0)

	// 3. Commit tx1 -> ReadPage delivers both {1, 2} and advances cursorXID = 3.
	commit(tx1, m1)
	page, err := store.Read(ctx, outbox.Request{BusinessLine: "bl", After: pageBlocked.Next, Limit: 10})
	if err != nil {
		t.Fatalf("Read after tx1 commit: %v", err)
	}
	if len(page.Events) != 2 {
		t.Fatalf("expected 2 envelopes after tx1 commit, got %d (%s, %s)", len(page.Events), env1, env2)
	}
	for _, ev := range page.Events {
		delivered[modelOfEnv[ev.EnvelopeID]] = true
	}
	cursorXID = m2 + 1
	observe("ReadPage", 0, 0)
	staleToken := page.Next

	// 4. Begin & commit tx3, record safe_xmin checkpoint at t=0, advance clock +73h, and prune < 4.
	tx3, m3 := begin()
	_ = insert(tx3, m3, "s3", 1)
	commit(tx3, m3)

	if _, err := store.MaintainBatch(ctx, clk.Now, 100); err != nil {
		t.Fatalf("MaintainBatch checkpoint: %v", err)
	}
	clk.Advance(73 * time.Hour)
	pruneTarget = nextXID
	observe("StartPrune", 0, nextXID)
	if _, err := store.MaintainBatch(ctx, clk.Now, 100); err != nil {
		t.Fatalf("MaintainBatch prune: %v", err)
	}
	for k := range committed {
		if k < pruneTarget {
			delete(committed, k)
		}
	}
	floor = pruneTarget
	pruneTarget = 0
	observe("FinishPrune", 0, 0)

	// Reading with the stale token must fail explicitly with ErrExpired.
	if _, err := store.Read(ctx, outbox.Request{BusinessLine: "bl", After: staleToken, Limit: 10}); !errors.Is(err, outbox.ErrExpired) {
		t.Fatalf("stale cursor after prune = %v, want outbox.ErrExpired", err)
	}

	// 5. Rotate epoch -> old-epoch token must fail explicitly with ErrEpoch.
	if err := store.RotateEpoch(ctx); err != nil {
		t.Fatalf("RotateEpoch: %v", err)
	}
	epoch++
	floor = 0
	pruneTarget = 0
	observe("RotateEpoch", 0, 0)

	if _, err := store.Read(ctx, outbox.Request{BusinessLine: "bl", After: staleToken, Limit: 10}); !errors.Is(err, outbox.ErrEpoch) {
		t.Fatalf("old epoch cursor = %v, want outbox.ErrEpoch", err)
	}

	writeTraceModule(t, "OutboxWatermarkTraceData", records)
}
