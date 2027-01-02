package traceval

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func tlaSeq(vals []int) string {
	if len(vals) == 0 {
		return "<<>>"
	}
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = strconv.Itoa(v)
	}
	return "<<" + joinComma(parts) + ">>"
}

func joinComma(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += ", "
		}
		out += p
	}
	return out
}

func runEventLogTombstoneScenario(t *testing.T, stores storage.CoreStores, clk *clock.Fake, prefix string) []string {
	t.Helper()
	ctx := t.Context()
	appendEvent := func(sc storage.Scope, exp uint64, ev *v1.Event) error {
		_, err := stores.SessionTx.Transact(ctx, sc, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
			return storage.SessionCommit{ExpectedSeq: exp, Events: []*v1.Event{ev}}, nil
		})
		return err
	}

	realSID := map[string]string{
		"s1": prefix + "-s1",
		"s2": prefix + "-s2",
	}
	scope := func(s string) lifecycle.Scope {
		return lifecycle.Scope{BusinessLine: "acme", EndUser: "eu1", SessionID: realSID[s]}
	}

	makeEvent := func(s string, seq uint64) *v1.Event {
		if seq == 1 {
			return &v1.Event{
				Id:        prefix + "-" + s + "-ev1",
				SessionId: realSID[s],
				Seq:       1,
				Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
					BusinessLine: "acme", EndUser: "eu1", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
				}},
			}
		}
		return &v1.Event{
			Id:        prefix + "-" + s + "-ev" + strconv.FormatUint(seq, 10),
			SessionId: realSID[s],
			Seq:       seq,
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec-1",
				Input:  []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}},
			}},
		}
	}

	// Model mirror verified against real storage reads/errors at every step.
	logSeqs := map[string][]int{"s1": {}, "s2": {}}
	sesTomb := map[string]bool{"s1": false, "s2": false}
	euTomb := false
	purged := map[string]bool{"s1": false, "s2": false}
	lock := map[string]string{"s1": "none", "s2": "none"}
	wState := map[string]string{"w1": "idle", "w2": "idle"}
	wSess := map[string]string{"w1": "none", "w2": "none"}
	wExp := map[string]int{"w1": 0, "w2": 0}
	resurrected := map[string]bool{"s1": false, "s2": false}

	var records []string
	observe := func(action, w, s string) {
		t.Helper()
		// Reconcile physical log state with real store for both sessions.
		for _, sym := range []string{"s1", "s2"} {
			rows, err := stores.Log.Read(ctx, realSID[sym], 0, 0)
			if err != nil {
				t.Fatalf("observe(%s) Read(%s): %v", action, sym, err)
			}
			got := make([]int, len(rows))
			for i, ev := range rows {
				got[i] = int(ev.GetSeq())
			}
			logSeqs[sym] = got
			tomb, err := stores.Deletions.Blocked(ctx, scope(sym))
			if err != nil {
				t.Fatalf("observe(%s) Blocked(%s): %v", action, sym, err)
			}
			wantTomb := sesTomb[sym] || euTomb
			if tomb != wantTomb {
				t.Fatalf("observe(%s) tomb(%s)=%v, want %v", action, sym, tomb, wantTomb)
			}
		}
		records = append(records, tlaRecord(
			tlaField{"action", tlaStr(action)},
			tlaField{"w", tlaStr(w)},
			tlaField{"s", tlaStr(s)},
			tlaField{"log", "[s1 |-> " + tlaSeq(logSeqs["s1"]) + ", s2 |-> " + tlaSeq(logSeqs["s2"]) + "]"},
			tlaField{"sesTombstone", "[s1 |-> " + tlaBool(sesTomb["s1"]) + ", s2 |-> " + tlaBool(sesTomb["s2"]) + "]"},
			tlaField{"euTombstone", tlaBool(euTomb)},
			tlaField{"purged", "[s1 |-> " + tlaBool(purged["s1"]) + ", s2 |-> " + tlaBool(purged["s2"]) + "]"},
			tlaField{"sessionLock", "[s1 |-> " + tlaStr(lock["s1"]) + ", s2 |-> " + tlaStr(lock["s2"]) + "]"},
			tlaField{"writerState", "[w1 |-> " + tlaStr(wState["w1"]) + ", w2 |-> " + tlaStr(wState["w2"]) + "]"},
			tlaField{"writerSession", "[w1 |-> " + tlaStr(wSess["w1"]) + ", w2 |-> " + tlaStr(wSess["w2"]) + "]"},
			tlaField{"writerExpSeq", "[w1 |-> " + strconv.Itoa(wExp["w1"]) + ", w2 |-> " + strconv.Itoa(wExp["w2"]) + "]"},
			tlaField{"resurrectedCommit", "[s1 |-> " + tlaBool(resurrected["s1"]) + ", s2 |-> " + tlaBool(resurrected["s2"]) + "]"},
		))
	}

	startWrite := func(w, s string) {
		rows, err := stores.Log.Read(ctx, realSID[s], 0, 0)
		if err != nil {
			t.Fatalf("Read(%s): %v", s, err)
		}
		var head uint64
		if len(rows) > 0 {
			head = rows[len(rows)-1].GetSeq()
		}
		wState[w] = "prechecked"
		wSess[w] = s
		wExp[w] = int(head)
		observe("StartWrite", w, s)
	}
	advisoryAppend := func(w string) {
		s := wSess[w]
		blocked, err := stores.Deletions.Blocked(ctx, scope(s))
		if err != nil {
			t.Fatalf("Blocked(%s): %v", s, err)
		}
		if blocked {
			wState[w] = "idle"
			wSess[w] = "none"
			wExp[w] = 0
			observe("AdvisoryLockAppend", w, s)
			return
		}
		exp := uint64(wExp[w])
		err = appendEvent(scope(s), exp, makeEvent(s, exp+1))
		switch {
		case err == nil:
			wState[w] = "appended_unverified"
			wExp[w] = 0
		case errors.Is(err, storage.ErrConflict):
			wState[w] = "idle"
			wSess[w] = "none"
			wExp[w] = 0
		default:
			t.Fatalf("AdvisoryLockAppend(%s,%s): unexpected error %v", w, s, err)
		}
		observe("AdvisoryLockAppend", w, s)
	}
	optimisticAppendConflict := func(w string) {
		s := wSess[w]
		exp := uint64(wExp[w])
		err := appendEvent(scope(s), exp, makeEvent(s, exp+1))
		if !errors.Is(err, storage.ErrConflict) {
			t.Fatalf("OptimisticAppend(%s,%s): got %v, want ErrConflict", w, s, err)
		}
		wState[w] = "idle"
		wSess[w] = "none"
		wExp[w] = 0
		observe("OptimisticAppend", w, s)
	}
	recheck := func(w string) {
		s := wSess[w]
		wState[w] = "idle"
		wSess[w] = "none"
		observe("RecheckTombstone", w, s)
	}

	// 1. w1 appends seq 1 to s1.
	startWrite("w1", "s1")
	advisoryAppend("w1")
	recheck("w1")

	// 2. Concurrent writers on s1: w1 and w2 both precheck at seq 1; w1 commits seq 2; w2 conflicts.
	startWrite("w1", "s1")
	startWrite("w2", "s1")
	advisoryAppend("w1")
	recheck("w1")
	optimisticAppendConflict("w2")

	// 3. Session tombstone race on s1: w1 prechecks at seq 2, s1 is tombstoned, w1 rejected, janitor purges.
	startWrite("w1", "s1")
	if _, err := stores.Deletions.Mark(ctx, &lifecycle.Tombstone{
		SessionID: realSID["s1"], BusinessLine: "acme", Reason: "user_request", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatalf("Mark(s1): %v", err)
	}
	sesTomb["s1"] = true
	observe("MarkSessionTombstone", "w1", "s1")

	advisoryAppend("w1")
	lock["s1"] = "janitor"
	observe("JanitorAcquireLock", "w1", "s1")
	if err := stores.Log.Delete(ctx, realSID["s1"]); err != nil {
		t.Fatalf("Delete(s1): %v", err)
	}
	purged["s1"] = true
	lock["s1"] = "none"
	observe("JanitorPurge", "w1", "s1")

	// 4. EndUser tombstone race on s2: w1 appends seq 1, w2 prechecks, EndUser deleted, w2 rejected, janitor purges.
	startWrite("w1", "s2")
	advisoryAppend("w1")
	recheck("w1")

	startWrite("w2", "s2")
	if _, err := stores.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		RequestID: prefix + "-eu-del", BusinessLine: "acme", EndUser: "eu1", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatalf("MarkEndUser: %v", err)
	}
	euTomb = true
	observe("MarkEndUserTombstone", "w2", "s2")

	advisoryAppend("w2")
	lock["s2"] = "janitor"
	observe("JanitorAcquireLock", "w2", "s2")
	if err := stores.Log.Delete(ctx, realSID["s2"]); err != nil {
		t.Fatalf("Delete(s2): %v", err)
	}
	purged["s2"] = true
	lock["s2"] = "none"
	observe("JanitorPurge", "w2", "s2")

	return records
}

func TestTraceEventLogTombstone(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 8, 3, 0, 0, 0, 0, time.UTC))
	memRecords := runEventLogTombstoneScenario(t, wiring.Memory(clk), clk, "trace-el-mem")

	if os.Getenv("YANSHI_TEST_PG") != "" {
		pool, notifier := pgtest.Fresh(t)
		pgClk := clock.NewFake(time.Date(2026, 8, 3, 0, 0, 0, 0, time.UTC))
		pgRecords := runEventLogTombstoneScenario(t, pgwiring.Postgres(pool, notifier, pgClk), pgClk, "trace-el-pg")
		if len(pgRecords) != len(memRecords) {
			t.Fatalf("PG trace len %d != mem trace len %d", len(pgRecords), len(memRecords))
		}
		for i := range pgRecords {
			if pgRecords[i] != memRecords[i] {
				t.Fatalf("PG trace diverged from mem trace at step %d:\npg:  %s\nmem: %s", i+1, pgRecords[i], memRecords[i])
			}
		}
		writeTraceModule(t, "EventLogTombstoneTraceData", pgRecords)
		return
	}
	writeTraceModule(t, "EventLogTombstoneTraceData", memRecords)
}
