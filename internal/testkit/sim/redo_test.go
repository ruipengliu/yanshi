package sim

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestRedoWithFaults(t *testing.T) {
	t.Parallel()
	total := parallelSeeds(t, seedList(), func(t *testing.T, s uint64) Stats {
		return run(t, s, Options{Faults: true, Redo: true, Schedules: true}).Stats
	})
	requireCoverage(t, total, "Redos", "RedoDuplicates")
}

func TestRedoRandomStreamIsIndependent(t *testing.T) {
	for _, s := range []uint64{1, 7, 42} {
		base, err := New(Options{Seed: s, Workers: 1, Sessions: 1, Faults: true})
		if err != nil {
			t.Fatal(err)
		}
		withRedo, err := New(Options{Seed: s, Workers: 1, Sessions: 1, Faults: true, Redo: true})
		if err != nil {
			t.Fatal(err)
		}
		for i := range 100 {
			for range i + 1 {
				withRedo.redoRNG.Uint64()
			}
			if base.rng.Uint64() != withRedo.rng.Uint64() {
				t.Fatalf("seed %d: redo draws changed legacy stream", s)
			}
		}
	}
}

func TestRedoSeed24DoesWork(t *testing.T) {
	w := run(t, 24, Options{Redo: true, MaintainDues: true, Schedules: true,
		LongRuns: true, Workers: 3, Sessions: 2, Ticks: 600, Faults: true})
	if w.Stats.Executions == 0 {
		t.Fatal("seed 24: simulation did nothing")
	}
}

func TestRunCoverageSurvivesLostResponseAndDeletion(t *testing.T) {
	w, err := New(Options{Seed: 24, Workers: 1, Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	baseTx := w.svc.SessionTx
	lost := false
	lostTx := storage.SessionTxFunc(func(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		woke := false
		res, err := baseTx.Transact(ctx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
			commit, err := fn(txCtx, view)
			if err == nil && commit.Wake != nil && len(commit.Events) > 0 {
				woke = true
			}
			return commit, err
		})
		if err == nil && woke && !lost {
			lost = true
			return res, &storeFault{written: true}
		}
		return res, err
	})
	w.svc.SessionTx = lostTx
	w.store.SessionTx = lostTx
	sid := w.sessions[0]
	input := textBlocks("lost response")
	_, err = w.svc.SubmitWithID(t.Context(), sid, "lost", input)
	var sf *storeFault
	if !errors.As(err, &sf) || !sf.written {
		t.Fatalf("expected a committed write with a lost response: %v", err)
	}
	if _, err := w.svc.SubmitWithID(t.Context(), sid, "lost", input); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := w.CheckInvariants(); err != nil {
			t.Fatal(err)
		}
		if w.Stats.Executions != 1 {
			t.Fatalf("committed execution count = %d, want 1", w.Stats.Executions)
		}
	}
	if err := w.deleteSession(); err != nil {
		t.Fatal(err)
	}
	if err := w.quiesce(); err != nil {
		t.Fatal(err)
	}
	if w.Stats.Executions != 1 {
		t.Fatal("deletion erased committed execution coverage")
	}
}

func TestRunCoverageIncludesSchedules(t *testing.T) {
	w, err := New(Options{Seed: 24, Workers: 1, Sessions: 1, Schedules: true})
	if err != nil {
		t.Fatal(err)
	}
	sid := w.sessions[0]
	_, err = w.svc.CreateSchedule(t.Context(), sid, service.CreateScheduleRequest{
		ScheduleID: "due", Input: textBlocks("reminder"),
		DueAt: w.clock.Now().Add(time.Second), By: "service",
	})
	if err != nil {
		t.Fatal(err)
	}
	w.clock.Advance(time.Second)
	for range 20 {
		if err := w.stepWorker(0); err != nil {
			t.Fatal(err)
		}
		events, err := eventlog.ReadAll(t.Context(), w.log, sid, 0)
		if err != nil {
			t.Fatal(err)
		}
		if countPayload[*v1.Event_InputAccepted](events) > 0 {
			break
		}
	}
	if err := w.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	if w.Stats.Executions != 1 {
		t.Fatalf("scheduled execution count = %d, want 1", w.Stats.Executions)
	}
}
