package sim

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/model"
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
	w := run(t, 24, Options{Redo: true, Tiers: true, MaintainDues: true, Schedules: true,
		LongRuns: true, Workers: 3, Sessions: 2, Ticks: 600, Faults: true})
	if w.Stats.Executions == 0 {
		t.Fatal("seed 24: simulation did nothing")
	}
}

type redoLostWaking struct {
	eventlog.WakingLog
	lost bool
}

func (w *redoLostWaking) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, seq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	n, err := w.WakingLog.AppendAndEnqueue(ctx, scope, seq, wake, envelopes, events...)
	if err == nil && !w.lost {
		w.lost = true
		return n, &storeFault{written: true}
	}
	return n, err
}

func TestRunCoverageSurvivesLostResponseAndDeletion(t *testing.T) {
	w, err := New(Options{Seed: 24, Workers: 1, Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	w.store.Waking = &redoLostWaking{WakingLog: w.stores.Waking}
	sid := w.sessions[0]
	input := model.TextBlocks("lost response")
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
		ScheduleID: "due", Input: model.TextBlocks("reminder"),
		At: w.clock.Now().Add(time.Second).Format("2006-01-02T15:04:05"), TimeZone: "UTC", By: "service",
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
		if countPayload[*v2.Event_InputAccepted](events) > 0 {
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
