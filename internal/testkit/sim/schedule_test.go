package sim

import (
	"context"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func TestScheduleCatchupAndClosedQuiesce(t *testing.T) {
	w, err := New(Options{Seed: 7, Workers: 3, Sessions: 2})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	text := "定时检查"
	for w.blocked(text) {
		text += "。"
	}
	for i, sid := range w.sessions {
		_, err := w.svc.CreateSchedule(ctx, sid, service.CreateScheduleRequest{
			ScheduleID: "periodic",
			Input:      model.TextBlocks(text),
			TimeZone:   "UTC",
			RRule:      "FREQ=DAILY;BYHOUR=0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23;BYMINUTE=0;COUNT=3",
			By:         "service",
		})
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			if err := w.svc.Close(ctx, sid, "service", "test"); err != nil {
				t.Fatal(err)
			}
		}
	}
	w.clock.Advance(4 * time.Hour)
	if err := w.quiesce(); err != nil {
		t.Fatal(err)
	}
	w.CollectStats()
	if w.Stats.SchedulesFired != 1 || w.Stats.SchedulesSkipped != 2 {
		t.Fatalf("stats %+v", w.Stats)
	}
	if err := w.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestSchedulesWithFaults(t *testing.T) {
	t.Parallel()
	total := parallelSeeds(t, seedList(), func(t *testing.T, s uint64) Stats {
		return run(t, s, Options{Faults: true, Schedules: true}).Stats
	})
	requireCoverage(t, total, "SchedulesFired")
}

func TestScheduledLongRunsWithFaults(t *testing.T) {
	t.Parallel()
	list := seedList()
	if *seed == 0 {
		list = list[:max(len(list)/5, 1)]
	}
	parallelSeeds(t, list, func(t *testing.T, s uint64) Stats {
		return run(t, s, Options{Faults: true, LongRuns: true, Schedules: true, Sessions: 2, Ticks: 600}).Stats
	})
}
