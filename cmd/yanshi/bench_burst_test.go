package main

import (
	"math"
	"testing"
	"time"
)

func TestBenchScheduleKeepsClockThroughRecovery(t *testing.T) {
	load := benchLoad{rate: 200, warmup: 5 * time.Second, duration: 7 * time.Minute, burstRate: 400, burstDuration: 5 * time.Minute}
	p, err := load.plan(512, true)
	if err != nil || p.count != 145000 || p.measured != 144000 || p.sessions != 512 {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	if _, err := load.plan(512, false); err == nil {
		t.Fatal("unbounded fresh subscriptions")
	}
	cases := map[int]time.Duration{
		0: 0, 999: 4995 * time.Millisecond, 1000: 5 * time.Second,
		120999: 305*time.Second - 2500*time.Microsecond,
		121000: 305 * time.Second, 144999: 425*time.Second - 5*time.Millisecond,
	}
	for i, want := range cases {
		if due := p.due(i); due != want {
			t.Errorf("due[%d]=%v want %v", i, due, want)
		}
	}
	for _, bad := range []benchLoad{
		{duration: time.Minute, rate: 10, burstRate: 20},
		{duration: time.Minute, rate: 10, burstDuration: time.Second},
		{duration: time.Minute, rate: 10, burstRate: 20, burstDuration: time.Minute},
		{duration: time.Minute, rate: 10, burstRate: math.NaN(), burstDuration: time.Second},
		{duration: time.Minute, rate: 10, burstRate: math.Inf(1), burstDuration: time.Second},
		{duration: time.Minute, rate: 10, burstRate: 2, burstDuration: time.Second},
		{duration: time.Minute, rate: 0, burstRate: 1, burstDuration: time.Second},
		{duration: time.Minute, rate: 10, burstRate: 20, burstDuration: -time.Minute},
		{duration: time.Duration(math.MaxInt64), warmup: time.Minute, rate: 1},
	} {
		if _, err := bad.plan(2, false); err == nil {
			t.Errorf("accepted invalid load: %+v", bad)
		}
	}
}

// 非整秒边界独立播种，预热慢请求越界结束不会消耗正式样本。
func TestBenchBurstCarriesBacklogAcrossPhases(t *testing.T) {
	start := time.Unix(1750000000, 0)
	r := benchRecorder{start: start, duration: 5 * time.Second, burstDuration: 1500 * time.Millisecond}
	for _, run := range []benchRun{
		{submitted: start.Add(-time.Millisecond), latency: 2 * time.Second, status: "completed", retries: 4},
		{submitted: start, latency: 3 * time.Second, status: "completed", retries: 1},
		{submitted: start.Add(900 * time.Millisecond), latency: 20 * time.Millisecond, status: "503"},
		{submitted: start.Add(time.Second), status: "client_capacity"},
		{submitted: start.Add(1500 * time.Millisecond), latency: 500 * time.Millisecond, status: "completed"},
		{submitted: start.Add(4 * time.Second), latency: 2 * time.Second, status: "timeout", retries: 2},
	} {
		r.record(run)
	}
	out := r.result(4, 2)
	if len(out.Phases) != 2 {
		t.Fatalf("phases=%+v", out.Phases)
	}
	burst, recovery := out.Phases[0], out.Phases[1]
	if burst.Name != "burst" || burst.Planned != 3 || burst.Runs["503"] != 1 || burst.Runs["client_capacity"] != 1 || burst.DrainMs != 1500 || burst.Completed != 1 || burst.Retries != 1 || burst.ScheduledLatencyMs["p99"] != 3000 {
		t.Fatalf("burst=%+v", burst)
	}
	if recovery.Name != "recovery" || recovery.Planned != 2 || recovery.Completed != 1 || recovery.Runs["timeout"] != 1 || recovery.DrainMs != 1000 || recovery.Retries != 2 || recovery.ScheduledLatencyMs["p99"] != 500 {
		t.Fatalf("recovery=%+v", recovery)
	}
	if out.Window.Retries != 3 || out.Window.Planned != 5 || out.Window.CompletedFromWarmup != 1 {
		t.Fatalf("window=%+v", out.Window)
	}
	burst.Runs["503"] = 42
	if again := r.result(4, 2); again.Phases[0].Runs["503"] != 1 {
		t.Fatal("mutated frozen report")
	}
}

func TestBenchPhasesKeepHalfOpenBoundaries(t *testing.T) {
	p, err := (benchLoad{rate: 100, warmup: time.Millisecond, duration: 2200 * time.Millisecond, burstRate: 200, burstDuration: 1100 * time.Millisecond}).plan(10, true)
	if err != nil || p.count != 331 || p.measured != 330 {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	if p.due(1) != time.Millisecond || p.due(221) != 1101*time.Millisecond || p.due(330) != 2191*time.Millisecond {
		t.Fatal("warmup or burst crossed a phase boundary")
	}
}
