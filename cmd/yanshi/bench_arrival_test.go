package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

func TestBenchArrivalPlanBoundsResources(t *testing.T) {
	p, err := (benchLoad{duration: 30 * time.Minute, rate: 250}).plan(32, true)
	if err != nil || p.sessions != 32 || p.count != 450000 {
		t.Fatalf("reuse plan = %+v, %v", p, err)
	}
	if _, err := (benchLoad{duration: 30 * time.Minute, rate: 250}).plan(32, false); err == nil {
		t.Fatal("allowed 450000 pre-opened subscriptions")
	}
	fresh, err := (benchLoad{duration: 150 * time.Millisecond, rate: 10}).plan(32, false)
	if err != nil || fresh.count != 2 || fresh.sessions != 2 {
		t.Fatalf("fresh plan = %+v, %v", fresh, err)
	}
	if _, err := (benchLoad{duration: time.Minute, rate: 0}).plan(32, true); err == nil {
		t.Fatal("implicit reuse in closed-loop mode")
	}
}

func TestBenchClientCapacityNeverDelaysArrivalOrSharesSession(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-block
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"exec_id": "exec"})
	}))
	defer srv.Close()
	r := &benchRecorder{start: time.Now(), duration: time.Second}
	u := &benchUser{urls: []string{srv.URL}, sid: "s", timeout: 3 * time.Second, rec: r, signals: make(chan benchSignal, 1)}
	p, err := (benchLoad{duration: 30 * time.Millisecond, rate: 100}).plan(1, true)
	if err != nil {
		t.Fatal(err)
	}
	var work sync.WaitGroup
	p.run([]*benchUser{u}, r.start, r, &work)
	close(block)
	u.signals <- benchSignal{execID: "exec", status: "completed", at: time.Now()}
	work.Wait()
	res := r.result(1, 1)
	w := &res.Window
	if w.Planned != 3 || w.ClientLimited != 2 || w.Started != 1 || w.Failed != 0 || w.InFlightAtEnd != 0 || res.Runs["client_capacity"] != 2 || res.Runs["completed"] != 1 {
		t.Fatalf("capacity report = %+v, runs=%v", w, res.Runs)
	}
}

func TestBenchEchoProducesLoadableLocalTarget(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "bench.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := runBenchEcho(ctx, f); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	reg, err := target.LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	targets := reg.ListAll("bench")
	if len(targets) != 1 || targets[0].ID != "bench" || !targets[0].Decider.Streaming || !loopback(strings.TrimPrefix(targets[0].Decider.URL, "http://")) {
		t.Fatal("benchmark target is not isolated on loopback")
	}
}

func TestBenchTailPercentiles(t *testing.T) {
	var samples benchHistogram
	for i := range 1000 {
		samples.add(time.Duration(i+1) * time.Millisecond)
	}
	got := samples.percentiles()
	if got["p99"] != 990 || got["p99.9"] != 999 || got["max"] != 1000 {
		t.Fatalf("nearest rank: %v", got)
	}
}

func TestBenchScheduledMinutes(t *testing.T) {
	start := time.Unix(1_700_000_000, 999_000_000)
	r := &benchRecorder{start: start, duration: 120 * time.Second}
	for _, run := range []benchRun{
		{submitted: start.Add(-time.Second), latency: 2 * time.Second, status: "completed"},
		{submitted: start.Add(59900 * time.Millisecond), lag: 200 * time.Millisecond, latency: time.Second, status: "completed"},
		{submitted: start.Add(time.Minute), status: "client_capacity"},
		{submitted: start.Add(70 * time.Second), status: "503"},
		{submitted: start.Add(119 * time.Second), latency: 3 * time.Second, status: "completed"},
	} {
		r.record(run)
	}
	out := r.result(2, 1)
	if !out.WindowStart.Equal(start) || len(out.Minutes) != 2 {
		t.Fatalf("wrong window, start=%v minutes=%v", out.WindowStart, out.Minutes)
	}
	first, second := out.Minutes[0], out.Minutes[1]
	if first.Planned != 1 || first.Completed != 1 || first.ScheduledLatencyMs["p99"] != 1200 ||
		second.Planned != 3 || second.Completed != 1 || second.ScheduledLatencyMs["p99"] != 3000 {
		t.Fatalf("scheduled samples crossed minutes: %v", out.Minutes)
	}
}

func TestBenchDayPlanAndIsolatedReports(t *testing.T) {
	p, err := (benchLoad{duration: 24 * time.Hour, rate: 200}).plan(512, true)
	if err != nil || p.count != 17_280_000 || p.sessions != 512 {
		t.Errorf("24h arrival plan = %+v, %v", p, err)
	}
	start := time.Unix(1_700_000_000, 0)
	r := &benchRecorder{start: start, duration: 2 * time.Minute}
	r.record(benchRun{submitted: start, latency: 30123 * time.Microsecond, status: "completed"})
	r.fail("subscribe", context.DeadlineExceeded)
	first := r.result(1, 1)
	first.Timeline[0].InFlight = 789
	first.Runs["completed"] = 789
	first.Minutes[0].ScheduledLatencyMs["max"] = 789
	first.Minutes[0].Runs["completed"] = 789
	r.fail("subscribe", context.Canceled)
	r.record(benchRun{submitted: start.Add(time.Minute), latency: time.Second, status: "completed"})
	next := r.result(1, 1)
	if first.Errors["subscribe"] != 1 || first.ErrorSamples["subscribe"] != "timeout" || next.Errors["subscribe"] != 2 || next.Timeline[0].InFlight != 0 || next.Runs["completed"] != 2 || next.Minutes[0].Runs["completed"] != 1 || next.Minutes[0].ScheduledLatencyMs["max"] != 30.123 || next.Minutes[1].Completed != 1 {
		t.Errorf("recorder shares mutable samples between reports: errors %v, %v, minutes %v", first.Errors, next.Errors, next.Minutes)
	}
}

func BenchmarkBenchRecorder(b *testing.B) {
	start := time.Unix(1_700_000_000, 0)
	b.ReportAllocs()
	for b.Loop() {
		r := &benchRecorder{start: start, duration: 10 * time.Minute}
		for i := range 100_000 {
			d := time.Duration(10_000+i%12_345) * time.Microsecond
			r.record(benchRun{submitted: start.Add(time.Duration(i) * 5 * time.Millisecond), status: "completed", lag: d / 50, submitLatency: d / 3, ttft: d / 2, latency: d})
		}
		if r.result(512, 1).Window.Planned != 100_000 {
			b.Fatal("missing samples")
		}
	}
}

func TestBenchHistogramAccuracy(t *testing.T) {
	var h benchHistogram
	if h.percentiles() != nil {
		t.Fatal("empty histogram contains samples")
	}
	for i := 1_000_000; i > 0; i-- {
		h.add(time.Duration(i) * time.Microsecond)
	}
	if h.n != 1_000_000 || len(h.bins) > 28_000 {
		t.Fatalf("samples=%d, bins=%d", h.n, len(h.bins))
	}
	p := h.percentiles()
	if p["p50"] != 500 || p["p99.9"] != 999 || p["max"] != 1000 {
		t.Fatalf("percentiles = %v", p)
	}
	for _, d := range []time.Duration{0, time.Nanosecond, 9999 * time.Microsecond, 10001 * time.Microsecond, 99999 * time.Microsecond, 100001 * time.Microsecond, 1000099 * time.Microsecond, 24*time.Hour + time.Microsecond, 1<<63 - 1} {
		h = benchHistogram{}
		h.add(d)
		h.add(1<<63 - 1)
		got := h.percentiles()["p50"]
		if got < millis(d) || got > millis(d)*1.001 {
			t.Fatalf("p50 for %v = %f", d, got)
		}
	}
}

// 同一终端用户可以有多条独立会话。用户归属集中时仍须为每个建会话动作生成独立幂等键。
func TestBenchHotUserKeepsSeparateSessions(t *testing.T) {
	t.Setenv("YANSHI_KEY", "")
	var lock sync.Mutex
	users := map[string]int{}
	keys := map[string]bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			User string `json:"end_user"`
			Key  string `json:"idempotency_key"`
		}
		if r.URL.Path != "/v2/sessions" || json.NewDecoder(r.Body).Decode(&req) != nil || req.User == "" || req.Key == "" {
			t.Error("invalid session setup")
		}
		lock.Lock()
		users[req.User]++
		keys[req.Key] = true
		lock.Unlock()
		// 只检查建立阶段。主动拒绝，确保后续不会进入订阅或请求发送。
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	out := filepath.Join(t.TempDir(), "report.json")
	args := []string{"-servers", server.URL, "-sessions", "6", "-reuse-sessions", "-duration", "10ms", "-rate", "100", "-out", out}
	for _, n := range []string{"-1", "7"} {
		if err := benchCmd(append(args, "-users", n)); err == nil {
			t.Fatalf("accepted -users %s", n)
		}
	}
	if err := benchCmd(append(args, "-users", "2")); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	var report struct{ Parameters struct{ Users int } }
	if json.Unmarshal(raw, &report) != nil || report.Parameters.Users != 2 {
		t.Fatal("user distribution missing from report")
	}
	lock.Lock()
	defer lock.Unlock()
	if len(keys) != 6 || len(users) != 2 {
		t.Fatalf("keys=%d users=%d", len(keys), len(users))
	}
	for _, n := range users {
		if n != 3 {
			t.Fatalf("unbalanced sessions: %d", n)
		}
	}
}
