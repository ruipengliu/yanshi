package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestBenchDevTokenRenewal(t *testing.T) {
	key, err := auth.GenerateDevKey("demo", "demo-1")
	if err != nil {
		t.Fatal(err)
	}
	line, err := key.Public()
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewJWT("yanshi", clock.Real{}, line)
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		u := &benchUser{endUser: "bench-0"}
		u.useSigningKey(key)
		for _, delay := range []time.Duration{0, time.Hour} {
			time.Sleep(delay)
			token, err := u.token(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			p, err := verifier.Verify(token)
			if err != nil || p.BusinessLine != u.businessLine || p.EndUser != u.endUser || time.Until(p.Expires) != time.Hour {
				t.Fatal("压测令牌未通过开发业务线验签或未按期续签")
			}
		}
	})
}

func TestBenchStreamReconnect(t *testing.T) {
	for _, tc := range []struct {
		name, tail, node string
		failures         int
	}{
		{"expired", "event: token_expired\ndata: {}\n\n", "/a", 0},
		{"EOF", "", "/b", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				if auth.BearerToken(r) == "first" {
					fmt.Fprint(w, "id: 42\nevent: event\ndata: "+`{"session_id":"s","seq":"42","session_created":{}}`+"\n\n", tc.tail)
					return
				}
				if r.URL.Path != tc.node+"/v2/sessions/s/stream" || r.Header.Get("Last-Event-ID") != "42" || auth.BearerToken(r) != "next" {
					t.Error("续接节点、游标或令牌错误")
				}
				cancel()
			}))
			defer srv.Close()
			u := &benchUser{urls: []string{srv.URL + "/a", srv.URL + "/b"}, rec: &benchRecorder{}}
			token := "first"
			u.token = func(context.Context) (string, error) {
				current := token
				token = "next"
				return current, nil
			}
			start := time.Now()
			u.follow(ctx, "s", nil, nil)
			if ctx.Err() != context.Canceled || time.Since(start) < 200*time.Millisecond || u.rec.errs["stream"] != tc.failures {
				t.Fatalf("续接或退避异常，stream 故障次数 %d", u.rec.errs["stream"])
			}
		})
	}
}

func TestBenchFirstBodyDelta(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, delta := range []string{
			`{"session_id":"s","exec_id":"r","reasoning":"思考"}`,
			`{"session_id":"s","exec_id":"r","text":""}`,
			`{"session_id":"s","exec_id":"r","end":true}`,
			`{"session_id":"s","exec_id":"r","text":"正文"}`,
		} {
			fmt.Fprintf(w, "event: delta\ndata: %s\n\n", delta)
		}
	}))
	defer srv.Close()
	u := &benchUser{}
	out := make(chan benchSignal, 8)
	var last uint64
	_ = u.followOnce(context.Background(), &kernel.Client{BaseURL: srv.URL}, "s", &last, out, make(chan struct{}, 1))
	if len(out) != 1 {
		t.Fatalf("body signals: %d", len(out))
	}
	if got := <-out; got.execID != "r" || !got.delta {
		t.Fatalf("signal: %+v", got)
	}
}

func TestBenchFailureAccounting(t *testing.T) {
	start := time.Now()
	r := &benchRecorder{start: start, duration: time.Second}
	r.record(benchRun{submitted: start.Add(-time.Second), status: "completed"})
	for _, status := range []string{"completed", "failed", "timeout", "429", "503"} {
		r.record(benchRun{submitted: start, status: status, ttft: 50 * time.Millisecond, latency: time.Second})
	}
	res := r.result(5, 1)
	if res.SuccessRate != 0.2 || res.TTFTSamples != 1 || res.TTFTMs["p95"] != 50 || res.LatencyMs["p99"] != 1000 {
		t.Fatalf("question result: %+v", res)
	}
}

func TestBenchHTTPFailureClasses(t *testing.T) {
	for _, status := range []int{429, 503, 500} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			fmt.Fprint(w, "private-content")
		}))
		u := &benchUser{urls: []string{srv.URL}}
		_, err := u.gateway(0).SubmitText(t.Context(), "s", "input")
		srv.Close()
		want := "failed"
		if status == 429 || status == 503 {
			want = fmt.Sprint(status)
		}
		if benchFailure(err) != want || err.Error() != fmt.Sprintf("kernel HTTP status %d", status) {
			t.Fatal(err)
		}
	}
	if benchFailure(fmt.Errorf("request: %w", context.DeadlineExceeded)) != "timeout" {
		t.Fatal("timeout classification")
	}
}

func TestBenchSubmissionUsesRunTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer srv.Close()
	r := &benchRecorder{start: time.Now(), duration: time.Minute}
	u := &benchUser{urls: []string{srv.URL}, sid: "s", timeout: 20 * time.Millisecond, rec: r}
	u.runOne(time.Now())
	if got := r.result(1, 1); got.Runs["timeout"] != 1 {
		t.Fatalf("result: %+v", got)
	}
}

func TestBenchWaitIgnoresOtherExecAndKeepsFirstText(t *testing.T) {
	start := time.Now()
	r := &benchRecorder{start: start, duration: time.Minute}
	ch := make(chan benchSignal, 4)
	ch <- benchSignal{execID: "old", delta: true, at: start}
	ch <- benchSignal{execID: "r", delta: true, at: start.Add(50 * time.Millisecond)}
	ch <- benchSignal{execID: "r", delta: true, at: start.Add(100 * time.Millisecond)}
	ch <- benchSignal{execID: "r", status: "completed", at: start.Add(time.Second)}
	r.wait(context.Background(), "r", start, benchRun{submitted: start}, ch)
	if got := r.result(1, 1); got.TTFTMs["p99"] != 50 {
		t.Fatalf("result: %+v", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.wait(ctx, "missing", start, benchRun{submitted: start}, ch)
	if got := r.result(1, 1); got.Runs["timeout"] != 1 {
		t.Fatal("missing timeout")
	}
}

func TestBenchConcurrentArrivalsDoNotWaitForCompletion(t *testing.T) {
	arrived := make(chan struct{}, 2)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-release
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"exec_id": "r"})
	}))
	defer srv.Close()
	var once sync.Once
	defer once.Do(func() { close(release) })
	r := &benchRecorder{start: time.Now(), duration: time.Minute}
	var work sync.WaitGroup
	var users []*benchUser
	for range 2 {
		u := &benchUser{urls: []string{srv.URL}, sid: "s", timeout: time.Second, rec: r, signals: make(chan benchSignal, 1)}
		users = append(users, u)
	}
	start := time.Now()
	plan, err := (benchLoad{duration: 100 * time.Millisecond, rate: 20}).plan(2, false)
	if err != nil {
		t.Fatal(err)
	}
	work.Go(func() { plan.run(users, start, r, &work) })
	for range 2 {
		select {
		case <-arrived:
		case <-time.After(time.Second):
			t.Fatal("arrival waited for previous request")
		}
	}
	once.Do(func() { close(release) })
	for _, u := range users {
		u.signals <- benchSignal{execID: "r", status: "completed", at: time.Now()}
	}
	work.Wait()
}

func TestGatewayBenchUsesGuard(t *testing.T) {
	gw := (cli.Providers{}).Gateway(slog.New(slog.NewTextHandler(io.Discard, nil)), model.Limits{MaxConcurrency: 1}, nil, nil)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	go func() {
		defer close(done)
		_, _ = gw.Generate(context.Background(), &model.Request{Model: "bench/latency=0,ttft=0,turns=0"}, func(model.Delta) {
			once.Do(func() {
				close(started)
				<-release
			})
		})
	}()
	defer func() { close(release); <-done }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first bench call did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	delta := false
	_, err := gw.Generate(ctx, &model.Request{Model: "bench/latency=0,ttft=0,turns=0"}, func(model.Delta) { delta = true })
	if err == nil || delta {
		t.Fatalf("bench bypassed Guard: delta=%t error=%v", delta, err)
	}
}

func TestBenchTerminalEvents(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i, body := range []string{
			`{"output_delivered":{"exec_id":"many"}}`,
			`{"output_delivered":{"exec_id":"many"}}`,
			`{"proposal_accepted":{"exec_id":"many","control_kind":"EXECUTION_CONTROL_KIND_DONE"}}`,
			`{"proposal_accepted":{"exec_id":"empty","control_kind":"EXECUTION_CONTROL_KIND_DONE"}}`,
			`{"proposal_accepted":{"exec_id":"fail","control_kind":"EXECUTION_CONTROL_KIND_FAIL"}}`,
			`{"execution_interrupted":{"exec_id":"stop"}}`,
		} {
			fmt.Fprintf(w, "id: %d\nevent: event\ndata: {\"session_id\":\"s\",\"seq\":%d,%s\n\n", i+1, i+1, body[1:])
		}
	}))
	defer srv.Close()
	out := make(chan benchSignal, 8)
	var last uint64
	_ = (&benchUser{}).followOnce(t.Context(), &kernel.Client{BaseURL: srv.URL}, "s", &last, out, make(chan struct{}, 1))
	if len(out) != 4 {
		t.Fatalf("terminal signal count: %d", len(out))
	}
	for _, want := range []string{"many/completed", "empty/completed", "fail/failed", "stop/interrupted"} {
		got := <-out
		if got.execID+"/"+got.status != want {
			t.Fatalf("signal: %+v, want %s", got, want)
		}
	}
}

// 一秒采样。终态恰好落在窗口右端点时属于收尾。左端点的预热终态计入吞吐。
func TestBenchWindowSeparatesCompletionsAndDrain(t *testing.T) {
	start := time.Unix(100, 0)
	r := &benchRecorder{start: start, duration: time.Second}
	add := func(planned, lag, elapsed int, status string) {
		r.record(benchRun{submitted: start.Add(time.Duration(planned) * time.Millisecond), lag: time.Duration(lag) * time.Millisecond, latency: time.Duration(elapsed) * time.Millisecond, status: status})
	}
	add(-2000, 0, 1000, "completed")
	add(-500, 0, 500, "completed")
	add(-200, 0, 2300, "timeout")
	add(0, 0, 300, "completed")
	add(300, 0, 200, "429")
	add(700, 0, 300, "completed")
	add(800, 400, 200, "completed")
	add(900, 50, 0, "setup_failed")
	add(1000, 0, 100, "completed")
	got := r.result(9, 1)
	want := benchWindow{
		Planned: 5, Started: 3, Completed: 2, Failed: 1, CompletedFromWarmup: 1,
		InFlightAtStart: 2, InFlightAtEnd: 2, LateStarts: 1, LateCompletions: 2, DrainMs: 1100,
	}
	if got.Window != want || got.RunsPerSecond != 2 || got.SuccessRate != 0.6 || got.Runs["completed"] != 3 || got.Runs["setup_failed"] != 1 || got.Runs["timeout"] != 0 {
		t.Fatalf("window=%+v rate=%v runs=%v success=%v", got.Window, got.RunsPerSecond, got.Runs, got.SuccessRate)
	}
	if got.LatencyMs["p99"] != 300 || got.ScheduledLatencyMs["p99"] != 600 || got.ArrivalLagMs["p99"] != 400 {
		t.Fatal("generator delay was lost or counted twice")
	}
	if len(got.Timeline) != 3 || got.Timeline[0].Planned != 5 || got.Timeline[0].InFlight != 2 ||
		got.Timeline[1].InFlight != 1 || got.Timeline[1].Completed != 2 || got.Timeline[2].Failed != 1 || got.Timeline[2].InFlight != 0 {
		t.Fatalf("timeline=%+v", got.Timeline)
	}
}

func TestBenchWindowOverload(t *testing.T) {
	start := time.Unix(100, 0)
	r := &benchRecorder{start: start, duration: 250 * time.Millisecond}
	for i := range 10 {
		r.record(benchRun{submitted: start.Add(time.Duration(i) * 20 * time.Millisecond), latency: time.Second, status: "completed"})
	}
	got := r.result(10, 1)
	if got.RunsPerSecond != 0 || got.SuccessRate != 1 || got.Window.InFlightAtEnd != 10 || got.Window.LateCompletions != 10 || got.Window.DrainMs != 930 {
		t.Fatalf("overload hidden by drain: %+v", got.Window)
	}
}

func TestBenchWindowShortSample(t *testing.T) {
	start := time.Unix(100, 0)
	r := &benchRecorder{start: start, duration: 500 * time.Millisecond}
	r.record(benchRun{submitted: start, latency: 100 * time.Microsecond, status: "completed"})
	got := r.result(1, 1)
	if got.RunsPerSecond != 2 || got.Window.DrainMs != 0 || len(got.Timeline) != 1 || got.Timeline[0].MaxLatencyMs != 0.1 {
		t.Fatalf("subsecond report: %+v", got)
	}
}

func TestBenchPublicReply(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i, id := range []string{"other", "expected"} {
			e := feed.Public(&v2.Event{SessionId: "sid", Seq: uint64(i + 1), Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{ExecId: id}}})
			data, err := protojson.Marshal(e)
			if err != nil {
				t.Error(err)
				return
			}
			fmt.Fprintf(w, "id: %d\nevent: event\ndata: %s\n\n", i+1, data)
		}
		fmt.Fprint(w, "event: token_expired\ndata: {}\n\n")
	}))
	defer srv.Close()
	start := time.Now()
	rec := &benchRecorder{firstOutput: true, start: start, duration: time.Minute}
	u := &benchUser{rec: rec}
	signals := make(chan benchSignal, 2)
	var last uint64
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := u.followOnce(ctx, &kernel.Client{BaseURL: srv.URL}, "sid", &last, signals, nil); err != nil {
		t.Fatal(err)
	}
	rec.wait(ctx, "expected", start, benchRun{submitted: start}, signals)
	res := rec.result(1, 1)
	if res.SuccessEvent != "first_output_delivered" || res.Runs["completed"] != 1 || len(signals) != 0 {
		t.Fatalf("unexpected result %+v", res)
	}
}

// 预热末尾的计划可能直到采样期才被调度。它消耗当期容量，但不能改变当期计划数。
func TestBenchWindowCountsDeferredWarmup(t *testing.T) {
	start := time.Unix(100, 0)
	r := &benchRecorder{start: start, duration: time.Second}
	r.record(benchRun{submitted: start.Add(-time.Millisecond), lag: time.Millisecond, latency: time.Millisecond, status: "completed"})
	r.record(benchRun{submitted: start.Add(-time.Millisecond), lag: 2 * time.Millisecond, latency: 2 * time.Second, status: "timeout"})
	r.record(benchRun{submitted: start, latency: time.Millisecond, status: "completed"})
	got := r.result(3, 1)
	w := got.Window
	raw, err := json.Marshal(w)
	var counts map[string]float64
	if err != nil || json.Unmarshal(raw, &counts) != nil {
		t.Fatal("invalid window report")
	}
	if w.Started != 3 || counts["StartedFromWarmup"] != 2 || w.CompletedFromWarmup != 1 || w.InFlightAtStart != 0 || w.InFlightAtEnd != 1 || w.Planned != 1 || w.Completed != 2 || got.Runs["completed"] != 1 {
		t.Fatalf("window=%+v runs=%v", w, got.Runs)
	}
}
