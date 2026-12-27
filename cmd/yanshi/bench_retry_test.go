package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

// 第一次提交已完整到达服务器，但回包前连接被切断。备用节点只能收到同一个输入 ID。
func TestBenchRetryBindsInputID(t *testing.T) {
	first, next := make(chan string, 1), make(chan string, 1)
	readID := func(r *http.Request) string {
		var req struct {
			InputID string `json:"input_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		return req.InputID
	}
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first <- readID(r)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}))
	defer primary.Close()
	signals := make(chan benchSignal, 1)
	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next <- readID(r)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{"exec_id": "once", "duplicate": true})
		signals <- benchSignal{execID: "once", status: "completed", at: time.Now()}
	}))
	defer backup.Close()
	rec := &benchRecorder{start: time.Now(), duration: time.Minute}
	u := benchUser{urls: []string{primary.URL, backup.URL}, signals: signals, rec: rec, timeout: 2 * time.Second, sid: "s"}
	u.runOne(rec.start)
	if len(first) != 1 || len(next) != 1 || rec.result(1, 2).Runs["completed"] != 1 {
		t.Fatalf("requests=%d/%d results=%v", len(first), len(next), rec.result(1, 2).Runs)
	}
	res := rec.result(1, 2)
	if res.Window.Retries != 1 || res.Window.DuplicateReceipts != 1 || res.Minutes[0].Retries != 1 || res.Minutes[0].Runs["completed"] != 1 {
		t.Fatalf("unexpected retry accounting: %+v", res.Window)
	}
	if id := <-first; id == "" || id != <-next {
		t.Fatal("retry dropped or replaced input identity")
	}
}

func TestBenchRetryBindsSessionKey(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	keys := make(chan string, 2)
	read := func(r *http.Request) {
		var req kernel.CreateSessionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.EndUser != "u" || req.TargetID != "bench" {
			t.Error("unexpected session creation")
		}
		keys <- req.IdempotencyKey
	}
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		read(r)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}))
	defer primary.Close()
	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/sessions":
			read(r)
			_ = json.NewEncoder(w).Encode(kernel.SessionResponse{SessionID: "original"})
		case "/v2/sessions/original/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Error(err)
			}
			<-r.Context().Done()
		default:
			t.Error("unexpected subscription")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer backup.Close()
	defer cancel()
	var followers sync.WaitGroup
	u := benchUser{urls: []string{primary.URL, backup.URL}, target: "bench", endUser: "u", rec: &benchRecorder{}, timeout: 3 * time.Second, followers: &followers}
	u.prepare(ctx)
	cancel()
	followers.Wait()
	if u.setupErr != nil || u.sid != "original" || len(keys) != 2 {
		t.Fatalf("setup err=%v matched=%v calls=%d", u.setupErr, u.sid == "original", len(keys))
	}
	if first := <-keys; first == "" || first != <-keys {
		t.Fatal("retried without the session creation key")
	}
}

func TestBenchRetryPreservesRejections(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		want   string
	}{
		{"invalid_receipt", 202, "failed"},
		{"forbidden", 403, "failed"},
		{"busy", 429, "429"},
		{"unavailable", 503, "503"},
		{"timeout", 504, "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(struct{}{})
			}))
			defer primary.Close()
			backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Error("replayed rejected or invalid input")
				w.WriteHeader(http.StatusBadRequest)
			}))
			defer backup.Close()
			rec := &benchRecorder{start: time.Now(), duration: time.Minute}
			u := benchUser{urls: []string{primary.URL, backup.URL}, rec: rec, timeout: 2 * time.Second, sid: "s"}
			u.runOne(rec.start)
			res := rec.result(1, 2)
			if res.Window.Retries != 0 || res.Runs[tc.want] != 1 || res.Window.Planned != 1 {
				t.Fatalf("runs=%v window=%+v", res.Runs, res.Window)
			}
		})
	}
}

func TestBenchDoesNotCreditEarlierOutput(t *testing.T) {
	start := time.Now()
	t0 := start.Add(time.Second)
	signals := make(chan benchSignal, 3)
	signals <- benchSignal{execID: "r", status: "completed", at: t0.Add(-time.Millisecond)}
	signals <- benchSignal{execID: "r", delta: true, at: t0.Add(2 * time.Millisecond)}
	signals <- benchSignal{execID: "r", status: "completed", at: t0.Add(10 * time.Millisecond)}
	close(signals)
	r := &benchRecorder{start: start, duration: time.Minute, firstOutput: true}
	r.wait(t.Context(), "r", t0, benchRun{submitted: t0}, signals)
	res := r.result(1, 1)
	if res.Runs["completed"] != 1 || res.ScheduledLatencyMs["p99"] != 10 || res.TTFTMs["p99"] != 2 {
		t.Fatalf("earlier output affected later submission: runs=%v latency=%v ttft=%v", res.Runs, res.ScheduledLatencyMs, res.TTFTMs)
	}
}

func TestBenchDoesNotCreditSteeredInput(t *testing.T) {
	signals := make(chan benchSignal, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(kernel.SubmitInputResponse{ExecID: "existing", Steered: true})
		signals <- benchSignal{execID: "existing", status: "completed", at: time.Now()}
	}))
	defer server.Close()
	r := &benchRecorder{start: time.Now(), duration: time.Minute, firstOutput: true}
	u := benchUser{urls: []string{server.URL}, signals: signals, rec: r, timeout: time.Second, sid: "s"}
	u.runOne(r.start)
	res := r.result(1, 1)
	if res.Runs["steered"] != 1 || res.Window.Planned != 1 || res.Window.Failed != 1 || res.SuccessRate != 0 || len(res.ScheduledLatencyMs) != 0 {
		t.Fatalf("credited unbound reply: runs=%v window=%+v", res.Runs, res.Window)
	}
}
