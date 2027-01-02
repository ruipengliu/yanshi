package httpapi_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type blockingDecider struct {
	mu       sync.Mutex
	canceled chan struct{}
	closed   bool
}

func (b *blockingDecider) markCanceled() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		close(b.canceled)
	}
}

func newTestDeciderServer(t *testing.T) (*httptest.Server, *blockingDecider) {
	t.Helper()
	blk := &blockingDecider{canceled: make(chan struct{})}
	profile := decider.StandardProfile(decider.TierL0Mediated)
	mux := http.NewServeMux()
	mux.Handle("POST /negotiate", profile.HTTPHandler())
	mux.HandleFunc("POST /echo/decide", func(w http.ResponseWriter, r *http.Request) {
		var req v1.DecideRequest
		raw, _ := io.ReadAll(r.Body)
		if err := protojson.Unmarshal(raw, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var text string
		for _, e := range req.GetNewFacts() {
			if ia := e.GetInputAccepted(); ia != nil {
				for _, b := range ia.GetInput() {
					if tx := b.GetText(); tx != nil {
						text += tx.GetText()
					}
				}
			}
		}
		reply := "echo: " + text
		params := []byte(`{"text":` + mustJSONString(reply) + `}`)
		digest, _ := jcs.ParamsSHA256(params)
		prop := &v1.Proposal{
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ProposalId:       "prop_" + req.GetExecId(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			Intents: []*v1.EffectIntent{{
				IntentId:          "out_" + req.GetExecId(),
				Kind:              v1.EffectKind_EFFECT_KIND_OUTPUT,
				CapabilityId:      "output",
				CapabilityVersion: "v1",
				Recipient:         "end_user",
				Resource:          "output://end_user/out_1",
				ParamsJson:        params,
				SafetyProjection: &v1.SafetyProjection{
					Recipient:     "end_user",
					PayloadSha256: digest,
					Texts:         []string{reply},
				},
			}},
		}
		b, _ := protojson.Marshal(prop)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})
	mux.HandleFunc("POST /slow/decide", func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.Header().Set("Content-Type", decider.ContentTypeNDJSON)
		w.WriteHeader(http.StatusOK)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			_, _ = w.Write([]byte(`{"delta":{"text":"thinking"}}` + "\n"))
			if flusher != nil {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
				blk.markCanceled()
				return
			case <-ticker.C:
			}
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, blk
}

func mustJSONString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func setup(t *testing.T) (*httptest.Server, *blockingDecider) {
	t.Helper()
	decSrv, blk := newTestDeciderServer(t)
	targets, err := target.NewRegistry(
		&target.Target{
			BusinessLine: "bl", ID: "echo", Version: "1", Default: true,
			Decider: target.DeciderEndpoint{URL: decSrv.URL, NegotiatePath: "/negotiate", DecidePath: "/echo/decide", Streaming: true, Timeout: 5 * time.Second},
		},
		&target.Target{
			BusinessLine: "bl", ID: "slow", Version: "1",
			Decider: target.DeciderEndpoint{URL: decSrv.URL, NegotiatePath: "/negotiate", DecidePath: "/slow/decide", Streaming: true, Timeout: 5 * time.Second},
		},
		&target.Target{
			BusinessLine: "demo", ID: "echo", Version: "1", Default: true,
			Decider: target.DeciderEndpoint{URL: decSrv.URL, NegotiatePath: "/negotiate", DecidePath: "/echo/decide", Streaming: true, Timeout: 5 * time.Second},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	clk := clock.Real{}
	bus := live.NewMemBus()
	stores := wiring.Memory(clk)
	k := wiring.New(stores, wiring.Options{
		Clock:         clk,
		Targets:       targets,
		HTTPClient:    decSrv.Client(),
		Blobs:         artifact.NewMemBlobs(),
		Observability: wiring.ObservabilityOptions{Live: bus},
	})
	k.Artifacts.MaxSize = 1 << 20
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for _, id := range []string{"w1", "w2"} {
		cfg := k.WorkerConfig(id, workqueue.Pool{}, nil)
		cfg.IdleWait = 5 * time.Millisecond
		w := runtime.New(cfg)
		go w.Run(ctx)
	}
	srv := httptest.NewServer((&httpapi.Server{
		Service:   k.Service,
		Targets:   targets,
		Live:      bus,
		Artifacts: k.Artifacts,
	}).Handler())
	t.Cleanup(srv.Close)
	return srv, blk
}

func post(t *testing.T, url string, body any, out any) int {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil {
		_ = json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode
}

func createSession(t *testing.T, srv *httptest.Server, targetID string) string {
	var res struct {
		SessionID string `json:"sessionId"`
	}
	if code := post(t, srv.URL+"/v1/sessions", map[string]string{"businessLine": "bl", "endUser": "u", "targetId": targetID}, &res); code != http.StatusCreated {
		t.Fatalf("create: %d", code)
	}
	return res.SessionID
}

type sseItem struct {
	kind      string
	id        string
	event     *v1.Event
	delta     string
	live      *v1.LiveDelta
	cancelled *v1.StreamCancelled
}

// readSSE 读取流直到 stop 返回 true。
func readSSE(t *testing.T, url string, header http.Header, stop func(sseItem) bool) []sseItem {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	for k, v := range header {
		req.Header[k] = v
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var items []sseItem
	var cur sseItem
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "event: "):
			cur.kind = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "id: "):
			cur.id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "data: "):
			data := []byte(strings.TrimPrefix(line, "data: "))
			switch cur.kind {
			case "event":
				cur.event = &v1.Event{}
				if err := protojson.Unmarshal(data, cur.event); err != nil {
					t.Fatal(err)
				}
			case "stream_cancelled":
				cur.cancelled = &v1.StreamCancelled{}
				if err := protojson.Unmarshal(data, cur.cancelled); err != nil {
					t.Fatal(err)
				}
			case "delta":
				cur.live = &v1.LiveDelta{}
				if err := protojson.Unmarshal(data, cur.live); err != nil {
					t.Fatal(err)
				}
				cur.delta = cur.live.GetText()
			}
		case line == "":
			if cur.kind != "" {
				items = append(items, cur)
				if stop(cur) {
					return items
				}
			}
			cur = sseItem{}
		}
	}
	t.Fatalf("stream ended before stop condition: %v", sc.Err())
	return nil
}

func TestExecutionStreamsAndCompletes(t *testing.T) {
	srv, _ := setup(t)
	sid := createSession(t, srv, "echo")
	var sub struct {
		ExecID  string `json:"execId"`
		Steered bool   `json:"steered"`
	}
	if code := post(t, srv.URL+"/v1/sessions/"+sid+"/inputs", map[string]string{"text": "你好"}, &sub); code != http.StatusAccepted || sub.Steered || sub.ExecID == "" {
		t.Fatalf("submit: %d %+v", code, sub)
	}
	items := readSSE(t, srv.URL+"/v1/sessions/"+sid+"/stream", nil, func(i sseItem) bool {
		return i.event.GetEffectDispatched().GetOutput() != nil
	})
	var deliveredParams string
	for _, i := range items {
		if out := i.event.GetEffectDispatched().GetOutput(); out != nil {
			deliveredParams = string(out.GetParamsJson())
		}
	}
	if !strings.Contains(deliveredParams, "echo: 你好") {
		t.Fatalf("output delivered = %q", deliveredParams)
	}

	resumed := readSSE(t, srv.URL+"/v1/sessions/"+sid+"/stream", http.Header{"Last-Event-ID": {"2"}}, func(i sseItem) bool {
		return i.event.GetEffectDispatched().GetOutput() != nil
	})
	if first := resumed[0]; first.event.GetSeq() != 3 {
		t.Fatalf("resumed stream starts at seq %d, want 3", first.event.GetSeq())
	}
}

func TestInterruptCancelsInFlightDeciderCall(t *testing.T) {
	srv, blk := setup(t)
	sid := createSession(t, srv, "slow")
	var sub struct {
		ExecID string `json:"execId"`
	}
	post(t, srv.URL+"/v1/sessions/"+sid+"/inputs", map[string]string{"text": "hi"}, &sub)

	var first *v1.LiveDelta
	readSSE(t, srv.URL+"/v1/sessions/"+sid+"/stream", nil, func(i sseItem) bool {
		if i.delta == "thinking" && first.GetGeneration() == 0 {
			first = i.live
			if i.id != "" || first.GetGeneration() == 0 || first.GetChunkSeq() == 0 || first.GetStreamId() != sub.ExecID {
				t.Fatalf("SSE 增量 = %+v，id = %q", first, i.id)
			}
			if code := post(t, srv.URL+"/v1/sessions/"+sid+"/executions/"+sub.ExecID+"/interrupt", struct{}{}, nil); code != http.StatusNoContent {
				t.Fatalf("interrupt: %d", code)
			}
		}
		if got := i.cancelled; got != nil {
			wantCancelID := live.Delta{StreamID: first.GetStreamId(), Generation: first.GetGeneration()}.Cancel("interrupted").CancelID
			if i.id != "" || got.GetStreamId() != first.GetStreamId() || got.GetGeneration() != first.GetGeneration() ||
				got.GetCancelId() != wantCancelID || got.GetReason() != "interrupted" {
				t.Fatalf("SSE 取消 = %v，id = %q", got, i.id)
			}
			return true
		}
		return false
	})
	select {
	case <-blk.canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("decider call was not canceled after interrupt")
	}

	var st struct {
		Executions []struct {
			Status string `json:"status"`
		} `json:"executions"`
	}
	resp, err := http.Get(srv.URL + "/v1/sessions/" + sid)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_ = json.NewDecoder(resp.Body).Decode(&st)
	if len(st.Executions) != 1 || st.Executions[0].Status != "interrupted" {
		t.Fatalf("executions = %+v", st.Executions)
	}
}

func TestErrors(t *testing.T) {
	srv, _ := setup(t)
	if code := post(t, srv.URL+"/v1/sessions", map[string]string{"businessLine": "bl", "endUser": "u", "targetId": "nope"}, nil); code != http.StatusBadRequest {
		t.Fatalf("unknown target: %d", code)
	}
	if code := post(t, srv.URL+"/v1/sessions/missing/inputs", map[string]string{"text": "x"}, nil); code != http.StatusNotFound {
		t.Fatalf("missing session: %d", code)
	}
}

func TestArtifacts(t *testing.T) {
	srv, _ := setup(t)
	sid := createSession(t, srv, "echo")
	data := []byte("周一例会纪要")
	resp, err := http.Post(srv.URL+"/v1/sessions/"+sid+"/artifacts?name=notes.txt", "application/octet-stream", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		ID, URI, Name string
		MimeType      string `json:"mimeType"`
		Size          int    `json:"size,string"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&m)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || m.URI != "artifact://"+m.ID || m.Size != len(data) || !strings.HasPrefix(m.MimeType, "text/plain") {
		t.Fatalf("upload: %d %+v", resp.StatusCode, m)
	}

	resp, err = http.Get(srv.URL + "/v1/artifacts/" + m.ID)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Equal(got, data) || resp.Header.Get("X-Yanshi-Session") != sid || !strings.Contains(resp.Header.Get("Content-Disposition"), "notes.txt") {
		t.Fatalf("download: %q headers %v", got, resp.Header)
	}

	var list struct {
		Artifacts []struct{ ID string } `json:"artifacts"`
	}
	r2, _ := http.Get(srv.URL + "/v1/sessions/" + sid + "/artifacts")
	_ = json.NewDecoder(r2.Body).Decode(&list)
	r2.Body.Close()
	if len(list.Artifacts) != 1 || list.Artifacts[0].ID != m.ID {
		t.Fatalf("list = %+v", list)
	}

	for path, want := range map[string]int{
		"/v1/artifacts/art_missing":       404,
		"/v1/artifacts/art_missing/meta":  404,
		"/v1/artifacts/art_v9_000_x/meta": 404,
		"/v1/sessions/ses_legacy":         404,
		"/v1/sessions/ses_v1_100_000_x":   404,
	} {
		r, _ := http.Get(srv.URL + path)
		r.Body.Close()
		if r.StatusCode != want {
			t.Fatalf("%s: %d", path, r.StatusCode)
		}
	}
	r3, _ := http.Post(srv.URL+"/v1/sessions/"+sid+"/artifacts?name=big", "", bytes.NewReader(make([]byte, 2<<20)))
	r3.Body.Close()
	if r3.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize upload: %d", r3.StatusCode)
	}
	r4, _ := http.Post(srv.URL+"/v1/sessions/missing/artifacts?name=x", "", strings.NewReader("x"))
	r4.Body.Close()
	if r4.StatusCode != http.StatusNotFound {
		t.Fatalf("upload to missing session: %d", r4.StatusCode)
	}
}
