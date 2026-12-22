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
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/artifact"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/model/echo"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue/memqueue"
)

// blocking 一直阻塞到 ctx 取消，用于验证中断会取消进行中的模型调用。
// 期间持续发布增量：增量是尽力而为的，订阅晚于某次发布时会错过它。
type blocking struct{ canceled chan struct{} }

func (b *blocking) Generate(ctx context.Context, _ *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		onDelta(model.Delta{Text: "thinking"})
		select {
		case <-ctx.Done():
			close(b.canceled)
			return nil, ctx.Err()
		case <-t.C:
		}
	}
}

func setup(t *testing.T) (*httptest.Server, *blocking) {
	t.Helper()
	agents, err := agentdef.NewRegistry(
		&agentdef.Def{Name: "echo", Version: "1", Model: "echo/any"},
		&agentdef.Def{Name: "slow", Version: "1", Model: "block/any"},
	)
	if err != nil {
		t.Fatal(err)
	}
	clk := clock.Real{}
	mlog, queue := memlog.New(), memqueue.New(clk)
	store := &session.Store{Log: mlog, Waking: mlog.Waking(queue), IDs: ids.Random(), Clock: clk}
	bus := live.NewMemBus()
	blk := &blocking{canceled: make(chan struct{})}
	gw := model.NewGateway()
	gw.Register("echo", echo.Provider{})
	gw.Register("block", blk)

	svc := &service.Service{Store: store, Agents: agents}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for _, id := range []string{"w1", "w2"} {
		w := runtime.New(runtime.Config{ID: id, Schedules: svc, Store: store, Queue: queue, Agents: agents, Model: gw,
			ExecutionDecider: stdloop.Loop{Model: gw},
			Catalog:          &capability.Catalog{Local: capability.NewRegistry()}, Live: bus, IdleWait: 5 * time.Millisecond})
		go w.Run(ctx)
	}
	arts := &artifact.Service{Meta: artifact.NewMemMeta(), Blobs: artifact.NewMemBlobs(), IDs: ids.Random(), Clock: clk, MaxSize: 1 << 20}
	srv := httptest.NewServer((&httpapi.Server{Service: svc, Live: bus, Artifacts: arts}).Handler())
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

func createSession(t *testing.T, srv *httptest.Server, agent string) string {
	var res struct {
		SessionID string `json:"session_id"`
	}
	if code := post(t, srv.URL+"/v1/sessions", map[string]string{"business_line": "bl", "end_user": "u", "agent": agent}, &res); code != http.StatusCreated {
		t.Fatalf("create: %d", code)
	}
	return res.SessionID
}

type sseItem struct {
	kind      string
	id        string
	event     *v1.Event
	delta     string
	live      live.Delta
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
			if cur.kind == "event" {
				cur.event = &v1.Event{}
				if err := protojson.Unmarshal(data, cur.event); err != nil {
					t.Fatal(err)
				}
			} else if cur.kind == "stream_cancelled" {
				cur.cancelled = &v1.StreamCancelled{}
				if err := protojson.Unmarshal(data, cur.cancelled); err != nil {
					t.Fatal(err)
				}
			} else if cur.kind == "delta" {
				if err := json.Unmarshal(data, &cur.live); err != nil {
					t.Fatal(err)
				}
				cur.delta = cur.live.Text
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

func TestRunStreamsAndCompletes(t *testing.T) {
	srv, _ := setup(t)
	sid := createSession(t, srv, "echo")
	var sub struct {
		RunID   string `json:"run_id"`
		Steered bool   `json:"steered"`
	}
	if code := post(t, srv.URL+"/v1/sessions/"+sid+"/inputs", map[string]string{"text": "你好"}, &sub); code != http.StatusAccepted || sub.Steered {
		t.Fatalf("submit: %d %+v", code, sub)
	}
	items := readSSE(t, srv.URL+"/v1/sessions/"+sid+"/stream", nil, func(i sseItem) bool {
		return i.event.GetRunCompleted() != nil
	})
	var text string
	for _, i := range items {
		if m := i.event.GetAssistantMessage(); m != nil {
			text = model.Text(m.GetContent())
		}
	}
	if text != "echo: 你好" {
		t.Fatalf("assistant text = %q", text)
	}

	// 断线续传：从第 2 个事件之后继续，必须恰好补齐其余已提交事件。
	resumed := readSSE(t, srv.URL+"/v1/sessions/"+sid+"/stream", http.Header{"Last-Event-ID": {"2"}}, func(i sseItem) bool {
		return i.event.GetRunCompleted() != nil
	})
	if first := resumed[0]; first.event.GetSeq() != 3 {
		t.Fatalf("resumed stream starts at seq %d, want 3", first.event.GetSeq())
	}
}

func TestInterruptCancelsInFlightModelCall(t *testing.T) {
	srv, blk := setup(t)
	sid := createSession(t, srv, "slow")
	var sub struct {
		RunID string `json:"run_id"`
	}
	post(t, srv.URL+"/v1/sessions/"+sid+"/inputs", map[string]string{"text": "hi"}, &sub)

	var first live.Delta
	readSSE(t, srv.URL+"/v1/sessions/"+sid+"/stream", nil, func(i sseItem) bool {
		if i.delta == "thinking" && first.Generation == 0 {
			first = i.live
			if i.id != "" || first.Generation == 0 || first.ChunkSeq == 0 || first.StreamID != sub.RunID {
				t.Fatalf("SSE 增量 = %+v，id = %q", first, i.id)
			}
			if code := post(t, srv.URL+"/v1/sessions/"+sid+"/runs/"+sub.RunID+"/interrupt", struct{}{}, nil); code != http.StatusNoContent {
				t.Fatalf("interrupt: %d", code)
			}
		}
		if got := i.cancelled; got != nil {
			if i.id != "" || got.GetStreamId() != first.StreamID || got.GetGeneration() != first.Generation ||
				got.GetCancelId() != first.Cancel("interrupted").CancelID || got.GetReason() != "interrupted" {
				t.Fatalf("SSE 取消 = %v，id = %q", got, i.id)
			}
			return true
		}
		return false
	})
	select {
	case <-blk.canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("model call was not canceled after interrupt")
	}

	var st struct {
		Runs []struct {
			Status string `json:"status"`
		} `json:"runs"`
	}
	resp, err := http.Get(srv.URL + "/v1/sessions/" + sid)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_ = json.NewDecoder(resp.Body).Decode(&st)
	if len(st.Runs) != 1 || st.Runs[0].Status != "interrupted" {
		t.Fatalf("runs = %+v", st.Runs)
	}
}

func TestErrors(t *testing.T) {
	srv, _ := setup(t)
	if code := post(t, srv.URL+"/v1/sessions", map[string]string{"business_line": "bl", "end_user": "u", "agent": "nope"}, nil); code != http.StatusBadRequest {
		t.Fatalf("unknown agent: %d", code)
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
		MimeType      string `json:"mime_type"`
		Size          int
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

	// 无法解析的 ID（含旧格式的无版本 ID）不可能指向任何对象，按不存在返回 404，不能是 500（ADR-0051）。
	for path, want := range map[string]int{"/v1/artifacts/art_missing": 404, "/v1/artifacts/art_missing/meta": 404,
		"/v1/artifacts/art_v9_000_x/meta": 404, "/v1/sessions/ses_legacy": 404, "/v1/sessions/ses_v1_100_000_x": 404} {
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
