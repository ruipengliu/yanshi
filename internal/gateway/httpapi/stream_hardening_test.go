package httpapi

import (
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
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type trackingDeadlineWriter struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (w *trackingDeadlineWriter) SetWriteDeadline(d time.Time) error {
	w.deadlines = append(w.deadlines, d)
	return nil
}

func TestSSEDeltaIncludesV2Fields(t *testing.T) {
	rec := &trackingDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
	sink := sseSink{w: rec, f: rec, rc: http.NewResponseController(rec), writeTimeout: 15 * time.Second}
	err := sink.Delta(live.Delta{
		SessionID: "ses_1",
		ExecID:    "exec_42",
		ExecEpoch: 3,
		Text:      "hi",
	})
	if err != nil {
		t.Fatalf("Delta: %v", err)
	}
	if err := sink.Ping(); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if err := sink.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if len(rec.deadlines) != 3 {
		t.Fatalf("SetWriteDeadline calls = %d, want 3", len(rec.deadlines))
	}
	for i, dl := range rec.deadlines {
		if time.Until(dl) <= 0 || time.Until(dl) > 16*time.Second {
			t.Fatalf("deadline[%d] out of range: %v", i, dl)
		}
	}
	line, ok := strings.CutPrefix(strings.Split(rec.Body.String(), "\n")[1], "data: ")
	if !ok {
		t.Fatalf("unexpected SSE output: %q", rec.Body.String())
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(line), &payload); err != nil {
		t.Fatalf("unmarshal delta: %v", err)
	}
	_, hasRun := payload["run_id"]
	_, hasAttempt := payload["attempt"]
	_, hasSnakeExec := payload["exec_id"]
	if payload["execId"] != "exec_42" || payload["execEpoch"] != "3" || hasRun || hasAttempt || hasSnakeExec {
		t.Fatalf("unexpected canonical LiveDelta payload: %+v", payload)
	}
	var protoDelta v1.LiveDelta
	if err := protojson.Unmarshal([]byte(line), &protoDelta); err != nil {
		t.Fatalf("protojson.Unmarshal LiveDelta: %v", err)
	}
	if protoDelta.GetSessionId() != "ses_1" || protoDelta.GetExecId() != "exec_42" || protoDelta.GetExecEpoch() != 3 || protoDelta.GetText() != "hi" {
		t.Fatalf("unexpected decoded LiveDelta: %+v", &protoDelta)
	}
}

func TestDeadlineReaderTimesOutSlowUpload(t *testing.T) {
	errCh := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dr := newDeadlineReader(w, r.Body, 40*time.Millisecond)
		_, err := io.ReadAll(dr)
		errCh <- err
	}))
	defer srv.Close()

	pr, pw := io.Pipe()
	defer pw.Close()
	go func() {
		_, _ = pw.Write([]byte("chunk1"))
		// 保持写端打开但不继续发送，模拟 slow-loris 上传停滞。
		time.Sleep(300 * time.Millisecond)
	}()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL, pr)
	go func() {
		resp, err := srv.Client().Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected read deadline timeout error for stalled upload")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stalled upload did not time out")
	}
}

func TestDeadlineReaderRefreshesOnChunk(t *testing.T) {
	rec := httptest.NewRecorder()
	src := io.NopCloser(strings.NewReader("hello streaming upload"))
	dr := newDeadlineReader(rec, src, 50*time.Millisecond)
	data, err := io.ReadAll(dr)
	if err != nil || string(data) != "hello streaming upload" {
		t.Fatalf("got %q err=%v", data, err)
	}
	_ = dr.Close()
}

func TestOutboxWaitMSLongPoll(t *testing.T) {
	cores := memstore.New(memstore.Options{}).CoreStores()
	srv := &Server{
		Outbox:        cores.Outbox,
		OutboxWait:    200 * time.Millisecond,
		OutboxRecheck: 25 * time.Millisecond,
	}
	req := outbox.Request{BusinessLine: "demo", Limit: 10, Kinds: []outbox.Kind{outbox.OutputDelivered}}
	req, err := req.Normalize()
	if err != nil {
		t.Fatal(err)
	}

	// wait_ms 缺省或为 0 时立即返回空页。
	start := time.Now()
	page, err := srv.readOutboxWithWait(t.Context(), req, 0)
	if err != nil || len(page.Events) != 0 || time.Since(start) > 50*time.Millisecond {
		t.Fatalf("immediate read: events=%d err=%v elapsed=%v", len(page.Events), err, time.Since(start))
	}

	// wait_ms 被 OutboxWait 封顶。
	r := httptest.NewRequest(http.MethodGet, "/v1/outbox/partitions/h/events?wait_ms=999999999", nil)
	if w, err := srv.parseOutboxWait(r); err != nil || w != 200*time.Millisecond {
		t.Fatalf("capped wait = %v err=%v", w, err)
	}
	rOverflow := httptest.NewRequest(http.MethodGet, "/v1/outbox/partitions/h/events?wait_ms=99999999999999999999", nil)
	if _, err := srv.parseOutboxWait(rOverflow); err == nil {
		t.Fatal("expected error for overflowing wait_ms")
	}
	rBad := httptest.NewRequest(http.MethodGet, "/v1/outbox/partitions/h/events?wait_ms=-1", nil)
	if _, err := srv.parseOutboxWait(rBad); err == nil {
		t.Fatal("expected error for negative wait_ms")
	}

	// 异步写入后应由订阅通知立即唤醒并返回新事件。
	type pollRes struct {
		page outbox.Page
		err  error
	}
	done := make(chan pollRes, 1)
	go func() {
		p, err := srv.readOutboxWithWait(t.Context(), req, 200*time.Millisecond)
		done <- pollRes{page: p, err: err}
	}()
	time.Sleep(20 * time.Millisecond)
	ev := outbox.Envelope{
		EnvelopeID:   outbox.ID("ses_v1_000_000_w", 1, outbox.OutputDelivered),
		BusinessLine: "demo", EndUser: "u1", SessionID: "ses_v1_000_000_w",
		Seq: 1, Kind: outbox.OutputDelivered, ExecID: "exec-w",
		ProposalID: "prop-w", EffectID: "eff-w",
	}
	if _, err := cores.SessionTx.Transact(context.Background(), storage.Scope{SessionID: ev.SessionID, BusinessLine: ev.BusinessLine, EndUser: ev.EndUser}, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			Outbox: []outbox.Envelope{ev},
			Events: []*v1.Event{{
				Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: ev.BusinessLine, EndUser: ev.EndUser}},
			}},
		}, nil
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("readOutboxWithWait: %v", res.err)
		}
		if len(res.page.Events) != 1 || res.page.Events[0].ExecID != "exec-w" {
			t.Fatalf("unexpected events: %+v", res.page.Events)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for long-poll wakeup")
	}
}
