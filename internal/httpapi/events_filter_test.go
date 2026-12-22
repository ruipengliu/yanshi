package httpapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestPublicEventEndpointsFilterInternalEvents(t *testing.T) {
	e := newAuthzFixture(t)
	st, err := e.api.Service.Load(t.Context(), e.sid)
	if err != nil {
		t.Fatal(err)
	}
	after := st.Seq
	envelope := &v1.EventEnvelope{ExecId: "private-execution", Subject: "private-subject"}
	started := &v1.Event{Envelope: envelope, Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
		ExecId: envelope.ExecId, ExecEpoch: 1, BizVersion: "1",
	}}}
	first := &v1.Event{Envelope: envelope, Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}
	hidden := func(n int) *v1.Event {
		return &v1.Event{Envelope: envelope, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: envelope.ExecId, ExecEpoch: 1, ProposalId: fmt.Sprint("proposal-", n),
			StateRev: uint64(n), ConsumedSeq: after, ExactSnapshot: []byte("private snapshot"),
		}}}
	}
	last := &v1.Event{Envelope: envelope, Payload: &v1.Event_CallEnded{CallEnded: &v1.CallEnded{CallId: "call"}}}
	if err := e.api.Service.Store.Commit(t.Context(), st,
		started, hidden(1), hidden(2), hidden(3), first, hidden(4), last, hidden(5), hidden(6)); err != nil {
		t.Fatal(err)
	}
	visible := []*v1.Event{first, last}
	token := e.token(t, "demo/u1", time.Hour)
	handler := e.api.Handler()
	path := "/v1/sessions/" + e.sid

	checkEvent := func(t *testing.T, data []byte, event *v1.Event) {
		t.Helper()
		got := &v1.Event{}
		if err := protojson.Unmarshal(data, got); err != nil {
			t.Fatalf("decode event %q: %v", data, err)
		}
		want := proto.Clone(event).(*v1.Event)
		want.Envelope = nil
		if !proto.Equal(got, want) {
			t.Fatalf("event = %v, want %v", got, want)
		}
	}

	for _, tc := range []struct {
		name  string
		after uint64
		limit uint64
		want  []*v1.Event
	}{
		{name: "all events", after: after, want: visible},
		{name: "page after first", after: first.Seq, limit: 1, want: []*v1.Event{last}},
		{name: "page across hidden batches", after: after, limit: 2, want: visible},
		{name: "page with hidden tail", after: last.Seq, limit: 1},
		{name: "maximum limit", after: after, limit: ^uint64(0), want: visible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			url := fmt.Sprintf("%s/events?after=%d&limit=%d", path, tc.after, tc.limit)
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			req.Header.Set("Authorization", "Bearer "+token)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			var result struct {
				Events []json.RawMessage `json:"events"`
			}
			err := json.Unmarshal(rec.Body.Bytes(), &result)
			if rec.Code != http.StatusOK || err != nil || result.Events == nil || len(result.Events) != len(tc.want) {
				t.Fatalf("events response %d: %s (%v)", rec.Code, rec.Body, err)
			}
			for i, data := range result.Events {
				checkEvent(t, data, tc.want[i])
			}
		})
	}

	t.Run("stream", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, path+"/stream", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Last-Event-ID", fmt.Sprint(after))
		rec := &cancelOnFlush{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}
		handler.ServeHTTP(rec, req)
		frames := strings.Split(strings.TrimSuffix(rec.Body.String(), "\n\n"), "\n\n")
		if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "text/event-stream" || len(frames) != len(visible) {
			t.Fatalf("stream response %d: %s", rec.Code, rec.Body)
		}
		for i, frame := range frames {
			prefix := fmt.Sprintf("id: %d\nevent: event\ndata: ", visible[i].GetSeq())
			data, ok := strings.CutPrefix(frame, prefix)
			if !ok {
				t.Fatalf("frame %q lacks prefix %q", frame, prefix)
			}
			checkEvent(t, []byte(data), visible[i])
		}
	})
}

// 首次 Flush 表示已发送补读批次，同步结束请求以便检查完整响应。
type cancelOnFlush struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (r *cancelOnFlush) Flush() {
	r.ResponseRecorder.Flush()
	r.cancel()
}
