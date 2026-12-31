package httpapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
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
	first := &v1.Event{Envelope: envelope, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: envelope.ExecId, Steered: true, Input: testTextBlocks("first")}}}
	hidden := func(n int) *v1.Event {
		return &v1.Event{Envelope: envelope, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: envelope.ExecId, ExecEpoch: 1, ProposalId: fmt.Sprint("proposal-", n),
			StateRev: uint64(n), ConsumedSeq: after, ExactSnapshot: []byte("private snapshot"),
		}}}
	}
	last := &v1.Event{Envelope: envelope, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: envelope.ExecId, Steered: true, Input: testTextBlocks("last")}}}
	if err := e.api.Service.Store.Commit(t.Context(), st,
		started, hidden(1), hidden(2), hidden(3), first, hidden(4), last, hidden(5), hidden(6)); err != nil {
		t.Fatal(err)
	}
	visible := []*v1.Event{started, first, last}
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
		{name: "page across hidden batches", after: after, limit: 3, want: visible},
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

func TestPublicEventPageBoundAndResume(t *testing.T) {
	e := newAuthzFixture(t)
	st, err := e.api.Service.Load(t.Context(), e.sid)
	if err != nil {
		t.Fatal(err)
	}
	after := st.Seq
	batch := make([]*v1.Event, 258)
	for i := range batch {
		batch[i] = &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: e.execID, Steered: true, Input: testTextBlocks(fmt.Sprintf("msg-%d", i)),
		}}}
	}
	if err := e.api.Service.Store.Commit(t.Context(), st, batch...); err != nil {
		t.Fatal(err)
	}
	token := e.token(t, "demo/u1", time.Hour)
	handler := e.api.Handler()
	for _, query := range []string{"", "&limit=0", "&limit=18446744073709551615"} {
		cursor := after
		for _, size := range []int{256, 2} {
			path := fmt.Sprintf("/v1/sessions/%s/events?after=%d%s", e.sid, cursor, query)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer "+token)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			var page struct {
				Events []json.RawMessage `json:"events"`
				Next   uint64            `json:"next_after"`
			}
			if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &page) != nil || len(page.Events) != size {
				t.Fatalf("page %s status=%d length=%d", query, rec.Code, len(page.Events))
			}
			for _, raw := range page.Events {
				event := &v1.Event{}
				if err := protojson.Unmarshal(raw, event); err != nil || event.GetSeq() != cursor+1 {
					t.Fatalf("invalid event after %d: %v", cursor, err)
				}
				cursor++
			}
			if cursor < st.Seq && page.Next != cursor || cursor == st.Seq && page.Next != 0 {
				t.Fatalf("cursor=%d next=%d", cursor, page.Next)
			}
		}
	}
}

type eventPageHook struct {
	eventlog.Log
	edit func([]*v1.Event) []*v1.Event
}

func (l eventPageHook) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	rows, err := l.Log.Read(ctx, sid, after, limit)
	if err == nil && limit > 0 && len(rows) > 0 {
		return l.edit(rows), nil
	}
	return rows, err
}

func TestPublicEventPageBoundToSession(t *testing.T) {
	for _, mode := range []string{"foreign", "too_many", "empty", "erased"} {
		t.Run(mode, func(t *testing.T) {
			e := newAuthzFixture(t)
			svc := e.api.Service
			edited := false
			svc.Store.Log = eventPageHook{Log: svc.Store.Log, edit: func(rows []*v1.Event) []*v1.Event {
				edited = true
				switch mode {
				case "foreign":
					bad := proto.CloneOf(rows[0])
					bad.SessionId = "ses_v1_000_000_other"
					return append([]*v1.Event{bad}, rows[1:]...)
				case "too_many":
					bad := proto.CloneOf(rows[len(rows)-1])
					bad.Seq++
					return append(slices.Clip(rows), bad)
				case "empty":
					return nil
				default:
					_, err := svc.Deletions.MarkEndUser(t.Context(), &lifecycle.EndUserTombstone{BusinessLine: "demo", EndUser: "u1", RequestID: "erase", RequestedAt: time.Now()})
					if err != nil {
						t.Fatal(err)
					}
					return rows
				}
			}}
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/sessions/"+e.sid+"/events", nil)
			r.Header.Set("Authorization", "Bearer "+e.token(t, "demo/u1", time.Hour))
			rec := httptest.NewRecorder()
			e.api.Handler().ServeHTTP(rec, r)
			want := http.StatusInternalServerError
			if mode == "erased" {
				want = http.StatusNotFound
			}
			if !edited || rec.Code != want || strings.Contains(rec.Body.String(), `"events"`) {
				t.Errorf("unsafe page: edited=%t status=%d", edited, rec.Code)
			}
		})
	}
}
