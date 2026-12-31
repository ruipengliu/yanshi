package httpapi_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

type denyDecision struct{}

func (denyDecision) Evaluate(_ context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	if req.ExitKind == "external_loop" {
		return spipolicy.Decision{Allow: false, Reason: "denied"}, nil
	}
	return base, nil
}

func TestHTTPProposalConflictDisclosure(t *testing.T) {
	ctx := t.Context()
	clk := clock.Real{}
	k := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential})
	sid, err := ids.SessionID("proposal", "u")
	if err != nil {
		t.Fatal(err)
	}
	st := &session.State{SessionID: sid}
	const marker = "private-conflict-text"
	if err := k.Store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "u", Target: &v1.TargetRef{TargetId: "t", Version: "1"}}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec", Steered: true, Input: testTextBlocks(marker)}}},
	); err != nil {
		t.Fatal(err)
	}
	body, err := protojson.Marshal(&v1.Proposal{
		ProposalId: "test", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: st.Seq - 1,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, NewExactSnapshot: []byte("fixture"),
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := (&httpapi.Server{Service: k.Service, ExecutionNegotiation: http.NotFoundHandler()}).Handler()
	for _, status := range []int{http.StatusConflict, http.StatusForbidden} {
		if status == http.StatusForbidden {
			k.Service.Policy.External = denyDecision{}
		}
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/sessions/"+sid+"/executions/exec/proposals", bytes.NewReader(body))
		h.ServeHTTP(w, r)
		hasFacts := bytes.Contains(w.Body.Bytes(), []byte(marker))
		if w.Code != status || hasFacts != (status == http.StatusConflict) || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("status=%d want %d, includes facts=%v, cache control=%q", w.Code, status, hasFacts, w.Header().Get("Cache-Control"))
		}
	}
}
