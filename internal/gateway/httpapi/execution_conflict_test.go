package httpapi_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type denyDecision struct{}

func (denyDecision) TightenDisclosure(_ context.Context, req policy.DisclosureRequest, decision policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	if req.Exit == policy.ExitExternalLoop {
		decision.Decision = policy.Deny
	}
	return decision, nil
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
		&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "biz", EndUser: "u", Target: &v2.TargetRef{TargetId: "t", Version: "1"}}}},
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
		&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec", Steered: true, Input: model.TextBlocks(marker)}}},
	); err != nil {
		t.Fatal(err)
	}
	body, err := protojson.Marshal(&v2.Proposal{
		ProposalId: "test", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: st.Seq - 1,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, NewExactSnapshot: []byte("fixture"),
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := (&httpapi.Server{Service: k.Service, ExecutionNegotiation: http.NotFoundHandler()}).Handler()
	for _, status := range []int{http.StatusConflict, http.StatusForbidden} {
		if status == http.StatusForbidden {
			k.Service.Policy.Hooks = []policy.RiskHook{denyDecision{}}
		}
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/sessions/"+sid+"/executions/exec/proposals", bytes.NewReader(body))
		h.ServeHTTP(w, r)
		hasFacts := bytes.Contains(w.Body.Bytes(), []byte(marker))
		if w.Code != status || hasFacts != (status == http.StatusConflict) || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("status=%d want %d, includes facts=%v, cache control=%q", w.Code, status, hasFacts, w.Header().Get("Cache-Control"))
		}
	}
}
