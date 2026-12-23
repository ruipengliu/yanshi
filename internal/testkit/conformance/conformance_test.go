package conformance_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/testkit/conformance"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

func compliantDeciderServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := orchestrator.NewServerMux(orchestrator.DecideFunc(func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
		params, _ := json.Marshal(map[string]string{"text": "ok"})
		hash, err := jcs.ParamsSHA256(params)
		if err != nil {
			return nil, err
		}
		return &v2.Proposal{
			ProposalId:       "prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
			Control:          &v2.WaitOrDone{Kind: v2.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			Intents: []*v2.EffectIntent{{
				IntentId:          "out-1",
				Kind:              v2.EffectKind_EFFECT_KIND_OUTPUT,
				CapabilityId:      "output",
				CapabilityVersion: "v1",
				Recipient:         "conf-user",
				Resource:          "output://conf-user",
				ParamsJson:        params,
				SafetyProjection:  &v2.SafetyProjection{Recipient: "conf-user", PayloadSha256: hash, Texts: []string{"ok"}},
			}},
		}, nil
	}), "", nil)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestConformancePassesCompliantDecider(t *testing.T) {
	srv := compliantDeciderServer(t)
	var out bytes.Buffer
	report, err := conformance.Run(t.Context(), conformance.Options{
		DeciderURL: srv.URL,
		Timeout:    10 * time.Second,
		Out:        &out,
	})
	if err != nil {
		t.Fatalf("conformance.Run: %v\n%s", err, out.String())
	}
	if !report.Passed() {
		t.Fatalf("expected all conformance cases to pass:\n%s", out.String())
	}
}

func TestConformanceCatchesBadDeciderEpoch(t *testing.T) {
	mux := orchestrator.NewServerMux(orchestrator.DecideFunc(func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
		return &v2.Proposal{
			ProposalId: "bad",
			ExecId:     req.GetExecId(),
			ExecEpoch:  req.GetExecEpoch() + 99,
			Barrier:    v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
			Control:    &v2.WaitOrDone{Kind: v2.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil
	}), "", nil)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	report, err := conformance.Run(t.Context(), conformance.Options{
		DeciderURL: srv.URL,
		Timeout:    10 * time.Second,
	})
	if err != nil {
		t.Fatalf("conformance.Run returned unexpected setup error: %v", err)
	}
	if report.Passed() {
		t.Fatal("expected conformance suite to reject mismatched exec_epoch")
	}
	for _, c := range report.Cases {
		if c.Name == "idempotent_decide_replay" && c.Passed {
			t.Fatal("expected idempotent_decide_replay to fail on mismatched exec_epoch")
		}
	}
}

func TestConformanceRejectsMissingNegotiate(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	report, err := conformance.Run(t.Context(), conformance.Options{DeciderURL: srv.URL, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("conformance.Run: %v", err)
	}
	if report.Passed() {
		t.Fatal("expected failure when /negotiate returns 404")
	}
}
