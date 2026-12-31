package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

func compliantDeciderServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := orchestrator.NewServerMux(orchestrator.DecideFunc(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		params, _ := json.Marshal(map[string]string{"text": "ok"})
		hash, err := jcs.ParamsSHA256(params)
		if err != nil {
			return nil, err
		}
		return &v1.Proposal{
			ProposalId:       "prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
			Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			Intents: []*v1.EffectIntent{{
				IntentId:          "out-1",
				Kind:              v1.EffectKind_EFFECT_KIND_OUTPUT,
				CapabilityId:      "output",
				CapabilityVersion: "v1",
				Recipient:         "conf-user",
				Resource:          "output://conf-user",
				ParamsJson:        params,
				SafetyProjection:  &v1.SafetyProjection{Recipient: "conf-user", PayloadSha256: hash, Texts: []string{"ok"}},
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
	report, err := Run(t.Context(), Options{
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
	mux := orchestrator.NewServerMux(orchestrator.DecideFunc(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		return &v1.Proposal{
			ProposalId: "bad",
			ExecId:     req.GetExecId(),
			ExecEpoch:  req.GetExecEpoch() + 99,
			Barrier:    v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
			Control:    &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	}), "", nil)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	report, err := Run(t.Context(), Options{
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
	report, err := Run(t.Context(), Options{DeciderURL: srv.URL, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("conformance.Run: %v", err)
	}
	if report.Passed() {
		t.Fatal("expected failure when /negotiate returns 404")
	}
}

type handlerTransport struct{ http.Handler }

func (tr handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	w := httptest.NewRecorder()
	tr.ServeHTTP(w, r)
	return w.Result(), nil
}

func replayWithHandler(t *testing.T, decide http.Handler) error {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("/negotiate", orchestrator.NegotiateHandler(orchestrator.TierL0Mediated))
	mux.Handle("/decide", decide)
	h := harness{deciderURL: "http://decider.test", httpClient: &http.Client{Transport: handlerTransport{mux}}}
	return h.checkDecideReplay(t.Context(), &v1.DecideRequest{SessionId: "s", ExecId: "e", ExecEpoch: 1, BizVersion: "1"})
}

func TestDecideReplayComparesDoneProposals(t *testing.T) {
	for _, tc := range []struct {
		name, secondID, secondParams, wantErr string
	}{
		{"changed proposal ID", "p2", `{"a":1,"b":2}`, "replay changed proposal_id"},
		{"changed intent params", "p1", `{"a":1,"b":3}`, "replay changed proposal content"},
		{"equivalent intent params", "p1", `{ "b": 2.0, "a": 1 }`, ""},
		{"invalid intent params", "p1", `{"a":1,"a":1,"b":2}`, "invalid intents[0].params_json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			handler := orchestrator.HTTPHandler(orchestrator.DecideFunc(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
				calls++
				id, params := "p1", `{"a":1,"b":2}`
				if calls == 2 {
					id, params = tc.secondID, tc.secondParams
				}
				return &v1.Proposal{
					ProposalId: id, ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
					Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
					Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
					Intents: []*v1.EffectIntent{{
						IntentId: "out", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ParamsJson: []byte(params),
					}},
				}, nil
			}), nil)
			err := replayWithHandler(t, handler)
			if calls != 2 {
				t.Fatalf("got %d calls, want 2 (err = %v)", calls, err)
			}
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestDecideReplayRejectsTrailingNDJSON(t *testing.T) {
	err := replayWithHandler(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = io.WriteString(w, `{"proposal":{"proposalId":"p","execId":"e","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"}}}
{"delta":{"text":"late"}}
`)
	}))
	if err == nil || !strings.Contains(err.Error(), "trailing line after proposal") {
		t.Fatalf("expected trailing line rejection, got %v", err)
	}
}

func TestConformanceCatchesBadMandatoryNegotiate(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /negotiate", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"protocolMajor":1,"guaranteeTier":"TIER_L0_MEDIATED"}`)
	})
	mux.Handle("/decide", orchestrator.HTTPHandler(orchestrator.DecideFunc(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		return &v1.Proposal{
			ProposalId: "p-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
			Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	}), nil))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	report, err := Run(t.Context(), Options{DeciderURL: srv.URL, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("conformance.Run: %v", err)
	}
	if report.Passed() {
		t.Fatal("expected conformance suite to reject /negotiate accepting unknown mandatory kinds")
	}
	for _, c := range report.Cases {
		if c.Name == "mandatory_constraint_negotiation_reject" && c.Passed {
			t.Fatal("expected mandatory_constraint_negotiation_reject to fail")
		}
	}
}

func TestConformanceVerifiesStatefulExactSnapshot(t *testing.T) {
	var sawStep2 bool
	mux := orchestrator.NewServerMux(orchestrator.DecideFunc(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		if string(req.GetExactSnapshot()) == `{"step":1,"cursor":"alpha"}` && req.GetBizStateVersion() == "conf-snap-v1" {
			return &v1.Proposal{
				ProposalId: "p-snap-2", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
				Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
				NewExactSnapshot: []byte(`{"step":2,"cursor":"beta"}`),
				BizStateVersion:  "conf-snap-v2",
			}, nil
		}
		if string(req.GetExactSnapshot()) == `{"step":2,"cursor":"beta"}` && req.GetBizStateVersion() == "conf-snap-v2" {
			sawStep2 = true
		}
		return &v1.Proposal{
			ProposalId: "p-done-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
			Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	}), "", nil)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	var out bytes.Buffer
	report, err := Run(t.Context(), Options{DeciderURL: srv.URL, Timeout: 10 * time.Second, Out: &out})
	if err != nil || !report.Passed() {
		t.Fatalf("conformance.Run failed: %v\n%s", err, out.String())
	}
	if !sawStep2 {
		t.Fatal("expected stateful decider to receive step 2 exact_snapshot")
	}
}

func TestConformanceReportOmitsRemoteValues(t *testing.T) {
	const marker = "private-conformance-fixture"
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"body", http.StatusBadRequest, marker},
		{"rejection", http.StatusOK, `{"rejectionCode":"` + marker + `"}`},
		{"malformed", http.StatusOK, `{"` + marker + `":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(srv.Close)
			var out bytes.Buffer
			report, err := Run(t.Context(), Options{DeciderURL: srv.URL, Out: &out, Timeout: 2 * time.Second})
			if err != nil || report.Passed() || !strings.Contains(out.String(), "[FAIL] negotiate") {
				t.Fatal("expected a negotiation failure with a report")
			}
			for _, c := range report.Cases {
				if strings.Contains(c.Detail, marker) || (!c.Passed && c.Detail == "") {
					t.Errorf("unsafe or missing detail for %s", c.Name)
				}
			}
			if strings.Contains(out.String(), marker) || tc.status == http.StatusBadRequest && !strings.Contains(out.String(), "400") {
				t.Fatal("diagnostics must retain HTTP status but exclude remote values")
			}
		})
	}
}

func TestConformanceSeparatesLocalScopeAndUntestedRemote(t *testing.T) {
	// 即使远端完全不可达，本地 step_token_snapshot_gate 也仅标记为 ScopeLocal，
	// 并在 UntestedRemote 诚实声明未验证远端快照上传能力。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "not implemented", http.StatusNotImplemented)
	}))
	t.Cleanup(srv.Close)

	var out bytes.Buffer
	report, err := Run(t.Context(), Options{DeciderURL: srv.URL, Out: &out, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if report.Passed() {
		t.Fatal("broken remote decider must not pass conformance")
	}
	var sawLocal bool
	for _, c := range report.Cases {
		if c.Name == "step_token_snapshot_gate" {
			sawLocal = true
			if c.Scope != ScopeLocal {
				t.Fatalf("step_token_snapshot_gate scope = %q, want %q", c.Scope, ScopeLocal)
			}
		} else if c.Scope != ScopeRemote {
			t.Fatalf("case %s scope = %q, want %q", c.Name, c.Scope, ScopeRemote)
		}
	}
	if !sawLocal {
		t.Fatal("missing step_token_snapshot_gate case")
	}
	if len(report.UntestedRemote) == 0 || report.UntestedRemote[0] != "step_token_snapshot_upload" {
		t.Fatalf("UntestedRemote = %v, want step_token_snapshot_upload", report.UntestedRemote)
	}
	if !strings.Contains(out.String(), "[scope=local]") || !strings.Contains(out.String(), "Untested remote capabilities: step_token_snapshot_upload") {
		t.Fatalf("text report missing scope/untested markers:\n%s", out.String())
	}
}
