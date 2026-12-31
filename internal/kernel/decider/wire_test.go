package decider_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

func TestNegotiationContract(t *testing.T) {
	raw, err := os.ReadFile("../../../testdata/decider/negotiation.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name, Tier, Code string
		Mandatory        []string
		Request          json.RawMessage
		Bytes, Status    int
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		tier := tc.Tier
		if tier == "" {
			tier = decider.TierL0Mediated
		}
		p := decider.StandardProfile(tier)
		p.Mandatory = tc.Mandatory
		for name, h := range map[string]http.Handler{
			"kernel":       p.HTTPHandler(),
			"sdk":          kernel.DeciderHandler{GuaranteeTier: tier, SupportedMandatoryKinds: tc.Mandatory, Mandatory: func(*v1.MandatoryConstraint) bool { return true }}.Handler(),
			"orchestrator": orchestrator.NegotiateHandler(tier, tc.Mandatory...),
		} {
			t.Run(name+"/"+tc.Name, func(t *testing.T) {
				body := tc.Request
				if tc.Bytes != 0 {
					body = append(slices.Clone(body), bytes.Repeat([]byte(" "), tc.Bytes-len(body))...)
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/negotiate", bytes.NewReader(body)))
				if w.Code != tc.Status {
					t.Fatalf("status %d, want %d", w.Code, tc.Status)
				}
				if w.Code != 200 && w.Code != 422 {
					return
				}
				var out v1.NegotiateResponse
				if err := protojson.Unmarshal(w.Body.Bytes(), &out); err != nil {
					t.Fatal(err)
				}
				if out.GetProtocolMajor() != 1 || out.GetProtocolMinor() != 0 || out.GetGuaranteeTier() != tier || out.GetRejectionCode() != tc.Code {
					t.Fatalf("unexpected response %v", &out)
				}
				if w.Code == 200 {
					var req v1.NegotiateRequest
					if err := protojson.Unmarshal(body, &req); err != nil {
						t.Fatal(err)
					}
					if !slices.Equal(out.GetSupportedMandatoryKinds(), tc.Mandatory) || !slices.Equal(out.GetRequiredSemantics(), req.GetRequiredSemantics()) {
						t.Fatalf("lost mandatory kinds or semantics %v", &out)
					}
				}
			})
		}
	}
}

func TestDecideContract(t *testing.T) {
	raw, err := os.ReadFile("../../../testdata/decider/decide.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name    string
		Request json.RawMessage
		Status  int
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			testDecision(t, tc.Request, tc.Status, tc.Status == 200, func(req *v1.DecideRequest) (*v1.Proposal, error) {
				return validProposal(req), nil
			})
		})
	}
}

func TestDecisionBoundBeforeCallback(t *testing.T) {
	body := []byte(`{"sessionId":"s","execId":"x","execEpoch":"1","bizVersion":"v"}`)
	testDecision(t, body, 500, true, func(req *v1.DecideRequest) (*v1.Proposal, error) {
		req.ExecId = "other"
		return validProposal(req), nil
	})
	testDecision(t, body, 500, true, func(req *v1.DecideRequest) (*v1.Proposal, error) {
		return nil, errors.New("sensitive_decider_error")
	})
}

func validProposal(req *v1.DecideRequest) *v1.Proposal {
	return &v1.Proposal{ProposalId: "id", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}
}

func testDecision(t *testing.T, body []byte, status int, called bool, fn func(*v1.DecideRequest) (*v1.Proposal, error)) {
	t.Helper()
	calls := 0
	decide := func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		calls++
		return fn(req)
	}
	for name, h := range map[string]http.Handler{
		"sdk": kernel.DeciderHandler{Decide: func(ctx context.Context, req *v1.DecideRequest, _ kernel.DraftWriter) (*v1.Proposal, error) {
			return decide(ctx, req)
		}}.Handler(),
		"orchestrator": orchestrator.HTTPHandler(orchestrator.DecideFunc(decide), nil),
	} {
		t.Run(name, func(t *testing.T) {
			calls = 0
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/decide", bytes.NewReader(body)))
			if w.Code != status || (calls == 1) != called || calls > 1 || bytes.Contains(w.Body.Bytes(), []byte("sensitive_decider_error")) {
				t.Fatalf("status %d calls %d, want %d called %t with a sanitized body", w.Code, calls, status, called)
			}
		})
	}
}

func TestRejectAmbiguousOrOversizeSnapshot(t *testing.T) {
	body := []byte(`{"sessionId":"s","execId":"x","execEpoch":"1","bizVersion":"v"}`)
	for _, ref := range []string{"", "ref"} {
		testDecision(t, body, 500, true, func(req *v1.DecideRequest) (*v1.Proposal, error) {
			p := validProposal(req)
			p.NewExactSnapshotArtifactRef = ref
			p.NewExactSnapshot = []byte("data")
			if ref == "" {
				p.NewExactSnapshot = make([]byte, v1.MaxExactSnapshotBytes+1)
			}
			return p, nil
		})
	}
}

func TestNegotiationScopedToEndpoint(t *testing.T) {
	profile := decider.StandardProfile(decider.TierL0Mediated)
	var negotiations, decisions int
	mux := http.NewServeMux()
	mux.HandleFunc("/negotiate", func(w http.ResponseWriter, r *http.Request) {
		negotiations++
		if r.Header.Get("X-Target") != "allowed" {
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		profile.HTTPHandler().ServeHTTP(w, r)
	})
	mux.Handle("/", orchestrator.HTTPHandler(orchestrator.DecideFunc(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		decisions++
		return validProposal(req), nil
	}), nil))
	c := decider.Client{URL: "http://shared.test", HTTP: &http.Client{Transport: handlerTransport{mux}}, Profile: profile, Headers: map[string]string{"X-Target": "allowed"}}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "1", ExecEpoch: 1}
	for _, path := range []string{"/decide", "/decide", "/other"} {
		c.DecidePath = path
		if _, err := c.HandleDecide(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	c.Headers["X-Target"] = "denied"
	if _, err := c.HandleDecide(t.Context(), req); err == nil || negotiations != 3 || decisions != 3 {
		t.Fatalf("negotiations %d decisions %d, want three of each and rejection on final attempt", negotiations, decisions)
	}
}

func TestNegotiationResponseLimit(t *testing.T) {
	profile := decider.StandardProfile(decider.TierL0Mediated)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		profile.HTTPHandler().ServeHTTP(w, r)
		_, _ = w.Write(bytes.Repeat([]byte(" "), 64<<10))
	})
	c := decider.Client{URL: "http://shared.test", HTTP: &http.Client{Transport: handlerTransport{h}}, Profile: profile}
	if _, err := c.Negotiate(t.Context()); err == nil {
		t.Fatal("accepted oversized negotiation response")
	}
}

func TestDeciderDoesNotPromiseUnhandledConstraints(t *testing.T) {
	d := kernel.DeciderHandler{SupportedMandatoryKinds: []string{"a"}}
	w := httptest.NewRecorder()
	d.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/negotiate", bytes.NewReader([]byte(`{"protocolMajor":2,"supportedMandatoryKinds":["a"]}`))))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("missing validator: %d", w.Code)
	}
	d.Mandatory = func(*v1.MandatoryConstraint) bool { return true }
	d.Decide = func(_ context.Context, req *v1.DecideRequest, _ kernel.DraftWriter) (*v1.Proposal, error) {
		return validProposal(req), nil
	}
	w = httptest.NewRecorder()
	d.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/decide", bytes.NewReader([]byte(`{"sessionId":"s","execId":"e","bizVersion":"v","execEpoch":1,"factsThrough":1,"newFacts":[{"sessionId":"s","seq":1,"envelope":{"mandatory":[{"kind":"b","version":1}]}}]}`))))
	if w.Code != 422 {
		t.Fatalf("unadvertised kind: %d", w.Code)
	}
}

func TestDraftResponseContract(t *testing.T) {
	raw, err := os.ReadFile("../../../testdata/decider/stream.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name, Accept               string
		Size                       int
		Stream, Terminal, Overflow bool
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			var sendErr error
			h := kernel.DeciderHandler{Decide: func(_ context.Context, req *v1.DecideRequest, draft kernel.DraftWriter) (*v1.Proposal, error) {
				if err := draft.SendDelta("ok", ""); err != nil {
					return nil, err
				}
				if tc.Size > 0 {
					// 即使业务回调忽略错误，超限流也不能出现成功终帧。
					sendErr = draft.SendDelta(strings.Repeat("x", tc.Size), "")
				}
				return &v1.Proposal{ProposalId: "p", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
					Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
					Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}, nil
			}}.Handler()
			req := httptest.NewRequest("POST", "/decide", strings.NewReader(`{"sessionId":"s","execId":"e","execEpoch":1,"bizVersion":"1"}`))
			req.Header.Set("Accept", tc.Accept)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			isStream := w.Header().Get("Content-Type") == kernel.ContentTypeNDJSON
			terminal := bytes.Contains(w.Body.Bytes(), []byte(`"proposalId"`))
			if w.Code != http.StatusOK || w.Body.Len() > kernel.MaxBodyBytes || isStream != tc.Stream || terminal != tc.Terminal || (sendErr != nil) != tc.Overflow {
				t.Fatalf("HTTP %d size=%d stream=%v terminal=%v err=%v", w.Code, w.Body.Len(), isStream, terminal, sendErr)
			}
		})
	}
}
