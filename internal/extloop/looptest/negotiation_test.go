package looptest

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/bridge"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/model/openaicompat"
	"yanshi/internal/runtime/decisionstep"
)

type contractTestTransport struct{ handler http.Handler }

func (t contractTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	t.handler.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestV2DecideDetectsDroppedSystem(t *testing.T) {
	for _, tc := range []struct {
		name       string
		dropSystem bool
		want       Status
	}{
		{"reference", false, StatusPass},
		{"drop-system", true, StatusFail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fm := NewModel()
			mux := http.NewServeMux()
			mux.Handle("POST /negotiate", bridge.StandardProfile(bridge.TierL0Mediated).HTTPHandler())
			mux.Handle("POST /decide", orchestrator.HTTPHandler(orchestrator.DecideFunc(func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
				instructions := req.GetOptionalMeta()["system"]
				if tc.dropSystem {
					instructions = ""
				}
				loop := stdloop.Loop{
					Model: &openaicompat.Provider{BaseURL: "http://model.test", APIKey: req.GetStepToken(),
						Client: &http.Client{Transport: contractTestTransport{fm}}},
					Resolve: func(_ context.Context, req *v1.DecideRequest) (decisionstep.Step, error) {
						return stdloop.FactStep(req, instructions, agentdef.Context{Window: 8192, CompactAt: 0.75}), nil
					},
				}
				return loop.HandleDecide(ctx, req)
			}), nil))
			got := Run(t.Context(), Config{URL: "http://loop.test", HTTP: &http.Client{Transport: contractTestTransport{mux}},
				Model: fm, TokenKey: testTokenKey, Run: []string{"v2-decide"}})
			if len(got) != 1 || got[0].Status != tc.want {
				t.Fatalf("v2-decide = %+v, want %s", got, tc.want)
			}
			if tc.dropSystem && len(fm.Violations("v2-decide")) == 0 {
				t.Fatal("model did not observe the dropped system instruction")
			}
		})
	}
}

func TestV2NegotiationScenarios(t *testing.T) {
	scenarios := []string{"v2-negotiate", "v2-unknown-semantics"}
	for _, test := range []struct {
		name    string
		handler http.Handler
		status  Status
	}{
		{"legacy", http.NotFoundHandler(), StatusSkip},
		{"native", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			req := &v1.NegotiateRequest{}
			if err != nil || protojson.Unmarshal(body, req) != nil || r.URL.Path != "/negotiate" {
				t.Fatalf("invalid negotiation probe: %v", err)
			}
			out := &v1.NegotiateResponse{ProtocolMajor: 2, GuaranteeTier: "TIER_L0_MEDIATED",
				RequiredSemantics: req.GetRequiredSemantics()}
			switch {
			case len(req.GetSupportedMandatoryKinds()) > 0:
				out.RejectionCode = "unsupported_mandatory_kinds"
			case len(req.GetRequiredSemantics()) == 1:
				out.RejectionCode = "unsupported_required_semantics"
			}
			if out.GetRejectionCode() != "" {
				w.WriteHeader(http.StatusUnprocessableEntity)
			}
			raw, err := protojson.Marshal(out)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = w.Write(raw)
		}), StatusPass},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := Run(t.Context(), Config{URL: "http://loop.test", HTTP: &http.Client{Transport: contractTestTransport{test.handler}},
				Model: NewModel(), Run: scenarios})
			if len(got) != len(scenarios) {
				t.Fatalf("scenarios = %v", got)
			}
			for _, result := range got {
				if result.Status != test.status {
					t.Fatalf("%s = %s: %s", result.Name, result.Status, result.Reason)
				}
			}
		})
	}
}
