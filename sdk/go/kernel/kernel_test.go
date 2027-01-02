package kernel_test

import (
	"bufio"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func TestDeciderHandlerStreamingAndJSON(t *testing.T) {
	h := kernel.DeciderHandler{
		Decide: func(_ context.Context, req *v1.DecideRequest, draft kernel.DraftWriter) (*v1.Proposal, error) {
			if err := draft.SendDelta("hello ", "step1"); err != nil {
				return nil, err
			}
			if err := draft.SendDelta("world", ""); err != nil {
				return nil, err
			}
			intent, err := kernel.NewOutputIntent("o1", "end_user", "hello world")
			if err != nil {
				return nil, err
			}
			return &v1.Proposal{
				ProposalId:       "p1",
				ExecId:           req.GetExecId(),
				ExecEpoch:        req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq:      req.GetFactsThrough(),
				Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Intents:          []*v1.EffectIntent{intent},
				Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}, nil
		},
	}.Handler()
	srv := httptest.NewServer(h)
	defer srv.Close()

	// Negotiate
	negBody, _ := protojson.Marshal(&v1.NegotiateRequest{ProtocolMajor: 1, ProtocolMinor: 0, GuaranteeTier: kernel.TierL0Mediated})
	resp, err := http.Post(srv.URL+"/negotiate", kernel.ContentTypeJSON, bytes.NewReader(negBody))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("negotiate failed: %v %v", resp, err)
	}
	_ = resp.Body.Close()

	// NDJSON Decide
	decBody, _ := protojson.Marshal(&v1.DecideRequest{SessionId: "s1", ExecId: "e1", BizVersion: "1", ExecEpoch: 1})
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/decide", bytes.NewReader(decBody))
	req.Header.Set("Content-Type", kernel.ContentTypeJSON)
	req.Header.Set("Accept", kernel.ContentTypeNDJSON)
	resp, err = srv.Client().Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("decide ndjson failed: %v %v", resp, err)
	}
	defer resp.Body.Close()
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), kernel.ContentTypeNDJSON) {
		t.Fatalf("expected ndjson content-type, got %q", resp.Header.Get("Content-Type"))
	}
	var lines []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	if len(lines) != 3 || !strings.Contains(lines[0], `"delta"`) || !strings.Contains(lines[2], `"proposal"`) {
		t.Fatalf("unexpected ndjson lines: %+v", lines)
	}
}

func TestDeciderHandlerFailClosed(t *testing.T) {
	baseHandler := kernel.DeciderHandler{
		Decide: func(_ context.Context, req *v1.DecideRequest, _ kernel.DraftWriter) (*v1.Proposal, error) {
			return &v1.Proposal{
				ProposalId:       "p1",
				ExecId:           "wrong-exec",
				ExecEpoch:        req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq:      req.GetFactsThrough(),
				Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
				Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}, nil
		},
	}.Handler()
	srv := httptest.NewServer(baseHandler)
	defer srv.Close()

	// Negotiate rejections
	for _, tc := range []struct {
		name string
		req  *v1.NegotiateRequest
		code string
	}{
		{"wrong major", &v1.NegotiateRequest{ProtocolMajor: 2}, "unsupported_protocol"},
		{"legacy tier", &v1.NegotiateRequest{ProtocolMajor: 1, GuaranteeTier: "l0_mediated"}, "unsupported_guarantee_tier"},
		{"wrong tier", &v1.NegotiateRequest{ProtocolMajor: 1, GuaranteeTier: kernel.TierStepCheckpoint}, "unsupported_guarantee_tier"},
		{"extra semantic", &v1.NegotiateRequest{ProtocolMajor: 1, RequiredSemantics: []string{"unknown_sem"}}, "unsupported_required_semantics"},
		{"unexpected mandatory", &v1.NegotiateRequest{ProtocolMajor: 1, SupportedMandatoryKinds: []string{"tenant_acl"}}, "unsupported_mandatory_kinds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, _ := protojson.Marshal(tc.req)
			resp, err := http.Post(srv.URL+"/negotiate", kernel.ContentTypeJSON, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusUnprocessableEntity {
				t.Fatalf("status = %d, want 422", resp.StatusCode)
			}
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(resp.Body)
			var out v1.NegotiateResponse
			if err := protojson.Unmarshal(buf.Bytes(), &out); err != nil {
				t.Fatal(err)
			}
			if out.GetProtocolMajor() != 1 || out.GetRejectionCode() != tc.code {
				t.Fatalf("got %+v, want major=1 rejection=%q", &out, tc.code)
			}
		})
	}

	// Valid negotiate echoes configured empty SupportedMandatoryKinds and TIER_L0_MEDIATED.
	okBody, _ := protojson.Marshal(&v1.NegotiateRequest{
		ProtocolMajor:     1,
		ProtocolMinor:     0,
		RequiredSemantics: []string{"strict_proposal_json", "effect_intents", "durable_control"},
	})
	resp, err := http.Post(srv.URL+"/negotiate", kernel.ContentTypeJSON, bytes.NewReader(okBody))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("valid negotiate failed: %v %v", resp, err)
	}
	var negBuf bytes.Buffer
	_, _ = negBuf.ReadFrom(resp.Body)
	_ = resp.Body.Close()
	var negOut v1.NegotiateResponse
	if err := protojson.Unmarshal(negBuf.Bytes(), &negOut); err != nil {
		t.Fatal(err)
	}
	if negOut.GetGuaranteeTier() != kernel.TierL0Mediated || len(negOut.GetSupportedMandatoryKinds()) != 0 {
		t.Fatalf("unexpected negotiate resp: %+v", &negOut)
	}

	// Invalid DecideRequest envelope (missing biz_version / broken fact window) -> 400
	badEnv, _ := protojson.Marshal(&v1.DecideRequest{SessionId: "s1", ExecId: "e1", ExecEpoch: 1})
	resp, err = http.Post(srv.URL+"/decide", kernel.ContentTypeJSON, bytes.NewReader(badEnv))
	if err != nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid decide envelope status=%v err=%v, want 400", resp, err)
	}
	_ = resp.Body.Close()

	// Mandatory constraint with nil validator -> 422
	mandReq, _ := protojson.Marshal(&v1.DecideRequest{
		SessionId: "s1", ExecId: "e1", BizVersion: "1", ExecEpoch: 1, FactsThrough: 1,
		NewFacts: []*v1.Event{{
			SessionId: "s1",
			Seq:       1,
			Envelope:  &v1.EventEnvelope{Mandatory: []*v1.MandatoryConstraint{{Kind: "k", Version: 1}}},
		}},
	})
	resp, err = http.Post(srv.URL+"/decide", kernel.ContentTypeJSON, bytes.NewReader(mandReq))
	if err != nil || resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("mandatory constraint status=%v err=%v, want 422", resp, err)
	}
	_ = resp.Body.Close()

	// Mismatched outgoing Proposal exec_id -> 500
	validReq, _ := protojson.Marshal(&v1.DecideRequest{SessionId: "s1", ExecId: "e1", BizVersion: "1", ExecEpoch: 1})
	resp, err = http.Post(srv.URL+"/decide", kernel.ContentTypeJSON, bytes.NewReader(validReq))
	if err != nil || resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("mismatched proposal status=%v err=%v, want 500", resp, err)
	}
	_ = resp.Body.Close()

	// Duplicate JSON key in DecideRequest -> 400 Bad Request
	dupReq := `{"sessionId":"s1","sessionId":"s2","execId":"e1","bizVersion":"1","execEpoch":"1"}`
	resp, err = http.Post(srv.URL+"/decide", kernel.ContentTypeJSON, strings.NewReader(dupReq))
	if err != nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("duplicate key decide status=%v err=%v, want 400", resp, err)
	}
	_ = resp.Body.Close()
}

func TestStandaloneAndMountedDecidersEnforceDeclaredKinds(t *testing.T) {
	body, err := protojson.Marshal(&v1.DecideRequest{SessionId: "s", ExecId: "e", ExecEpoch: 1, BizVersion: "v", FactsThrough: 1, NewFacts: []*v1.Event{
		{SessionId: "s", Seq: 1, Envelope: &v1.EventEnvelope{Mandatory: []*v1.MandatoryConstraint{{Kind: "private", Version: 1}}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		validator v1.MandatoryValidator
		want      int
	}{
		{"undeclared", func(*v1.MandatoryConstraint) bool { return true }, http.StatusUnprocessableEntity},
		{"missing validator", nil, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			h := kernel.DeciderHandler{SupportedMandatoryKinds: []string{"public"}, Mandatory: tc.validator, Decide: func(context.Context, *v1.DecideRequest, kernel.DraftWriter) (*v1.Proposal, error) {
				calls++
				return nil, nil
			}}
			for _, handler := range []http.Handler{h.Handler(), h.DecideHTTPHandler()} {
				req := httptest.NewRequest(http.MethodPost, "/decide", bytes.NewReader(body))
				req.Header.Set("Content-Type", kernel.ContentTypeJSON)
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, req)
				if w.Code != tc.want || calls != 0 {
					t.Errorf("status=%d calls=%d want=%d", w.Code, calls, tc.want)
				}
			}
		})
	}
}
