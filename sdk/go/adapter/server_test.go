package adapter_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type stubBaseAdapter struct {
	spec *v1.AdapterCapabilitySpec
}

func (s stubBaseAdapter) Spec() *v1.AdapterCapabilitySpec { return s.spec }
func (s stubBaseAdapter) Prepare(context.Context, *v1.PrepareRequest) (*v1.PrepareResponse, error) {
	return &v1.PrepareResponse{}, nil
}
func (s stubBaseAdapter) Dispatch(context.Context, *v1.DispatchRequest) (*v1.DispatchResponse, error) {
	return &v1.DispatchResponse{Evidence: &v1.AdapterEvidence{ReceiverReceiptId: "legacy"}}, nil
}
func (s stubBaseAdapter) Reconcile(context.Context, *v1.ReconcileRequest) (*v1.ReconcileResponse, error) {
	return &v1.ReconcileResponse{}, nil
}
func (s stubBaseAdapter) Cancel(context.Context, *v1.CancelEffectRequest) (*v1.CancelEffectResponse, error) {
	return &v1.CancelEffectResponse{}, nil
}

func TestProtectedHandlerAndGuardedControlledAdapter(t *testing.T) {
	f := newControlled(t, false, true)
	dispatched := 0
	guarded := &adapter.GuardedControlledAdapter{
		Adapter: stubBaseAdapter{spec: f.expected.Spec},
		Desc: adapter.Descriptor{
			AdapterID:     f.expected.AdapterID,
			ReceiverID:    f.expected.ReceiverID,
			BusinessLines: f.expected.AllowedBusinessLines,
			Recipient:     f.expected.ExpectedRecipient,
			Resource:      f.d.Command.Resource,
		},
		Guard: f.guard,
		Expectation: func(*v1.ControlledDispatch) adapter.ControlledExpectation {
			return f.expected
		},
		OnDispatch: func(_ context.Context, _ *v1.ControlledDispatch, d adapter.ControlledDecision) (*v1.DispatchResponse, error) {
			dispatched++
			if d.ApprovalJTI != "approval" {
				return nil, errors.New("unexpected approval jti")
			}
			return &v1.DispatchResponse{
				Evidence: &v1.AdapterEvidence{ReceiverReceiptId: "rcpt-1"},
			}, nil
		},
	}

	srv := httptest.NewServer(adapter.NewProtectedHandler(adapter.ServerConfig{
		Token:    "adapter-secret",
		Adapters: []adapter.Adapter{guarded},
	}))
	defer srv.Close()

	// GET /readyz is unauthenticated and sets Cache-Control: no-store.
	resp, err := srv.Client().Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("/readyz status=%d cache-control=%q", resp.StatusCode, resp.Header.Get("Cache-Control"))
	}

	// Missing or wrong adapter token returns 401.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/adapter/descriptors", bytes.NewReader([]byte(`{}`)))
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}

	// Legacy /v1/adapter/dispatch is blocked by default with 403.
	legacyBody, _ := protojson.Marshal(&v1.DispatchRequest{CapabilityId: "mail"})
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/v1/adapter/dispatch", bytes.NewReader(legacyBody))
	req.Header.Set("Content-Type", adapter.ContentTypeJSON)
	req.Header.Set(adapter.AdapterTokenHeader, "adapter-secret")
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on legacy dispatch, got %d", resp.StatusCode)
	}

	// Valid JSON controlled-dispatch invokes ProofGuard then OnDispatch.
	f.issue(t, 1)
	jsonBody, err := protojson.Marshal(f.d)
	if err != nil {
		t.Fatal(err)
	}
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/v1/adapter/controlled-dispatch", bytes.NewReader(jsonBody))
	req.Header.Set("Content-Type", adapter.ContentTypeJSON)
	req.Header.Set(adapter.AdapterTokenHeader, "adapter-secret")
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Evidence struct {
			ReceiverReceiptID string `json:"receiverReceiptId"`
		} `json:"evidence"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		resp.Body.Close()
		t.Fatalf("decode json response: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || out.Evidence.ReceiverReceiptID != "rcpt-1" || dispatched != 1 {
		t.Fatalf("json controlled-dispatch status=%d receipt=%q dispatched=%d", resp.StatusCode, out.Evidence.ReceiverReceiptID, dispatched)
	}

	// Valid Protobuf controlled-dispatch also succeeds.
	f.issue(t, 2)
	protoBody, err := proto.Marshal(f.d)
	if err != nil {
		t.Fatal(err)
	}
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/v1/adapter/controlled-dispatch", bytes.NewReader(protoBody))
	req.Header.Set("Content-Type", adapter.ContentTypeProto)
	req.Header.Set(adapter.AdapterTokenHeader, "adapter-secret")
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || dispatched != 2 {
		t.Fatalf("proto controlled-dispatch status=%d dispatched=%d", resp.StatusCode, dispatched)
	}

	// Tampered execution proof is rejected before OnDispatch executes.
	f.issue(t, 3)
	bad := proto.CloneOf(f.d)
	bad.Authorization.ExecutionProof = "tampered.token.sig"
	badBody, _ := protojson.Marshal(bad)
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/v1/adapter/controlled-dispatch", bytes.NewReader(badBody))
	req.Header.Set("Content-Type", adapter.ContentTypeJSON)
	req.Header.Set(adapter.AdapterTokenHeader, "adapter-secret")
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || dispatched != 2 {
		t.Fatalf("tampered proof status=%d dispatched=%d", resp.StatusCode, dispatched)
	}
}
