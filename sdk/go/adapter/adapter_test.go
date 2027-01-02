package adapter_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type fakeControlledAdapter struct {
	spec       *v1.AdapterCapabilitySpec
	descriptor adapter.Descriptor
	err        error
}

func (f *fakeControlledAdapter) Spec() *v1.AdapterCapabilitySpec { return f.spec }
func (f *fakeControlledAdapter) Descriptor() adapter.Descriptor  { return f.descriptor }

func (f *fakeControlledAdapter) Prepare(_ context.Context, req *v1.PrepareRequest) (*v1.PrepareResponse, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &v1.PrepareResponse{ImmutableCommand: req.GetParamsJson(), ResourceVersion: "v1"}, nil
}

func (f *fakeControlledAdapter) Dispatch(_ context.Context, _ *v1.DispatchRequest) (*v1.DispatchResponse, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &v1.DispatchResponse{Evidence: &v1.AdapterEvidence{ReceiverReceiptId: "legacy"}}, nil
}

func (f *fakeControlledAdapter) DispatchControlled(_ context.Context, _ *v1.ControlledDispatch) (*v1.DispatchResponse, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &v1.DispatchResponse{Evidence: &v1.AdapterEvidence{
		ReceiverReceiptId: "ctrl-1",
		OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING,
	}}, nil
}

func (f *fakeControlledAdapter) Reconcile(_ context.Context, _ *v1.ReconcileRequest) (*v1.ReconcileResponse, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &v1.ReconcileResponse{Evidence: &v1.AdapterEvidence{
		ReceiverReceiptId: "rec-1",
		OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
	}}, nil
}

func (f *fakeControlledAdapter) Cancel(_ context.Context, _ *v1.CancelEffectRequest) (*v1.CancelEffectResponse, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &v1.CancelEffectResponse{Evidence: &v1.AdapterEvidence{
		ReceiverReceiptId: "can-1",
		OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
	}}, nil
}

func TestHTTPHandlerDescriptorsProtoAndControlledDispatch(t *testing.T) {
	spec := &v1.AdapterCapabilitySpec{
		CapabilityId:             "charge",
		CapabilityVersion:        "1",
		CanonicalizerVersion:     "jcs",
		IdempotencyMode:          v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
		IdempotencyWindowSeconds: 60,
		ReconcileMode:            v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
		CancelMode:               v1.CancelMode_CANCEL_MODE_REQUEST,
		RequiresPrepare:          false,
	}
	fa := &fakeControlledAdapter{
		spec: spec,
		descriptor: adapter.Descriptor{
			AdapterID:     "billing",
			ReceiverID:    "billing:main",
			BusinessLines: []string{"bl"},
			Recipient:     "svc",
			Resource:      "inv",
			Spec:          spec,
		},
	}
	srv := httptest.NewServer(adapter.NewHTTPHandler(fa))
	defer srv.Close()

	// Legacy GET /v1/adapter/specs remains intact.
	resp, err := http.Get(srv.URL + "/v1/adapter/specs")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("specs failed: %v %v", resp, err)
	}
	_ = resp.Body.Close()

	// POST /v1/adapter/descriptors returns JSON array matching httpadapter.Client.
	resp, err = http.Post(srv.URL+"/v1/adapter/descriptors", adapter.ContentTypeJSON, bytes.NewReader([]byte("{}")))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("descriptors failed: %v %v", resp, err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var items []struct {
		AdapterID string          `json:"adapter_id"`
		Spec      json.RawMessage `json:"spec"`
	}
	if err := json.Unmarshal(raw, &items); err != nil || len(items) != 1 || items[0].AdapterID != "billing" {
		t.Fatalf("unexpected descriptors: %s err=%v", string(raw), err)
	}
	var gotSpec v1.AdapterCapabilitySpec
	if err := protojson.Unmarshal(items[0].Spec, &gotSpec); err != nil || gotSpec.GetCapabilityId() != "charge" {
		t.Fatalf("unexpected descriptor spec: %v %v", &gotSpec, err)
	}

	// Protobuf Prepare round-trip.
	prepBytes, _ := proto.Marshal(&v1.PrepareRequest{CapabilityId: "charge", ParamsJson: []byte(`{"a":1}`)})
	resp, err = http.Post(srv.URL+"/v1/adapter/prepare", adapter.ContentTypeProto, bytes.NewReader(prepBytes))
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != adapter.ContentTypeProto {
		t.Fatalf("proto prepare failed: %v %v", resp, err)
	}
	prepRaw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var prepResp v1.PrepareResponse
	if err := proto.Unmarshal(prepRaw, &prepResp); err != nil || prepResp.GetResourceVersion() != "v1" {
		t.Fatalf("bad proto prepare resp: %v %v", &prepResp, err)
	}

	// JSON Prepare round-trip.
	prepJSON, _ := protojson.Marshal(&v1.PrepareRequest{CapabilityId: "charge", ParamsJson: []byte(`{"a":1}`)})
	resp, err = http.Post(srv.URL+"/v1/adapter/prepare", adapter.ContentTypeJSON, bytes.NewReader(prepJSON))
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != adapter.ContentTypeJSON {
		t.Fatalf("json prepare failed: %v %v", resp, err)
	}
	_ = resp.Body.Close()

	// Controlled dispatch protobuf round-trip and ErrDispatchDeadline -> 410 Gone.
	f := newControlled(t, false, true)
	f.d.Request.CapabilityId = "charge"
	ctrlBytes, _ := proto.Marshal(f.d)
	resp, err = http.Post(srv.URL+"/v1/adapter/controlled-dispatch", adapter.ContentTypeProto, bytes.NewReader(ctrlBytes))
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != adapter.ContentTypeProto {
		t.Fatalf("controlled-dispatch failed: %v %v", resp, err)
	}
	ctrlRespRaw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var dispResp v1.DispatchResponse
	if err := proto.Unmarshal(ctrlRespRaw, &dispResp); err != nil || dispResp.GetEvidence().GetReceiverReceiptId() != "ctrl-1" {
		t.Fatalf("bad controlled-dispatch resp: %v %v", &dispResp, err)
	}

	fa.err = adapter.ErrDispatchDeadline
	resp, err = http.Post(srv.URL+"/v1/adapter/controlled-dispatch", adapter.ContentTypeProto, bytes.NewReader(ctrlBytes))
	if err != nil || resp.StatusCode != http.StatusGone {
		t.Fatalf("controlled-dispatch deadline status=%v err=%v, want 410", resp, err)
	}
	_ = resp.Body.Close()

	// Legacy /dispatch keeps 504 Gateway Timeout.
	legBytes, _ := protojson.Marshal(&v1.DispatchRequest{CapabilityId: "charge"})
	resp, err = http.Post(srv.URL+"/v1/adapter/dispatch", adapter.ContentTypeJSON, bytes.NewReader(legBytes))
	if err != nil || resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("legacy dispatch deadline status=%v err=%v, want 504", resp, err)
	}
	_ = resp.Body.Close()

	// Duplicate JSON keys must be rejected fail-closed with 400 Bad Request on both /prepare and /controlled-dispatch.
	dupPrepare := `{"capabilityId":"charge","capabilityId":"charge"}`
	resp, err = http.Post(srv.URL+"/v1/adapter/prepare", adapter.ContentTypeJSON, bytes.NewReader([]byte(dupPrepare)))
	if err != nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("duplicate key prepare status=%v err=%v, want 400", resp, err)
	}
	_ = resp.Body.Close()

	dupCtrl := `{"protocolVersion":1,"protocolVersion":1}`
	resp, err = http.Post(srv.URL+"/v1/adapter/controlled-dispatch", adapter.ContentTypeJSON, bytes.NewReader([]byte(dupCtrl)))
	if err != nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("duplicate key controlled-dispatch status=%v err=%v, want 400", resp, err)
	}
	_ = resp.Body.Close()
}
