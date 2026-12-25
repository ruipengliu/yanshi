package httpadapter

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func TestHTTPAdapterRoundTripAndErrors(t *testing.T) {
	spec := &v2.AdapterCapabilitySpec{
		CapabilityId:             "charge",
		CapabilityVersion:        "1",
		CanonicalizerVersion:     "jcs",
		IdempotencyMode:          v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
		IdempotencyWindowSeconds: 60,
		ReconcileMode:            v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
		CancelMode:               v2.CancelMode_CANCEL_MODE_REQUEST,
		RequiresPrepare:          true,
	}
	specJSON, err := protojson.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	statusOverride := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(adapterTokenHeader) != "secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if statusOverride != 0 {
			http.Error(w, "forced", statusOverride)
			return
		}
		body, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case HTTPPrefix + "descriptors":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"adapter_id": "billing", "receiver_id": "billing:main",
				"business_lines": []string{"bl"}, "recipient": "svc", "resource": "inv",
				"spec": json.RawMessage(specJSON),
			}})
		case HTTPPrefix + "prepare":
			req := new(v2.PrepareRequest)
			if err := proto.Unmarshal(body, req); err != nil {
				http.Error(w, "bad", http.StatusBadRequest)
				return
			}
			out, _ := proto.Marshal(&v2.PrepareResponse{ImmutableCommand: req.ParamsJson, ResourceVersion: "v1"})
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(out)
		case HTTPPrefix + "controlled-dispatch":
			out, _ := proto.Marshal(&v2.DispatchResponse{Evidence: &v2.AdapterEvidence{
				ReceiverReceiptId: "rcpt-1", OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING,
			}})
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(out)
		case HTTPPrefix + "reconcile":
			out, _ := proto.Marshal(&v2.ReconcileResponse{Evidence: &v2.AdapterEvidence{
				ReceiverReceiptId: "rcpt-2", OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			}})
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(out)
		case HTTPPrefix + "cancel":
			out, _ := proto.Marshal(&v2.CancelEffectResponse{Evidence: &v2.AdapterEvidence{
				ReceiverReceiptId: "rcpt-3", OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				CancelDisposition: v2.CancelDisposition_CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED,
			}})
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(out)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cl, err := New("billing", srv.URL, "secret", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	descs, err := cl.Descriptors(ctx)
	if err != nil || len(descs) != 1 {
		t.Fatalf("Descriptors = %v, %v", descs, err)
	}
	reg := authority.AdapterRegistration{
		AdapterID: "billing", ReceiverID: "billing:main", BusinessLine: "bl",
		Recipient: "svc", Resource: "inv", Spec: spec, Preparer: cl.Prepare,
	}
	if err := VerifyCatalog(descs, []authority.AdapterRegistration{reg}); err != nil {
		t.Fatal(err)
	}
	prep, err := cl.Prepare(ctx, &v2.PrepareRequest{CapabilityId: "charge", CapabilityVersion: "1", ParamsJson: []byte(`{"a":1}`)})
	if err != nil || prep.GetResourceVersion() != "v1" {
		t.Fatalf("Prepare = %v, %v", prep, err)
	}
	row := effect.Effect{
		Key: effect.Key{SessionID: "s1", EffectID: "e1"}, AdapterID: "billing",
		Recipient: "svc", CapabilityID: "charge", CapabilityVersion: "1",
		ParamsSHA256: "abc", DispatchEpoch: 1, DispatchStage: effect.DispatchStarted,
	}
	if _, err := cl.Dispatch(ctx, row); !errors.Is(err, adapter.ErrExecutionDenied) {
		t.Fatalf("legacy Dispatch = %v", err)
	}
	ev, err := cl.DispatchControlled(ctx, row, &v2.ControlledDispatch{ProtocolVersion: 1})
	if err != nil || ev.Outcome != effect.Pending || ev.ReceiverReceiptID != "rcpt-1" {
		t.Fatalf("DispatchControlled = %+v, %v", ev, err)
	}
	ev, err = cl.Reconcile(ctx, row)
	if err != nil || ev.Outcome != effect.Succeeded || ev.ReceiverReceiptID != "rcpt-2" {
		t.Fatalf("Reconcile = %+v, %v", ev, err)
	}
	ev, err = cl.Cancel(ctx, row)
	if err != nil || !ev.CancellationVerified || ev.Outcome != effect.FailedConfirmed {
		t.Fatalf("Cancel = %+v, %v", ev, err)
	}

	for code, want := range map[int]error{
		http.StatusUnauthorized: adapter.ErrInvalidToken,
		http.StatusForbidden:    adapter.ErrExecutionDenied,
		http.StatusConflict:     adapter.ErrReplayConflict,
		http.StatusGone:         adapter.ErrDispatchDeadline,
		http.StatusBadRequest:   effect.ErrInvalid,
	} {
		statusOverride = code
		if _, err := cl.Reconcile(ctx, row); !errors.Is(err, want) {
			t.Fatalf("status %d got %v, want %v", code, err, want)
		}
	}
}
