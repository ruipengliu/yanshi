package httpadapter

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
)

func TestClientProtoJSONNegotiationOn415(t *testing.T) {
	var protobufHits, jsonHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "application/json" {
			protobufHits.Add(1)
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		jsonHits.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req v1.ReconcileRequest
		if err := protojson.Unmarshal(body, &req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		resp, err := protojson.Marshal(&v1.ReconcileResponse{
			Evidence: &v1.AdapterEvidence{
				ReceiverReceiptId: "rcpt-" + req.GetEffectId(),
				OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			},
		})
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(resp)
	}))
	defer srv.Close()

	c, err := New("py-adapter", srv.URL, "tok", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	row := effect.Effect{
		Key:           effect.Key{SessionID: "ses-1", EffectID: "eff-1"},
		AdapterID:     "py-adapter",
		CapabilityID:  "send_mail",
		DispatchStage: effect.DispatchStarted,
		DispatchEpoch: 1,
	}
	ev, err := c.Reconcile(t.Context(), row)
	if err != nil {
		t.Fatalf("first Reconcile with 415 fallback failed: %v", err)
	}
	if ev == nil || ev.ReceiverReceiptID != "rcpt-eff-1" || ev.Outcome != effect.Succeeded {
		t.Fatalf("unexpected evidence: %+v", ev)
	}
	if !c.UseJSON() || protobufHits.Load() != 1 || jsonHits.Load() != 1 {
		t.Fatalf("expected 1 protobuf probe + 1 json hit, got useJSON=%v pb=%d json=%d", c.UseJSON(), protobufHits.Load(), jsonHits.Load())
	}

	// 后续调用应记住 preferJSON，直接发送 application/json，不再触发 415 探测。
	if _, err := c.Reconcile(t.Context(), row); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
	if protobufHits.Load() != 1 || jsonHits.Load() != 2 {
		t.Fatalf("expected cached preferJSON without second 415, got pb=%d json=%d", protobufHits.Load(), jsonHits.Load())
	}
}
