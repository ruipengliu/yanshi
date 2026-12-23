package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/memoutbox"
)

func TestOutboxWithoutV2Keys(t *testing.T) {
	api := &httpapi.Server{Outbox: memoutbox.New(), OutboxWait: time.Millisecond}
	handler := api.Handler()
	for _, path := range []string{
		"/v2/outbox/partitions",
		"/v2/outbox/partitions/handle/events",
		"/v2/outbox/partitions/handle/recovery",
	} {
		t.Run(path, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path+"?business_line=demo", nil)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), `"code":"outbox_unavailable"`) {
				t.Fatalf("status = %d, want 503: %s", w.Code, w.Body)
			}
		})
	}
}

func TestOutboxV2OutputEnvelopesSerialization(t *testing.T) {
	e := newAuthzEnv(t)
	store := e.api.Outbox.(*memoutbox.Store)
	delivered := outbox.Envelope{
		EnvelopeID: outbox.ID("ses_v1_000_000_o", 1, outbox.OutputDelivered), BusinessLine: "demo", EndUser: "u1",
		SessionID: "ses_v1_000_000_o", Seq: 1, Kind: outbox.OutputDelivered,
		RunID: "exec-1", ProposalID: "prop-1", EffectID: "eff-1",
	}
	blocked := outbox.Envelope{
		EnvelopeID: outbox.ID("ses_v1_000_000_o", 2, outbox.OutputBlocked), BusinessLine: "demo", EndUser: "u1",
		SessionID: "ses_v1_000_000_o", Seq: 2, Kind: outbox.OutputBlocked,
		RunID: "exec-2", ProposalID: "prop-2", EffectID: "eff-2", Reason: "moderation_blocked",
	}
	if err := store.Commit(context.Background(), []outbox.Envelope{delivered, blocked}, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	handle := e.api.OutboxTokens.Handle("demo", 0)
	code, body := e.do(t, http.MethodGet, "/v2/outbox/partitions/"+handle+"/events?kinds=output_delivered,output_blocked", e.token(t, "demo/", time.Hour), nil)
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%s", code, body)
	}
	var resp struct {
		Events []struct {
			EnvelopeID string `json:"envelope_id"`
			Kind       string `json:"kind"`
			ExecID     string `json:"exec_id"`
			ProposalID string `json:"proposal_id"`
			EffectID   string `json:"effect_id"`
			Reason     string `json:"reason"`
		} `json:"events"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("unmarshal failed: %v %s", err, body)
	}
	var matched []struct {
		EnvelopeID string `json:"envelope_id"`
		Kind       string `json:"kind"`
		ExecID     string `json:"exec_id"`
		ProposalID string `json:"proposal_id"`
		EffectID   string `json:"effect_id"`
		Reason     string `json:"reason"`
	}
	for _, ev := range resp.Events {
		if ev.ExecID == "exec-1" || ev.ExecID == "exec-2" {
			matched = append(matched, ev)
		}
	}
	if len(matched) != 2 {
		t.Fatalf("got %d matching events, want 2: %s", len(matched), body)
	}
	if matched[0].Kind != "output_delivered" || matched[0].ExecID != "exec-1" ||
		matched[0].ProposalID != "prop-1" || matched[0].EffectID != "eff-1" || matched[0].Reason != "" {
		t.Fatalf("unexpected output_delivered payload: %+v", matched[0])
	}
	if matched[1].Kind != "output_blocked" || matched[1].ExecID != "exec-2" ||
		matched[1].ProposalID != "prop-2" || matched[1].EffectID != "eff-2" || matched[1].Reason != "moderation_blocked" {
		t.Fatalf("unexpected output_blocked payload: %+v", matched[1])
	}
}
