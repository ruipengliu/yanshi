package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestOutboxWithoutV2Keys(t *testing.T) {
	api := &httpapi.Server{Outbox: memstore.New(memstore.Options{}).CoreStores().Outbox, OutboxWait: time.Millisecond}
	handler := api.Handler()
	for _, path := range []string{
		"/v1/outbox/partitions",
		"/v1/outbox/partitions/handle/events",
		"/v1/outbox/partitions/handle/recovery",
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
	cores := memstore.New(memstore.Options{}).CoreStores()
	e.api.Outbox = cores.Outbox
	delivered := outbox.Envelope{
		EnvelopeID: outbox.ID("ses_v1_000_000_o", 1, outbox.OutputDelivered), BusinessLine: "demo", EndUser: "u1",
		SessionID: "ses_v1_000_000_o", Seq: 1, Kind: outbox.OutputDelivered,
		ExecID: "exec-1", ProposalID: "prop-1", EffectID: "eff-1",
	}
	blocked := outbox.Envelope{
		EnvelopeID: outbox.ID("ses_v1_000_000_o", 2, outbox.OutputBlocked), BusinessLine: "demo", EndUser: "u1",
		SessionID: "ses_v1_000_000_o", Seq: 2, Kind: outbox.OutputBlocked,
		ExecID: "exec-2", ProposalID: "prop-2", EffectID: "eff-2", Reason: "moderation_blocked",
	}
	if _, err := cores.SessionTx.Transact(context.Background(), storage.Scope{SessionID: "ses_v1_000_000_o", BusinessLine: "demo", EndUser: "u1"}, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			Outbox: []outbox.Envelope{delivered, blocked},
			Events: []*v1.Event{
				{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "demo", EndUser: "u1"}}},
				{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "u1"}}},
			},
		}, nil
	}); err != nil {
		t.Fatal(err)
	}
	handle := e.api.OutboxTokens.Handle("demo", 0)
	code, body := e.do(t, http.MethodGet, "/v1/outbox/partitions/"+handle+"/events?kinds=output_delivered,output_blocked", e.token(t, "demo/", time.Hour), nil)
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%s", code, body)
	}
	var resp struct {
		Events []struct {
			EnvelopeID string `json:"envelopeId"`
			Kind       string `json:"kind"`
			ExecID     string `json:"execId"`
			ProposalID string `json:"proposalId"`
			EffectID   string `json:"effectId"`
			Reason     string `json:"reason"`
		} `json:"events"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("unmarshal failed: %v %s", err, body)
	}
	var matched []struct {
		EnvelopeID string `json:"envelopeId"`
		Kind       string `json:"kind"`
		ExecID     string `json:"execId"`
		ProposalID string `json:"proposalId"`
		EffectID   string `json:"effectId"`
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

// 读取扩展是信任边界。即使第一页开头合法，也不能在整页验证前外发或签发下一页令牌。
type invalidOutboxReader struct {
	outbox.Reader
	page outbox.Page
	head string
}

func (r invalidOutboxReader) Read(context.Context, outbox.Request) (outbox.Page, error) {
	return r.page, nil
}

func (r invalidOutboxReader) Head(context.Context, outbox.Request) (string, error) {
	return r.head, nil
}

func TestOutboxV2RejectsInvalidReaderPage(t *testing.T) {
	const sid = "ses_v1_000_000_private_marker"
	event := func(n uint64) outbox.Envelope {
		return outbox.Envelope{
			EnvelopeID: outbox.ID(sid, n, outbox.ExecutionCompleted), BusinessLine: "demo",
			SessionID: sid, Seq: n, Kind: outbox.ExecutionCompleted,
		}
	}
	for name, corrupt := range map[string]func(*outbox.Page){
		"line":      func(p *outbox.Page) { p.Events[1].BusinessLine = "other" },
		"kind":      func(p *outbox.Page) { p.Events[1] = outbox.Deleted("demo", sid, "erase", "") },
		"identity":  func(p *outbox.Page) { p.Events[1].Seq++ },
		"payload":   func(p *outbox.Page) { p.Events[1].Reason = "private_marker" },
		"oversized": func(p *outbox.Page) { p.Events = append(p.Events, event(3)) },
		"missing":   func(p *outbox.Page) { p.Next = "" },
		"too_long":  func(p *outbox.Page) { p.Next = strings.Repeat("x", 4097) },
	} {
		t.Run(name, func(t *testing.T) {
			e := newAuthzFixture(t)
			page := outbox.Page{Events: []outbox.Envelope{event(1), event(2)}, Next: "next"}
			corrupt(&page)
			e.api.Outbox = invalidOutboxReader{Reader: e.api.Outbox, page: page}
			e.srv = httptest.NewServer(e.api.Handler())
			t.Cleanup(e.srv.Close)
			handle := e.api.OutboxTokens.Handle("demo", 0)
			path := "/v1/outbox/partitions/" + handle + "/events?kinds=execution_completed&limit=2"
			status, body := e.do(t, http.MethodGet, path, e.token(t, "demo/", time.Hour), nil)
			if status != http.StatusServiceUnavailable || strings.Contains(body, "private_marker") ||
				strings.Contains(body, "nextToken") || strings.Contains(body, "envelopeId") {
				t.Fatalf("invalid page status %d, exposed data or cursor", status)
			}
		})
	}
}

func TestOutboxV2DiscoveryRequiresUsableHead(t *testing.T) {
	for _, head := range []string{"", strings.Repeat("x", 4097)} {
		e := newAuthzFixture(t)
		e.api.Outbox = invalidOutboxReader{Reader: e.api.Outbox, head: head}
		e.srv = httptest.NewServer(e.api.Handler())
		t.Cleanup(e.srv.Close)
		status, body := e.do(t, http.MethodGet, "/v1/outbox/partitions", e.token(t, "demo/", time.Hour), nil)
		if status != http.StatusOK || !strings.Contains(body, "OUTBOX_PARTITION_STATUS_UNAVAILABLE") ||
			strings.Contains(body, "recoveryToken") {
			t.Errorf("discovery with %d-byte head returned status %d or advertised an invalid token", len(head), status)
		}
	}
}
