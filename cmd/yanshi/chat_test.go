package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func TestChatDoesNotLoseApprovalOnFailure(t *testing.T) {
	chat := &chatSession{sid: "s", out: io.Discard}
	require := func(id string) {
		t.Helper()
		err := chat.render(&v2.Event{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{EffectId: id}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	require("first")
	require("second")
	n := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		if r.URL.Path != "/v2/sessions/s/approvals/first" {
			t.Error("approved a different effect")
		}
		if n == 1 {
			http.Error(w, "private-marker", http.StatusServiceUnavailable)
			return
		}
		// 先从订阅收到决定，再收到 HTTP 确认。不能把下一个待审批项一起移除。
		if err := chat.render(&v2.Event{Payload: &v2.Event_ApprovalDecided{ApprovalDecided: &v2.ApprovalDecided{EffectId: "first"}}}); err != nil {
			t.Error(err)
		}
		w.WriteHeader(204)
	}))
	defer server.Close()
	chat.gateway = &kernel.Client{BaseURL: server.URL}
	if err := chat.command(t.Context(), "/approve first"); err == nil || strings.Contains(err.Error(), "private-marker") {
		t.Fatal("approval failure hidden or unsafe")
	}
	if !slices.Equal(chat.approvals, []string{"first", "second"}) {
		t.Fatal("failed approval consumed")
	}
	if err := chat.command(t.Context(), "/deny first"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(chat.approvals, []string{"second"}) {
		t.Fatal("approval queue advanced twice")
	}
}

func TestChatLateReceiptDoesNotReviveCompletedExecution(t *testing.T) {
	chat := &chatSession{sid: "s", out: io.Discard}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			InputID string `json:"input_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.InputID == "" {
			t.Error("missing id")
		}
		events := []*v2.Event{
			{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{InputId: req.InputID, ExecId: "e"}}},
			{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{ExecId: "e", ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}},
		}
		for _, e := range events {
			if err := chat.render(e); err != nil {
				t.Error(err)
			}
		}
		w.WriteHeader(202)
		_, _ = io.WriteString(w, `{"exec_id":"e"}`)
	}))
	defer server.Close()
	chat.gateway = &kernel.Client{BaseURL: server.URL}
	if err := chat.command(t.Context(), "hello"); err != nil {
		t.Fatal(err)
	}
	if chat.active != "" {
		t.Fatal("late HTTP receipt revived execution")
	}
}

func TestChatDisplaysCommittedPublicReply(t *testing.T) {
	var out bytes.Buffer
	chat := &chatSession{out: &out}
	intent, err := kernel.NewOutputIntent("i", "user", "正文", "语音")
	if err != nil {
		t.Fatal(err)
	}
	e := feed.Public(&v2.Event{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{ExecId: "e", EffectId: "o", ParamsJson: intent.GetParamsJson()}}})
	if err := chat.render(e); err != nil || !strings.Contains(out.String(), "正文") {
		t.Fatal("public reply text missing")
	}
}

// 审批列表在用户打字时仍会变化，裸命令不能把原本给 A 的决定转交给 B。
func TestChatApprovalBoundToDisplayedEffect(t *testing.T) {
	var text bytes.Buffer
	c := &chatSession{sid: "s", out: &text}
	for _, id := range []string{"first", "second"} {
		if err := c.render(&v2.Event{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{EffectId: id, Summary: "summary"}}}); err != nil {
			t.Fatal(err)
		}
	}
	calls := make(chan string, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls <- r.URL.Path
		w.WriteHeader(204)
	}))
	defer srv.Close()
	c.gateway = &kernel.Client{BaseURL: srv.URL}
	for _, line := range []string{"/approve", "/deny unknown"} {
		if err := c.command(t.Context(), line); err == nil {
			t.Error("unbound decision accepted")
		}
	}
	if len(calls) != 0 {
		t.Fatal("submitted an unbound decision")
	}
	if !strings.Contains(text.String(), "/approve second") || !strings.Contains(text.String(), "/deny second") {
		t.Fatal("command did not display binding")
	}
	if err := c.command(t.Context(), "/approve second"); err != nil {
		t.Fatal(err)
	}
	if err := c.command(t.Context(), "/approve second"); err == nil {
		t.Fatal("repeated decision re-assigned")
	}
	if err := c.command(t.Context(), "/approve"); err == nil {
		t.Fatal("bare decision accepted after list changed")
	}
	if len(calls) != 1 || <-calls != "/v2/sessions/s/approvals/second" || !slices.Equal(c.approvals, []string{"first"}) {
		t.Fatal("wrong approval target")
	}
}
