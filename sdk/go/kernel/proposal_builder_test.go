package kernel_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func TestProposalBuilderWithDeciderHandler(t *testing.T) {
	h := kernel.DeciderHandler{
		Decide: func(_ context.Context, req *v1.DecideRequest, draft kernel.DraftWriter) (*v1.Proposal, error) {
			msg := kernel.LastUserText(req)
			if err := draft.SendDelta("echo: "+msg, ""); err != nil {
				return nil, err
			}
			return kernel.NewProposal(req).
				Snapshot([]byte(`{"turn":1}`), "v1").
				Output("out_1", "user:u1", "echo: "+msg).
				Done().
				Build()
		},
	}.Handler()

	decideReq := &v1.DecideRequest{
		SessionId:    "ses_1",
		ExecId:       "exec_1",
		BizVersion:   "v1",
		ExecEpoch:    1,
		StateRev:     0,
		FactsThrough: 2,
		ConsumedSeq:  0,
		NewFacts: []*v1.Event{
			{Id: "e1", SessionId: "ses_1", Seq: 1, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u1"}}},
			{Id: "e2", SessionId: "ses_1", Seq: 2, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec_1",
				Input:  []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hello"}}}},
			}}},
		},
	}
	body, err := protojson.Marshal(decideReq)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", kernel.ContentTypeJSON)
	req.Header.Set("Accept", kernel.ContentTypeNDJSON)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	lines := strings.Split(strings.TrimSpace(rec.Body.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 NDJSON lines (delta + proposal), got %d: %s", len(lines), rec.Body.String())
	}
	var line2 struct {
		Proposal json.RawMessage `json:"proposal"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &line2); err != nil {
		t.Fatal(err)
	}
	prop, err := v1.DecodeProposalJSON(line2.Proposal, nil)
	if err != nil {
		t.Fatalf("DecodeProposalJSON: %v", err)
	}
	if prop.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE || len(prop.GetIntents()) != 1 {
		t.Fatalf("unexpected proposal: %+v", prop)
	}
}

func TestProposalBuilderCapabilityAndWaitTimer(t *testing.T) {
	req := &v1.DecideRequest{ExecId: "exec_2", ExecEpoch: 3, StateRev: 1, FactsThrough: 9}
	prop, err := kernel.NewProposal(req).
		Capability("cap_1", "send_mail", "v1", "smtp", "mail://out", map[string]any{"to": "a@b.com"}, nil).
		WaitTimer(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	if prop.GetProposalId() == "" || len(prop.GetIntents()) != 1 || prop.GetIntents()[0].GetSafetyProjection().GetPayloadSha256() == "" {
		t.Fatalf("unexpected capability proposal: %+v", prop)
	}
	if prop.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER {
		t.Fatalf("control=%v", prop.GetControl())
	}
}
