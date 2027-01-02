package kernel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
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

func TestMatchEffectOutcomeAndProposalControl(t *testing.T) {
	cases := []struct {
		knowledge v1.OutcomeKnowledge
		want      string
	}{
		{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING, "pending"},
		{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED, "succeeded"},
		{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED, "failed"},
		{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN, "unknown"},
		{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW, "conflicted"},
	}
	matcher := kernel.EffectOutcomeMatcher[string]{
		Pending:          func(kernel.EffectOutcome) string { return "pending" },
		Succeeded:        func(kernel.EffectOutcome, *v1.EffectResultBody) string { return "succeeded" },
		FailedConfirmed:  func(kernel.EffectOutcome) string { return "failed" },
		Unknown:          func(kernel.EffectOutcome) string { return "unknown" },
		ConflictedReview: func(kernel.EffectOutcome) string { return "conflicted" },
	}
	for _, tc := range cases {
		got, err := kernel.MatchEffectOutcome(kernel.EffectOutcome{Knowledge: tc.knowledge}, matcher)
		if err != nil || got != tc.want {
			t.Fatalf("%s: got=%q err=%v want=%q", tc.knowledge, got, err, tc.want)
		}
	}
	if _, err := kernel.MatchEffectOutcome(kernel.EffectOutcome{}, matcher); err == nil {
		t.Fatal("unspecified knowledge must fail closed")
	}
	req := &v1.DecideRequest{ExecId: "e", ExecEpoch: 1, StateRev: 2, FactsThrough: 3}
	prop, err := kernel.NewProposal(req).Control(kernel.FailControl{FailureCode: "boom"}).Build()
	if err != nil || prop.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL || prop.GetControl().GetFailureCode() != "boom" {
		t.Fatalf("Control(FailControl) = %v, %v", prop.GetControl(), err)
	}
	if _, err := kernel.NewProposal(req).Control(nil).Build(); err == nil {
		t.Fatal("nil control must fail closed")
	}
}

func TestCapabilitySpec(t *testing.T) {
	type transfer struct {
		Amount string `json:"amount"`
		To     string `json:"to"`
	}
	spec := kernel.DefineCapability("transfer", "", func(p transfer) (kernel.CapabilityBinding, error) {
		return kernel.CapabilityBinding{
			Recipient:    "bank",
			Resource:     p.To,
			Texts:        []string{"Transfer " + p.Amount},
			ArtifactRefs: []string{"artifact://memo"},
			ExternalURLs: []string{"https://bank.example/tx"},
			DataLabels:   []string{"financial"},
		}, nil
	})
	req := &v1.DecideRequest{
		Capabilities: []*v1.CapabilitySummary{{CapabilityId: "transfer", CapabilityVersion: "v2"}},
	}
	intent, err := spec.IntentFor(req, "i1", transfer{Amount: "500", To: "acct-1"})
	if err != nil {
		t.Fatalf("IntentFor: %v", err)
	}
	if intent.GetCapabilityId() != "transfer" || intent.GetCapabilityVersion() != "v2" ||
		intent.GetRecipient() != "bank" || intent.GetResource() != "acct-1" ||
		intent.GetSafetyProjection().GetRecipient() != "bank" ||
		len(intent.GetSafetyProjection().GetPayloadSha256()) != 64 ||
		len(intent.GetArtifactRefs()) != 1 || len(intent.GetDataLabels()) != 1 {
		t.Fatalf("unexpected intent: %+v", intent)
	}
	// Missing advertised version when defaultVersion is empty must fail closed.
	if _, err := spec.IntentFor(&v1.DecideRequest{}, "i1", transfer{Amount: "1", To: "a"}); err == nil {
		t.Fatal("missing version must fail closed")
	}
	// Conflicting default vs advertised version must fail closed.
	pinned := kernel.DefineCapability("transfer", "v1", func(p transfer) (kernel.CapabilityBinding, error) {
		return kernel.CapabilityBinding{Recipient: "bank", Resource: p.To}, nil
	})
	if _, err := pinned.IntentFor(req, "i1", transfer{Amount: "1", To: "a"}); err == nil {
		t.Fatal("version mismatch must fail closed")
	}
	// Non-object params must fail closed.
	bad := kernel.DefineCapability("bad", "v1", func([]string) (kernel.CapabilityBinding, error) {
		return kernel.CapabilityBinding{Recipient: "bank"}, nil
	})
	if _, err := bad.Intent("i1", []string{"x"}); err == nil {
		t.Fatal("non-object params must fail closed")
	}
}

func TestLastUserTextAndCancelIntentGoldenVectors(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "testdata", "decider", "last_user_text.json"))
	if err != nil {
		t.Fatalf("read golden vectors: %v", err)
	}
	var doc struct {
		LastUserTextCases []struct {
			Name    string          `json:"name"`
			Request json.RawMessage `json:"request"`
			Want    string          `json:"want"`
		} `json:"last_user_text_cases"`
		CancelIntentCase struct {
			IntentID       string          `json:"intent_id"`
			TargetEffectID string          `json:"target_effect_id"`
			Want           json.RawMessage `json:"want"`
		} `json:"cancel_intent_case"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal golden vectors: %v", err)
	}
	if len(doc.LastUserTextCases) == 0 {
		t.Fatal("missing last_user_text_cases")
	}
	for _, tc := range doc.LastUserTextCases {
		t.Run("last_user_text/"+tc.Name, func(t *testing.T) {
			var req v1.DecideRequest
			if err := protojson.Unmarshal(tc.Request, &req); err != nil {
				t.Fatalf("protojson.Unmarshal: %v", err)
			}
			if err := v1.ValidateDecide(&req); err != nil {
				t.Fatalf("ValidateDecide: %v", err)
			}
			if got := kernel.LastUserText(&req); got != tc.Want {
				t.Fatalf("LastUserText = %q, want %q", got, tc.Want)
			}
		})
	}

	t.Run("cancel_intent", func(t *testing.T) {
		intent, err := kernel.NewCancelIntent(doc.CancelIntentCase.IntentID, doc.CancelIntentCase.TargetEffectID)
		if err != nil {
			t.Fatalf("NewCancelIntent: %v", err)
		}
		gotJSON, err := protojson.Marshal(intent)
		if err != nil {
			t.Fatalf("protojson.Marshal: %v", err)
		}
		gotCanon, err := jcs.Canonicalize(gotJSON)
		if err != nil {
			t.Fatalf("Canonicalize got: %v", err)
		}
		wantCanon, err := jcs.Canonicalize(doc.CancelIntentCase.Want)
		if err != nil {
			t.Fatalf("Canonicalize want: %v", err)
		}
		if !bytes.Equal(gotCanon, wantCanon) {
			t.Fatalf("cancel intent mismatch:\ngot:  %s\nwant: %s", gotCanon, wantCanon)
		}
	})
}
