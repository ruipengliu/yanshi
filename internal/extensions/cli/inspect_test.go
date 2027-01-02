package cli_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
)

func TestInspectReportIsZeroPIIAndCapturesCausalTree(t *testing.T) {
	const (
		secretUserInput   = "SECRET_USER_PROMPT_42"
		secretApprovalMsg = "SECRET_APPROVAL_SUMMARY_99"
		secretOutputText  = "SECRET_MODEL_REPLY_77"
		secretEndUser     = "alice@secret-corp.example"
	)
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	events := []*v1.Event{
		{
			Id: "ev1", SessionId: "ses_demo", Seq: 1, Time: timestamppb.New(base),
			Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
				BusinessLine: "acme", EndUser: secretEndUser,
				Target: &v1.TargetRef{TargetId: "assistant", Version: "v1"},
			}},
		},
		{
			Id: "ev2", SessionId: "ses_demo", Seq: 2, Time: timestamppb.New(base.Add(10 * time.Millisecond)),
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec_1", InputId: "in_1",
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: secretUserInput}}}},
			}},
		},
		{
			Id: "ev3", SessionId: "ses_demo", Seq: 3, Time: timestamppb.New(base.Add(20 * time.Millisecond)),
			Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
				ExecId: "exec_1", ExecEpoch: 1, BizVersion: "v1", StartSeq: 2,
			}},
		},
		{
			Id: "ev4", SessionId: "ses_demo", Seq: 4, Time: timestamppb.New(base.Add(50 * time.Millisecond)),
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "exec_1", ProposalId: "prop_1", ExecEpoch: 1, StateRev: 1, ConsumedSeq: 3,
				EffectIds:   []string{"eff_pay"},
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
			}},
		},
		{
			Id: "ev5", SessionId: "ses_demo", Seq: 5, Time: timestamppb.New(base.Add(60 * time.Millisecond)),
			Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
				ExecId: "exec_1", ExecEpoch: 1, EffectId: "eff_pay", Summary: secretApprovalMsg,
			}},
		},
		{
			Id: "ev6", SessionId: "ses_demo", Seq: 6, Time: timestamppb.New(base.Add(70 * time.Millisecond)),
			Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{
				ExecId: "exec_1", EffectId: "eff_pay", Approved: true, By: secretEndUser,
			}},
		},
		{
			Id: "ev7", SessionId: "ses_demo", Seq: 7, Time: timestamppb.New(base.Add(80 * time.Millisecond)),
			Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: "eff_pay", AdapterId: "http", DeliveryNo: 1, DispatchEpoch: 1,
			}},
		},
		{
			Id: "ev8", SessionId: "ses_demo", Seq: 8, Time: timestamppb.New(base.Add(110 * time.Millisecond)),
			Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId:         "eff_pay",
				OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
				EvidenceSha256:   "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
			}},
		},
		{
			Id: "ev9", SessionId: "ses_demo", Seq: 9, Time: timestamppb.New(base.Add(130 * time.Millisecond)),
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "exec_1", ProposalId: "prop_2", ExecEpoch: 1, StateRev: 2, ConsumedSeq: 8,
				EffectIds:   []string{"eff_out"},
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}},
		},
		{
			Id: "ev10", SessionId: "ses_demo", Seq: 10, Time: timestamppb.New(base.Add(140 * time.Millisecond)),
			Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: "eff_out", AdapterId: "output", DeliveryNo: 1, DispatchEpoch: 1,
				Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
				Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
					ExecId: "exec_1", ProposalId: "prop_2",
					ParamsJson:       []byte(`{"text":"` + secretOutputText + `"}`),
					SafetyProjection: &v1.SafetyProjection{Texts: []string{secretOutputText}},
				}},
			}},
		},
	}

	rawItems := make([]json.RawMessage, len(events))
	for i, e := range events {
		b, err := protojson.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		rawItems[i] = b
	}
	envelope, _ := json.Marshal(map[string]any{"events": rawItems})

	decoded, err := cli.DecodeEventsJSON(envelope)
	if err != nil || len(decoded) != len(events) {
		t.Fatalf("DecodeEventsJSON = (%d, %v)", len(decoded), err)
	}
	report := cli.BuildSessionReport(decoded)

	var textBuf bytes.Buffer
	if err := cli.RenderSessionReport(&textBuf, report); err != nil {
		t.Fatal(err)
	}
	jsonBytes, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}

	var compact bytes.Buffer
	if err := cli.RenderInspect(&compact, report); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"unverified", "Execution ", "Input accepted  seq=2", "Approval requested  seq=5", "Approval approved  seq=6", "Dispatch #1  epoch=1  seq=7", "Receipt sha256:abcdef123456  UNKNOWN", "Outcome UNKNOWN", "Output delivered  seq=10"} {
		if !strings.Contains(compact.String(), want) {
			t.Fatalf("missing %q", want)
		}
	}
	for _, output := range []string{textBuf.String(), string(jsonBytes), compact.String()} {
		for _, secret := range []string{secretUserInput, secretApprovalMsg, secretOutputText, secretEndUser} {
			if strings.Contains(output, secret) {
				t.Fatalf("PII leaked into inspect output: found %q in:\n%s", secret, output)
			}
		}
	}

	rendered := textBuf.String()
	id := feed.AuditID
	for _, want := range []string{
		"session " + id("ses_demo") + " bl=" + id("acme") + " target=" + id("assistant") + "@" + id("v1") + " seq=1..10 events=10",
		"exec " + id("exec_1") + " [done] epoch=1 rev=2 seq=2..10",
		"proposal " + id("prop_1") + " seq=4 rev=1 consumed=3 control=WAIT_EFFECTS",
		"effect " + id("eff_pay") + " adapter=" + id("http") + " outcome=UNKNOWN deliveries=1 epoch=1 approval=approved evidence=sha256:abcdef123456",
		"proposal " + id("prop_2") + " seq=9 rev=2 consumed=8 control=DONE",
		"effect " + id("eff_out") + " adapter=output outcome=SUCCEEDED",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered report missing %q:\n%s", want, rendered)
		}
	}
}

func TestInspectRejectsFreeText(t *testing.T) {
	const private = "client-controlled-secret"
	report := cli.BuildSessionReport([]*v1.Event{
		{SessionId: private, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{ExecId: private, ProposalId: private, FailureCode: private, EffectIds: []string{private}}}},
		{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: private, Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, Reason: private}}},
		{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: private, EvidenceSha256: private}}},
		{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{Reason: private}}},
	})
	var text bytes.Buffer
	if err := cli.RenderSessionReport(&text, report); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(report)
	if err != nil || !report.Closed || report.EvidenceScope != "unverified" || strings.Contains(text.String()+string(raw), private) {
		t.Fatal("unsafe offline report")
	}
}
