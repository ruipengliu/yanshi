package kernel_test

import (
	"encoding/json"
	"os"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestSuccessfulInlineResult(t *testing.T) {
	raw, err := os.ReadFile("../../../testdata/decider/results.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name     string
		Evidence []json.RawMessage
		Results  []json.RawMessage
		Accepted bool
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			req := new(v1.DecideRequest)
			for _, raw := range tc.Evidence {
				ev := new(v1.EffectEvidenceRecorded)
				if err := protojson.Unmarshal(raw, ev); err != nil {
					t.Fatal(err)
				}
				req.NewFacts = append(req.NewFacts, &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: ev}})
			}
			for _, raw := range tc.Results {
				view := new(v1.EffectResultView)
				if err := protojson.Unmarshal(raw, view); err != nil {
					t.Fatal(err)
				}
				req.EffectResults = append(req.EffectResults, view)
			}
			body := kernel.SuccessfulInlineResult(req, "pay")
			if (body != nil) != tc.Accepted {
				t.Fatalf("accepted = %t, want %t", body != nil, tc.Accepted)
			}
		})
	}
}

func TestLatestEffectOutcomeAndCapabilityVersion(t *testing.T) {
	req := &v1.DecideRequest{
		Capabilities: []*v1.CapabilitySummary{
			{CapabilityId: "transfer", CapabilityVersion: "2"},
		},
		NewFacts: []*v1.Event{
			{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId:         "eff_unk",
				OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
				DispatchEpoch:    1,
			}}},
			{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId:          "eff_fail",
				OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH,
				DispatchEpoch:     1,
			}}},
		},
	}
	if v := kernel.CapabilityVersion(req, "transfer"); v != "2" {
		t.Fatalf("CapabilityVersion = %q, want 2", v)
	}
	if v := kernel.CapabilityVersion(req, "missing"); v != "" {
		t.Fatalf("CapabilityVersion(missing) = %q, want empty", v)
	}
	unk, ok := kernel.LatestEffectOutcome(req, "eff_unk")
	if !ok || !unk.Unknown() || unk.Succeeded() || unk.CompleteInlineBody() != nil {
		t.Fatalf("LatestEffectOutcome(eff_unk) = (%+v, %v)", unk, ok)
	}
	failed, ok := kernel.LatestEffectOutcome(req, "eff_fail")
	if !ok || !failed.FailedConfirmed() || failed.Unknown() || failed.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH {
		t.Fatalf("LatestEffectOutcome(eff_fail) = (%+v, %v)", failed, ok)
	}
	if _, ok := kernel.LatestEffectOutcome(req, "eff_missing"); ok {
		t.Fatal("LatestEffectOutcome(missing) should return ok=false")
	}
}
