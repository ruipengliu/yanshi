package kernel_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

type sdkOutcomeContract struct {
	OutcomeStates []struct {
		Name  string `json:"name"`
		Proto string `json:"proto"`
	} `json:"outcome_states"`
	InlineCompleteness []struct {
		Name           string `json:"name"`
		EffectID       string `json:"effect_id"`
		Knowledge      string `json:"knowledge"`
		EvidenceRef    string `json:"evidence_ref"`
		EvidenceSHA256 string `json:"evidence_sha256"`
		InlineOmitted  bool   `json:"inline_omitted"`
		HasBody        bool   `json:"has_body"`
		IsError        bool   `json:"is_error"`
		Truncated      bool   `json:"truncated"`
		WantComplete   bool   `json:"want_complete"`
	} `json:"inline_completeness"`
}

func TestEffectOutcomesGoldenContractSDK(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "testdata", "effects", "outcomes.json"))
	if err != nil {
		t.Fatalf("read testdata/effects/outcomes.json: %v", err)
	}
	var doc sdkOutcomeContract
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal outcomes.json: %v", err)
	}

	matcher := kernel.EffectOutcomeMatcher[string]{
		Pending:          func(kernel.EffectOutcome) string { return "pending" },
		Succeeded:        func(kernel.EffectOutcome, *v1.EffectResultBody) string { return "succeeded" },
		FailedConfirmed:  func(kernel.EffectOutcome) string { return "failed_confirmed" },
		Unknown:          func(kernel.EffectOutcome) string { return "unknown" },
		ConflictedReview: func(kernel.EffectOutcome) string { return "conflicted_review" },
	}
	for _, st := range doc.OutcomeStates {
		val, ok := v1.OutcomeKnowledge_value[st.Proto]
		if !ok {
			t.Fatalf("unknown proto enum %q", st.Proto)
		}
		got, err := kernel.MatchEffectOutcome(kernel.EffectOutcome{
			EffectID:  "eff_state",
			Knowledge: v1.OutcomeKnowledge(val),
		}, matcher)
		if err != nil || got != st.Name {
			t.Fatalf("MatchEffectOutcome(%s) = (%q, %v), want (%q, nil)", st.Proto, got, err, st.Name)
		}
	}

	for _, tc := range doc.InlineCompleteness {
		t.Run(tc.Name, func(t *testing.T) {
			var body *v1.EffectResultBody
			if tc.HasBody {
				body = &v1.EffectResultBody{
					IsError:   tc.IsError,
					Truncated: tc.Truncated,
					Content:   []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "ok"}}}},
				}
			}
			req := &v1.DecideRequest{
				NewFacts: []*v1.Event{{
					Payload: &v1.Event_EffectEvidenceRecorded{
						EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
							EffectId:         tc.EffectID,
							OutcomeKnowledge: v1.OutcomeKnowledge(v1.OutcomeKnowledge_value[tc.Knowledge]),
							EvidenceRef:      tc.EvidenceRef,
							EvidenceSha256:   tc.EvidenceSHA256,
						},
					},
				}},
				EffectResults: []*v1.EffectResultView{{
					EffectId:       tc.EffectID,
					EvidenceRef:    tc.EvidenceRef,
					EvidenceSha256: tc.EvidenceSHA256,
					InlineOmitted:  tc.InlineOmitted,
					InlineBody:     body,
				}},
			}
			got := kernel.SuccessfulInlineResult(req, tc.EffectID)
			if (got != nil) != tc.WantComplete {
				t.Fatalf("%s: complete=%t, want %t", tc.Name, got != nil, tc.WantComplete)
			}
		})
	}
}
