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
