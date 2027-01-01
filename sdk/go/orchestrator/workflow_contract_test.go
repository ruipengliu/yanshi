package orchestrator

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

type workflowGoldenContract struct {
	StableIDs []struct {
		Name     string   `json:"name"`
		Prefix   string   `json:"prefix"`
		ExecID   string   `json:"exec_id"`
		StateRev uint64   `json:"state_rev"`
		Keys     []string `json:"keys"`
		WantID   string   `json:"want_id"`
	} `json:"stable_ids"`
	InvalidCheckpoints []struct {
		Name string `json:"name"`
		JSON string `json:"json"`
	} `json:"invalid_checkpoints"`
}

func TestWorkflowTransitionsGoldenContract(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "testdata", "workflow", "transitions.json"))
	if err != nil {
		t.Fatalf("read testdata/workflow/transitions.json: %v", err)
	}
	var doc workflowGoldenContract
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal transitions.json: %v", err)
	}

	for _, tc := range doc.StableIDs {
		req := &v1.DecideRequest{ExecId: tc.ExecID, StateRev: tc.StateRev}
		got := stableID(tc.Prefix, req, tc.Keys...)
		if got != tc.WantID {
			t.Fatalf("stableID(%s) = %q, want %q", tc.Name, got, tc.WantID)
		}
	}

	wf := (&Workflow{BizVersion: "v1", BizStateVersion: "v1"}).Step("s1", func(s *StepContext) error {
		return s.Done()
	})
	runner := &Runner{Workflow: wf}
	for _, tc := range doc.InvalidCheckpoints {
		t.Run("reject_"+tc.Name, func(t *testing.T) {
			req := &v1.DecideRequest{
				SessionId:       "ses_v1_000_000_s",
				ExecId:          "exec_1",
				ExecEpoch:       1,
				StateRev:        1,
				BizVersion:      "v1",
				BizStateVersion: "v1",
				ExactSnapshot:   []byte(tc.JSON),
			}
			if _, err := runner.HandleDecide(t.Context(), req); err == nil {
				t.Fatalf("expected invalid checkpoint %s to fail closed", tc.Name)
			}
		})
	}
}
