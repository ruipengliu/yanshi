package effect_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
)

type outcomeGoldenContract struct {
	Version       int `json:"version"`
	OutcomeStates []struct {
		Name     string `json:"name"`
		Proto    string `json:"proto"`
		Terminal bool   `json:"terminal"`
	} `json:"outcome_states"`
	Transitions []struct {
		Name        string `json:"name"`
		AdapterKind string `json:"adapter_kind"`
		From        string `json:"from"`
		Evidence    string `json:"evidence"`
		Want        string `json:"want"`
	} `json:"transitions"`
}

func TestEffectOutcomesGoldenContract(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "testdata", "effects", "outcomes.json"))
	if err != nil {
		t.Fatalf("read testdata/effects/outcomes.json: %v", err)
	}
	var doc outcomeGoldenContract
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal outcomes.json: %v", err)
	}

	for _, st := range doc.OutcomeStates {
		k := effect.OutcomeKnowledge(st.Name)
		if k.Terminal() != st.Terminal {
			t.Fatalf("state %s: Terminal()=%t, want %t", st.Name, k.Terminal(), st.Terminal)
		}
		gotProto := core.EffectKnowledgeToProto(core.EffectOutcomeKnowledge(st.Name))
		if gotProto.String() != st.Proto {
			t.Fatalf("state %s: proto=%s, want %s", st.Name, gotProto.String(), st.Proto)
		}
	}

	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range doc.Transitions {
		t.Run(tc.Name, func(t *testing.T) {
			adapterID := "adapter-1"
			if tc.AdapterKind == "node" {
				adapterID = effect.NodeAdapterID
			}
			row := effect.Effect{
				Key:                 effect.Key{SessionID: "ses_v1_000_000_s", EffectID: "eff_1"},
				AdapterID:           adapterID,
				Recipient:           "acct-2",
				ParamsSHA256:        "params-sha",
				DispatchStage:       effect.DispatchStarted,
				DispatchEpoch:       1,
				DeliveryNo:          1,
				OutcomeKnowledge:    effect.OutcomeKnowledge(tc.From),
				ReconcileMode:       v1.ReconcileMode_RECONCILE_MODE_NONE,
				ReconcileUntil:      now.Add(time.Hour),
				AcceptsLateEvidence: true,
			}
			ev := effect.Evidence{
				Key:               row.Key,
				AdapterID:         row.AdapterID,
				Recipient:         row.Recipient,
				ParamsSHA256:      row.ParamsSHA256,
				DispatchEpoch:     row.DispatchEpoch,
				ReceiverReceiptID: "rcpt-" + tc.Name,
				Outcome:           effect.OutcomeKnowledge(tc.Evidence),
			}
			updated, _, _, err := effect.PreviewEvidence(row, nil, ev, now)
			if err != nil {
				t.Fatalf("PreviewEvidence(%s): %v", tc.Name, err)
			}
			if string(updated.OutcomeKnowledge) != tc.Want {
				t.Fatalf("transition %s: got=%s, want=%s", tc.Name, updated.OutcomeKnowledge, tc.Want)
			}
		})
	}
}
