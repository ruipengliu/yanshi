package kernel

import (
	"bytes"
	"context"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestProposalBuilderExactSnapshotSpillAndIntentHelpers(t *testing.T) {
	req := &v1.DecideRequest{
		SessionId:    "s1",
		ExecId:       "e1",
		ExecEpoch:    1,
		StateRev:     0,
		FactsThrough: 0,
	}

	// Inline boundary (<= 64 KiB).
	small := bytes.Repeat([]byte("a"), v1.MaxExactSnapshotBytes)
	inlineProp, err := NewProposal(req).ExactSnapshotSpill(context.Background(), small, "v1", nil).Done().Build()
	if err != nil {
		t.Fatalf("inline ExactSnapshotSpill failed: %v", err)
	}
	if len(inlineProp.GetNewExactSnapshot()) != len(small) || inlineProp.GetNewExactSnapshotArtifactRef() != "" {
		t.Fatalf("expected inline snapshot, got len=%d ref=%q", len(inlineProp.GetNewExactSnapshot()), inlineProp.GetNewExactSnapshotArtifactRef())
	}

	// Spilled boundary (> 64 KiB).
	big := bytes.Repeat([]byte("b"), v1.MaxExactSnapshotBytes+1)
	var gotPID string
	spilledProp, err := NewProposal(req).ExactSnapshotSpill(context.Background(), big, "v1", func(_ context.Context, pid string, data []byte) (string, error) {
		gotPID = pid
		if len(data) != len(big) {
			t.Fatalf("unexpected spill length: %d", len(data))
		}
		return "artifact://go-big", nil
	}).Done().Build()
	if err != nil {
		t.Fatalf("spilled ExactSnapshotSpill failed: %v", err)
	}
	if spilledProp.GetProposalId() != gotPID || spilledProp.GetNewExactSnapshotArtifactRef() != "artifact://go-big" || len(spilledProp.GetNewExactSnapshot()) != 0 {
		t.Fatalf("unexpected spilled proposal: %+v", spilledProp)
	}

	// Intent helpers.
	inter, err := NewInteractionIntent("i1", "", "", map[string]string{"q": "ok"}, nil)
	if err != nil || inter.GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION || inter.GetSafetyProjection().GetPayloadSha256() == "" {
		t.Fatalf("NewInteractionIntent failed: %v %+v", err, inter)
	}
	sched, err := NewScheduleIntent("i2", "", "", map[string]string{"at": "now"}, nil)
	if err != nil || sched.GetKind() != v1.EffectKind_EFFECT_KIND_SCHEDULE || sched.GetSafetyProjection().GetPayloadSha256() == "" {
		t.Fatalf("NewScheduleIntent failed: %v %+v", err, sched)
	}
	child, err := NewChildExecutionIntent("i3", "child-target", map[string]string{"task": "run"}, nil)
	if err != nil || child.GetKind() != v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION || child.GetRecipient() != "child-target" {
		t.Fatalf("NewChildExecutionIntent failed: %v %+v", err, child)
	}
}
