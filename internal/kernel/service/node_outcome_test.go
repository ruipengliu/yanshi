package service

import (
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
)

func TestNodeOutcome(t *testing.T) {
	for _, tc := range []struct {
		code   *v1.OutcomeKnowledge
		failed bool
		want   effect.OutcomeKnowledge
	}{
		{nil, true, effect.Unknown}, {nil, false, effect.Succeeded},
		{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED.Enum(), true, effect.FailedConfirmed},
		{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum(), true, effect.Unknown},
		{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum(), false, effect.Unknown},
		{v1.OutcomeKnowledge(99).Enum(), false, effect.Unknown},
		{v1.OutcomeKnowledge(0).Enum(), false, effect.Unknown},
	} {
		for _, text := range []string{"执行中断", "outcome unknown: crash"} {
			got := effect.OutcomeKnowledge(core.ClassifyNodeOutcome(&v1.InvokeResult{Content: testTextBlocks(text), IsError: tc.failed, OutcomeKnowledge: tc.code}))
			if got != tc.want {
				t.Fatalf("code=%v failed=%t got=%s", tc.code, tc.failed, got)
			}
		}
	}
}
