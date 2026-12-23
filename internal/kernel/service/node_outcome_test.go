package service

import (
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"testing"
)

func TestNodeOutcome(t *testing.T) {
	for _, tc := range []struct {
		code   *v2.OutcomeKnowledge
		failed bool
		want   effect.OutcomeKnowledge
	}{
		{nil, true, effect.Unknown}, {nil, false, effect.Succeeded},
		{v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED.Enum(), true, effect.FailedConfirmed},
		{v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum(), true, effect.Unknown},
		{v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum(), false, effect.Unknown},
		{v2.OutcomeKnowledge(99).Enum(), false, effect.Unknown},
		{v2.OutcomeKnowledge(0).Enum(), false, effect.Unknown},
	} {
		for _, text := range []string{"执行中断", "outcome unknown: crash"} {
			got := nodeOutcome(&v2.InvokeResult{Content: model.TextBlocks(text), IsError: tc.failed, OutcomeKnowledge: tc.code})
			if got != tc.want {
				t.Fatalf("code=%v failed=%t got=%s", tc.code, tc.failed, got)
			}
		}
	}
}
