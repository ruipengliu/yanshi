package service

import (
	"errors"
	"strings"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 即使上游策略预检已通过，计划阶段也不能把未实现的流命令落成普通效果。
func TestPlanEffectRejectsStreamCommand(t *testing.T) {
	intent := &v2.EffectIntent{IntentId: "stream", Kind: v2.EffectKind_EFFECT_KIND_STREAM_COMMAND}
	_, err := (&Service{}).planEffect(t.Context(), nil, "exec", "p", "id", intent, EffectPolicy{}, disclosureBinding{})
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "EFFECT_KIND_STREAM_COMMAND") {
		t.Fatalf("planEffect: %v", err)
	}
}
