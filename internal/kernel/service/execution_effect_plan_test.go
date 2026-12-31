package service

import (
	"errors"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// 即使上游策略预检已通过，计划阶段也不能把未知类型的效果落成普通效果。
func TestPlanEffectRejectsUnknownKind(t *testing.T) {
	intent := &v1.EffectIntent{IntentId: "unknown", Kind: v1.EffectKind(99)}
	_, err := (&Service{}).planEffect(t.Context(), nil, "exec", "p", intent, checkedDisclosure{effectID: "id"})
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "99") {
		t.Fatalf("planEffect: %v", err)
	}
}
