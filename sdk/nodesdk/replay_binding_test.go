package nodesdk

import (
	"context"
	"errors"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 旧账本没有命令绑定。不能把旧结果交给新命令，也不能把缺失绑定当作允许重试。
func TestUnboundRecordCannotProveReplay(t *testing.T) {
	for name, l := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			exec := NewExecutor(l, Capability{Spec: &v2.CapabilitySpec{Name: "read", Idempotent: true},
				Handler: func(context.Context, string) ([]*v2.ContentBlock, error) {
					t.Fatal("unbound command executed")
					return nil, nil
				}})
			for _, state := range []State{StateDone, StateStarted} {
				rec := &Record{State: state, SessionID: "s"}
				if state == StateDone {
					rec.Result = &v2.InvokeResult{CallId: "c", OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum()}
				}
				if err := l.Put("c", rec); err != nil {
					t.Fatal(err)
				}
				result, err := exec.Execute(t.Context(), &v2.Invoke{CallId: "c", SessionId: "s", Capability: "read", ArgumentsJson: "{}"})
				if result != nil || !errors.Is(err, ErrCallConflict) {
					t.Errorf("state %d replayed without command binding: %v", state, err)
				}
			}
			if err := l.Forget("s"); err != nil {
				t.Fatal(err)
			}
			if r, err := l.Get("c"); err != nil || r.State != StateNew {
				t.Fatal("unverifiable records must remain erasable")
			}
		})
	}
}
