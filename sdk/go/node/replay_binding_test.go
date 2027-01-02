package node

import (
	"context"
	"errors"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// Legacy ledger records lack command bindings; never return an old result for a new command or treat a missing binding as retryable.
func TestUnboundRecordCannotProveReplay(t *testing.T) {
	for name, l := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			exec := NewExecutor(l, Capability{Spec: &v1.CapabilitySpec{Name: "read", Idempotent: true},
				Handler: func(context.Context, string) ([]*v1.ContentBlock, error) {
					t.Fatal("unbound command executed")
					return nil, nil
				}})
			for _, state := range []State{StateDone, StateStarted} {
				rec := &Record{State: state, SessionID: "s"}
				if state == StateDone {
					rec.Result = &v1.InvokeResult{CallId: "c", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum()}
				}
				if err := l.Put("c", rec); err != nil {
					t.Fatal(err)
				}
				result, err := exec.Execute(t.Context(), &v1.DispatchInvoke{CallId: "c", SessionId: "s", Capability: "read", ParamsJson: []byte("{}")})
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
