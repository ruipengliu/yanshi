package node

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"google.golang.org/protobuf/proto"
)

// Two executors each hold independent in-process state; the first handler takes effect and blocks before writing its receipt.
func TestSharedLedgerDuringDelivery(t *testing.T) {
	for _, name := range []string{"mem", "file"} {
		for _, controlled := range []bool{false, true} {
			mode := "plain"
			if controlled {
				mode = "controlled"
			}
			t.Run(name+"/"+mode, func(t *testing.T) {
				ledger := ledgers(t)[name]
				var runs atomic.Int32
				entered, release := make(chan struct{}), make(chan struct{})
				first, a, call := setupControlled(t, true)
				second, b, _ := setupControlled(t, true)
				first.ledger, second.ledger = ledger, ledger
				a.AtomicLedger, b.AtomicLedger = ledger.(AtomicLedger), ledger.(AtomicLedger)
				handler := func(ctx context.Context, _ string) ([]*v1.ContentBlock, error) {
					if Invocation(ctx).CallId == call.CallId && runs.Add(1) == 1 {
						close(entered)
						<-release
					}
					return text("ok"), nil
				}
				for _, exec := range []*Executor{first, second} {
					c := exec.caps["send"]
					c.Handler = handler
					exec.caps["send"] = c
				}
				run := func(e *Executor, next bool) (*v1.InvokeResult, error) {
					if !controlled {
						return e.Execute(t.Context(), &v1.DispatchInvoke{SessionId: "s", ExecId: "r", CallId: call.CallId, Capability: "send", ParamsJson: []byte("{}")})
					}
					req := proto.CloneOf(call)
					if next {
						req.Dispatch.Request.DeliveryNo++
					}
					return e.ExecuteControlled(t.Context(), req)
				}
				type response struct {
					result *v1.InvokeResult
					err    error
				}
				done := make(chan response, 1)
				go func() { r, err := run(first, false); done <- response{r, err} }()
				select {
				case <-entered:
				case out := <-done:
					t.Fatalf("first delivery did not run: %v", out.err)
				case <-time.After(5 * time.Second):
					t.Fatal("first delivery stalled")
				}
				// The second ID must still make progress; external actions must not be serialized behind a global lock.
				other, err := second.Execute(t.Context(), &v1.DispatchInvoke{SessionId: "s", CallId: "other", Capability: "send"})
				if err != nil || other.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
					t.Error("unrelated call blocked", err)
				}
				got, err := run(second, true)
				close(release)
				out := <-done
				if got != nil || err != nil || out.err != nil || runs.Load() != 1 {
					t.Errorf("busy receipt=%t error=%v first=%v handler runs=%d", got != nil, err, out.err, runs.Load())
				}
				replayed, err := run(second, true)
				if err != nil || !proto.Equal(replayed, out.result) || runs.Load() != 1 {
					t.Errorf("replay err=%v handler runs=%d", err, runs.Load())
				}
			})
		}
	}
}

func TestLegacyReceiptCommandBinding(t *testing.T) {
	for name, ledger := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			var count int
			e := NewExecutor(ledger, Capability{Spec: &v1.CapabilitySpec{Name: "send"}, Handler: func(context.Context, string) ([]*v1.ContentBlock, error) { count++; return text("first"), nil }})
			inv := &v1.DispatchInvoke{CallId: "once", SessionId: "s", ExecId: "r", Capability: "send", ParamsJson: []byte("{}")}
			original, err := e.Execute(t.Context(), inv)
			if err != nil || original == nil {
				t.Fatal(err)
			}
			for _, change := range []func(*v1.DispatchInvoke){
				func(i *v1.DispatchInvoke) { i.SessionId = "other" },
				func(i *v1.DispatchInvoke) { i.ExecId = "other" },
				func(i *v1.DispatchInvoke) { i.Capability = "other" },
				func(i *v1.DispatchInvoke) { i.ParamsJson = []byte("[]") },
			} {
				bad := proto.CloneOf(inv)
				change(bad)
				res, err := NewExecutor(ledger).Execute(t.Context(), bad)
				if err == nil || res != nil {
					t.Error("different command received another command's receipt")
				}
			}
			res, err := NewExecutor(ledger).Execute(t.Context(), inv)
			if err != nil || !proto.Equal(res, original) || count != 1 {
				t.Fatal("original receipt changed", err)
			}
		})
	}
}
