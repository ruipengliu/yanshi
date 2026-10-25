package runtime_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/eventlog"
	"yanshi/internal/model"
	"yanshi/internal/runtime"
	"yanshi/internal/workqueue"
)

type loopAppendFault struct {
	eventlog.Log
	after, fired bool
}

func (l *loopAppendFault) Append(ctx context.Context, sid string, seq uint64, events ...*v1.Event) (uint64, error) {
	for _, e := range events {
		if e.GetAssistantMessage().GetLoop() != "" && !l.fired {
			l.fired = true
			if l.after {
				if _, err := l.Log.Append(ctx, sid, seq, events...); err != nil {
					return 0, err
				}
			}
			return 0, errors.New("simulated loop append failure")
		}
	}
	return l.Log.Append(ctx, sid, seq, events...)
}

func TestExternalLoopCrashBeforeAndAfterAppend(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(map[bool]string{false: "before append", true: "after append"}[after], func(t *testing.T) {
			var turns []uint32
			e := newLoopEnv(t, loopFunc(func(_ context.Context, _, _ string, q *v1.LoopStepRequest) (*v1.LoopStepResponse, error) {
				turns = append(turns, q.GetTurn())
				if q.GetTurn() == 1 {
					return &v1.LoopStepResponse{ToolCalls: []*v1.ToolCall{{Capability: "clock_now", ArgumentsJson: "{}"}}, State: []byte("committed")}, nil
				}
				if string(q.GetState()) != "committed" {
					t.Fatal("recovery lost committed state")
				}
				return &v1.LoopStepResponse{Content: model.TextBlocks("done")}, nil
			}))
			cfg := e.core.WorkerConfig("old", workqueue.Pool{}, nil)
			store := *cfg.Store
			fault := &loopAppendFault{Log: store.Log, after: after}
			store.Log = fault
			cfg.Store = &store
			w := runtime.New(cfg)
			e.steps(w, 1)
			if _, err := w.Step(context.Background()); err == nil {
				t.Fatal("missing append fault")
			}
			w.Kill()
			e.clk.Advance(time.Minute)
			e.steps(e.worker("takeover"), 12)
			want := 2
			if !after {
				want = 3
			}
			if len(turns) != want || turns[len(turns)-1] != 2 || e.load().Active() != nil {
				t.Fatalf("turns=%v", turns)
			}
			e.clk.Advance(time.Minute)
			e.steps(e.worker("replay"), 4)
			if len(turns) != want {
				t.Fatal("replay requested an already committed step")
			}
		})
	}
}
