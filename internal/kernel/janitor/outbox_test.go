package janitor_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestSweepMaintainsOutboxPublicationRetention(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	req := outbox.Request{BusinessLine: "bl"}
	old, err := e.stors.Outbox.Head(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	sid := e.session(t, "day")
	if err := e.core.Service.Close(ctx, sid, "service", "test"); err != nil {
		t.Fatal(err)
	}
	j := e.core.Janitor("j", nil, nil, 0)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if rows, err := e.stors.Outbox.List(ctx, "bl"); err != nil || len(rows) != 1 {
		t.Fatal("new envelope was pruned")
	}
	e.clk.Advance(outbox.Retention)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if rows, err := e.stors.Outbox.List(ctx, "bl"); err != nil || len(rows) != 0 {
		t.Fatal("Janitor did not prune outbox")
	}
	req.After = old
	if _, err := e.stors.Outbox.Read(ctx, req); !errors.Is(err, outbox.ErrExpired) {
		t.Fatalf("floor=%v", err)
	}
}

type fakeBatchOutbox struct {
	counts []int
	calls  int
	cancel context.CancelFunc
	onCall int
}

func (f *fakeBatchOutbox) Maintain(context.Context, clock.Clock, int) error {
	return errors.New("expected MaintainBatch to be called")
}

func (f *fakeBatchOutbox) MaintainBatch(context.Context, clock.Clock, int) (int, error) {
	idx := f.calls
	f.calls++
	if f.cancel != nil && f.calls == f.onCall {
		f.cancel()
	}
	if idx >= len(f.counts) {
		return 1000, nil
	}
	return f.counts[idx], nil
}

func (f *fakeBatchOutbox) Stats(context.Context) (outbox.Stats, error) { return outbox.Stats{}, nil }

func TestSweepMaintainBatchLoop(t *testing.T) {
	for _, tc := range []struct {
		name   string
		counts []int
		want   int
		cancel int
	}{
		{"stops_on_short_batch", []int{1000, 1000, 42}, 3, 0},
		{"caps_at_16_batches", nil, 16, 0},
		{"stops_on_ctx_cancel", nil, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fb := &fakeBatchOutbox{counts: tc.counts, onCall: tc.cancel}
			if tc.cancel > 0 {
				fb.cancel = cancel
			}
			j := e.core.Janitor("j", nil, nil, 0)
			j.Outbox = fb
			err := j.Sweep(ctx)
			if tc.cancel == 0 && err != nil {
				t.Fatalf("Sweep failed: %v", err)
			}
			if fb.calls != tc.want {
				t.Fatalf("MaintainBatch calls = %d, want %d", fb.calls, tc.want)
			}
		})
	}
}
