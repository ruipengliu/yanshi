package runtime

import (
	"context"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type blockingLoop struct {
	started, release chan struct{}
	once             sync.Once
}

func (m *blockingLoop) Decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	m.once.Do(func() { close(m.started) })
	select {
	case <-m.release:
		return &v1.Proposal{
			ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ConsumedSeq: req.GetFactsThrough(),
			Control:     &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (*blockingLoop) Timeout() time.Duration  { return 0 }
func (*blockingLoop) MaxBarrierRetries() int  { return 0 }
func (*blockingLoop) Debounce() time.Duration { return 0 }

type testQueue struct{ workqueue.Queue }

func (q testQueue) Has(sid string) bool {
	has, err := q.Queue.(workqueue.Inspector).Contains(context.Background(), sid)
	return err == nil && has
}

type drainSetup struct {
	store *session.Store
	q     testQueue
	loop  *blockingLoop
	w     *Worker
	sid   string
}

func newDrainSetup(t *testing.T, drain time.Duration) *drainSetup {
	t.Helper()
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now}).CoreStores()
	d := &drainSetup{
		q:    testQueue{cores.Queue},
		loop: &blockingLoop{started: make(chan struct{}), release: make(chan struct{})},
		sid:  "ses_v1_000_000_s1",
	}
	d.store = &session.Store{Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("id"), Clock: clk}
	d.w = New(Config{
		ID: "w1", Store: d.store, Queue: d.q, Targets: testTargetRegistry(t),
		ExecutionLoops:   fakeLoops{loop: d.loop},
		ExecutionService: fakeExecService{},
		DrainTimeout:     drain, IdleWait: time.Millisecond,
	})
	st := &session.State{SessionID: d.sid}
	if err := d.store.Commit(ctx, st, sessionCreated(), &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	_ = d.q.Enqueue(ctx, d.sid, session.WorkClass(st))
	return d
}

func (d *drainSetup) run(t *testing.T) <-chan struct{} {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { d.w.Run(ctx); close(done) }()
	select {
	case <-d.loop.started:
	case <-time.After(5 * time.Second):
		t.Fatal("decider call never started")
	}
	cancel()
	return done
}

func (d *drainSetup) assertReclaimable(t *testing.T) {
	t.Helper()
	l, err := d.q.Claim(context.Background(), "w2", time.Minute, workqueue.Pool{})
	if err != nil || l.SessionID != d.sid {
		t.Fatalf("session not claimable right after hand-off: %+v, %v", l, err)
	}
}

func TestShutdownFinishesStepThenHandsOff(t *testing.T) {
	d := newDrainSetup(t, 5*time.Second)
	done := d.run(t)
	close(d.loop.release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop after step completed")
	}
	d.assertReclaimable(t)
}

func TestShutdownCancelsStepAfterDrainTimeout(t *testing.T) {
	d := newDrainSetup(t, 30*time.Millisecond)
	done := d.run(t)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not cancel step after drain timeout")
	}
	d.assertReclaimable(t)
}
