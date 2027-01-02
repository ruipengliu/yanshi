package runtime

import (
	"context"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type beforeFirstRead struct {
	eventlog.Log
	first func()
}

func (l *beforeFirstRead) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	if first := l.first; first != nil {
		l.first = nil
		first()
	}
	return l.Log.Read(ctx, sid, after, limit)
}

// 过期的读取可能恰好返回新 Worker 的执行代次。不能用这份新投影替旧持有者再接管一次。
func TestExpiredWorkerCannotTakeOverNewOwner(t *testing.T) {
	ctx := t.Context()
	f := newDrainSetup(t, 0)
	clk := f.store.Clock.(*clock.Fake)
	cfg := f.w.cfg
	cfg.ID = "successor"
	next := New(cfg)
	f.store.Log = &beforeFirstRead{Log: f.store.Log, first: func() {
		clk.Advance(cfg.LeaseTTL)
		mustStep(t, next)
	}}
	mustStep(t, f.w)
	if err := f.w.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	events, err := f.store.Log.Read(ctx, f.sid, 2, 0)
	if err != nil || len(events) != 1 || events[0].GetExecutionStarted().GetWorkerId() != "successor" {
		t.Fatalf("events after reclaim=%d err=%v", len(events), err)
	}
	if err := next.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	f.assertReclaimable(t)
}

// 新持有者已经领走任务、尚未写入执行代次，此时旧 Worker 不应再开始接管或主动移交。
func TestExpiredWorkerStopsAtLeaseBoundary(t *testing.T) {
	for _, phase := range []string{"start", "shutdown", "decision"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			f := newDrainSetup(t, 0)
			clk := f.store.Clock.(*clock.Fake)
			var next *workqueue.Lease
			reclaim := func() {
				clk.Advance(f.w.cfg.LeaseTTL)
				var err error
				next, err = f.q.Claim(ctx, "successor", time.Minute, workqueue.Pool{})
				if err != nil {
					t.Fatal(err)
				}
			}
			want := uint64(3)
			if phase == "start" {
				f.w.cfg.ExecutionService = beforeEpoch{change: reclaim}
				want = 2
			}
			mustStep(t, f.w)
			switch phase {
			case "shutdown":
				reclaim()
			case "decision":
				f.w.cfg.ExecutionLoops = fakeLoops{loop: fakeLoop{decide: func(_ context.Context, r *v1.DecideRequest) (*v1.Proposal, error) {
					reclaim()
					return &v1.Proposal{ProposalId: "stale", ExecId: r.GetExecId(), ExecEpoch: r.GetExecEpoch(), ConsumedSeq: r.GetFactsThrough()}, nil
				}}}
				f.w.cfg.ExecutionService = fakeExecService{submit: func(context.Context, string, *v1.Proposal) (*v1.SubmitProposalResponse, error) {
					t.Error("expired decision submitted")
					return &v1.SubmitProposalResponse{Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, nil
				}}
				mustStep(t, f.w)
			}
			if err := f.w.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			if next == nil {
				t.Fatal("no successor")
			}
			if err := f.q.Renew(ctx, next, time.Minute); err != nil {
				t.Fatalf("lost new token: %v", err)
			}
			if err := eventlog.CheckHead(ctx, f.store.Log, f.sid, want); err != nil {
				t.Errorf("old worker advanced log: %v", err)
			}
		})
	}
}

// 管理面移除并重新入队后，心跳取得的 token 已失效；旧租约的本地到期时间仍在未来。
func TestFailedHeartbeatDropsStaleToken(t *testing.T) {
	ctx := t.Context()
	f := newDrainSetup(t, 0)
	mustStep(t, f.w)
	ticks := make(chan time.Time, 1)
	f.w.cfg.Heartbeat = time.Second
	f.w.cfg.HeartbeatTicker = func(time.Duration) (<-chan time.Time, func()) { return ticks, func() {} }
	var next *workqueue.Lease
	f.w.cfg.ExecutionLoops = fakeLoops{loop: fakeLoop{decide: func(call context.Context, _ *v1.DecideRequest) (*v1.Proposal, error) {
		if err := f.q.Remove(ctx, f.sid); err != nil {
			t.Fatal(err)
		}
		if err := f.q.Enqueue(ctx, f.sid, workqueue.Class{}); err != nil {
			t.Fatal(err)
		}
		var err error
		next, err = f.q.Claim(ctx, "new", time.Minute, workqueue.Pool{})
		if err != nil {
			t.Fatal(err)
		}
		ticks <- f.w.now()
		select {
		case <-call.Done():
			return nil, call.Err()
		case <-time.After(3 * time.Second):
			t.Fatal("old token did not cancel operation")
		}
		return nil, nil
	}}}
	mustStep(t, f.w)
	if did, err := f.w.Step(ctx); err != nil || did {
		t.Errorf("stale token reused: did=%v err=%v", did, err)
	}
	if err := f.q.Renew(ctx, next, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := eventlog.CheckHead(ctx, f.store.Log, f.sid, 3); err != nil {
		t.Fatal("old token wrote a new epoch")
	}
}

// 读取插话或等待提案回包也可能跨过租约终点。此时不再合成失败提案或新输入。
func TestWorkerRechecksBeforeSyntheticDecision(t *testing.T) {
	for _, mode := range []string{"barrier-expired", "barrier-erased", "rejected-expired", "barrier-live"} {
		t.Run(mode, func(t *testing.T) {
			f := newDrainSetup(t, 0)
			d := memstore.New(memstore.Options{}).CoreStores().Deletions
			f.store.Deletions = d
			ctx := t.Context()
			mustStep(t, f.w)
			exec := f.w.st.Active()
			expire := func() { f.store.Clock.(*clock.Fake).Advance(f.w.cfg.LeaseTTL) }
			var err error
			if mode == "rejected-expired" {
				f.w.cfg.ExecutionService = fakeExecService{submit: func(context.Context, string, *v1.Proposal) (*v1.SubmitProposalResponse, error) {
					expire()
					return &v1.SubmitProposalResponse{Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_REJECTED}, nil
				}}
				err = f.w.commitDecision(ctx, exec, &v1.Proposal{ProposalId: "reject"}, 0)
			} else {
				f.store.Log = &beforeFirstRead{Log: f.store.Log, first: func() {
					switch mode {
					case "barrier-erased":
						if _, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "erase"}); err != nil {
							t.Fatal(err)
						}
					case "barrier-expired":
						expire()
					}
				}}
				err = f.w.exhaustBarrier(ctx, exec)
			}
			if err != nil {
				t.Fatal(err)
			}
			want := uint64(3)
			if mode == "barrier-live" {
				want = 4
			}
			if err := eventlog.CheckHead(ctx, f.store.Log, f.sid, want); err != nil {
				t.Errorf("head want=%d: %v", want, err)
			}
			if mode == "barrier-erased" && f.q.Has(f.sid) {
				t.Error("deleted queue item retained")
			}
		})
	}
}
