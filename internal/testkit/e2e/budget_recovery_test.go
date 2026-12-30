package e2e

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type lostBudgetReply struct {
	usage.BudgetStore
	key usage.BudgetReservationKey
}

func (b *lostBudgetReply) ReserveBatch(ctx context.Context, reqs []usage.BudgetReserveRequest) ([]usage.BudgetReservation, error) {
	rows, err := b.BudgetStore.ReserveBatch(ctx, reqs)
	if err != nil {
		return nil, err
	}
	b.key = rows[0].BudgetReservationKey
	return nil, errSettlement
}

type releaseOutage struct{ usage.BudgetStore }

func (releaseOutage) ReleaseUnstarted(context.Context, usage.BudgetReservationKey, time.Time) (usage.BudgetReservation, error) {
	return usage.BudgetReservation{}, errSettlement
}

func TestBudgetRecoveryAcrossShards(t *testing.T) {
	for _, mode := range []string{"takeover", "live", "cancel", "reject", "late", "fence", "concurrent", "abandoned"} {
		t.Run(mode, func(t *testing.T) { testBudgetRecovery(t, mode, false) })
	}
	for _, mode := range []string{"takeover", "reject", "late"} {
		t.Run("postgres/"+mode, func(t *testing.T) { testBudgetRecovery(t, mode, true) })
	}
}

func testBudgetRecovery(t *testing.T, mode string, postgres bool) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	l := splitLocator(t)
	owner, err := l.Locate(shard.Target{Kind: shard.EndUser, Key: "user"})
	executionMust(t, err)
	sid := keysIn(t, l, 1-owner, "user")
	parts := map[int]wiring.Stores{0: wiring.MemoryShard(clk, l), 1: wiring.MemoryShard(clk, l)}
	if postgres {
		for id := range 2 {
			pool, n := pgtest.FreshDatabase(t)
			parts[id] = pgwiring.PostgresShard(pool, n, clk, l, id)
		}
	}
	stores, err := wiring.Sharded(ctx, l, parts, wiring.ShardOptions{DeterministicQueues: true})
	executionMust(t, err)
	gen := ids.Sequential("repair")
	core, p, cmd := newExecutionCore(t, stores, clk, gen)
	if mode == "reject" {
		executionMust(t, core.Store.Commit(ctx, &session.State{SessionID: sid},
			&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v2.TargetRef{TargetId: "companion", Version: "1"}}}},
			&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec", InputId: "in-1"}}},
			&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}}))
		p.ConsumedSeq = 3
	} else {
		seedExecution(ctx, t, core.Store, sid)
	}
	s := core.Service
	resolve := s.ResolveEffect
	s.ResolveEffect = func(ctx context.Context, st *session.State, i *v2.EffectIntent) (service.EffectPolicy, error) {
		policy, err := resolve(ctx, st, i)
		if mode == "reject" {
			policy.AdapterID = effect.CapabilityAdapterID
		}
		policy.BudgetCharges = map[string]int64{"calls": 1}
		return policy, err
	}
	executionMust(t, stores.Budgets.InitBudget(ctx, "biz", "user", "exec", sid, map[string]int64{"calls": 1}, clk.Now()))
	check := func(k usage.BudgetReservationKey, state usage.ReservationState, reserved, consumed int64) {
		t.Helper()
		b, err := parts[owner].Budgets.GetBudget(ctx, "biz", "user", "exec")
		executionMust(t, err)
		r, err := parts[owner].Budgets.GetReservation(ctx, k)
		if err != nil || r.State != state || b.Reserved["calls"] != reserved || b.Consumed["calls"] != consumed {
			t.Fatalf("reservation=%+v budget=%+v err=%v", r, b, err)
		}
	}
	restart := func() {
		fresh, _, _ := newExecutionCore(t, stores, clk, gen)
		executionMust(t, fresh.Reconciler(nil).Step(ctx, 4))
	}
	budget := s.Budgets
	lost := &lostBudgetReply{BudgetStore: budget}
	if mode == "takeover" || mode == "live" || mode == "abandoned" {
		s.Budgets = lost
		if _, err := s.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, errSettlement) {
			t.Fatalf("lost reply: %v", err)
		}
		s.Budgets = budget
		clk.Advance(time.Hour)
		restart()
		check(lost.key, usage.BudgetReserved, 1, 0)
		if mode == "abandoned" {
			executionMust(t, s.Close(ctx, sid, "user", "done"))
			clk.Advance(usage.BudgetCheckInterval)
			restart()
			check(lost.key, usage.BudgetReleasedUnstarted, 0, 0)
			return
		}
		if mode == "takeover" {
			st, err := s.Load(ctx, sid)
			executionMust(t, err)
			executionMust(t, core.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec", ExecEpoch: 2, BizVersion: "v1"}}}))
			p.ExecEpoch = 2
			p.ConsumedSeq = 3
		}
	}
	if mode == "concurrent" {
		// 第一份提案已预留但尚未取得提交锁。此时插入一次后台核对和另一份抢额度的提案。
		tx := s.ExecutionTransaction
		interleaved := false
		s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
			s.ExecutionTransaction = tx
			restart()
			_, competitor, _ := newExecutionCore(t, stores, clk, gen)
			competitor.ProposalId = "other"
			if _, err := s.SubmitProposal(ctx, scope.SessionID, competitor, nil); !errors.Is(err, usage.ErrBudgetExceeded) {
				t.Fatalf("concurrent admission: %v", err)
			}
			interleaved = true
			return tx(ctx, scope, fn)
		}
		t.Cleanup(func() {
			if !interleaved {
				t.Error("未命中预留和提交之间的窗口")
			}
		})
	}
	if mode == "fence" {
		s.Budgets = releaseOutage{budget}
		p.NewExactSnapshotArtifactRef = "artifact://missing"
		if _, err := s.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, errSettlement) {
			t.Fatalf("fence: %v", err)
		}
		open, err := budget.OpenReservations(ctx, usage.BudgetKey{BusinessLine: "biz", EndUser: "user", RootExecID: "exec"})
		if err != nil || len(open) != 1 {
			t.Fatalf("open: %v %v", open, err)
		}
		check(open[0].BudgetReservationKey, usage.BudgetReserved, 1, 0)
		restart()
		check(open[0].BudgetReservationKey, usage.BudgetReleasedUnstarted, 0, 0)
		return
	}
	reply, err := s.SubmitProposal(ctx, sid, p, nil)
	executionMust(t, err)
	id := reply.GetEffectIdsByIntent()["send"]
	if id == "" {
		t.Fatalf("admission: %v", reply)
	}
	k := usage.BudgetReservationKey{BudgetKey: usage.BudgetKey{BusinessLine: "biz", EndUser: "user", RootExecID: "exec"}, EffectID: id, Dimension: "calls"}
	check(k, usage.BudgetReserved, 1, 0)
	switch mode {
	case "takeover":
		check(lost.key, usage.BudgetReleasedUnstarted, 1, 0)
	case "live":
		if k != lost.key {
			t.Fatal("重试未复用在途预留")
		}
	case "reject":
		row, err := s.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: id})
		executionMust(t, err)
		s.Budgets = releaseOutage{budget}
		if err := s.RejectPendingRead(ctx, row); !errors.Is(err, errSettlement) {
			t.Fatalf("reject: %v", err)
		}
		st, err := s.Load(ctx, sid)
		executionMust(t, err)
		if st.Executions.Get("exec").Status != session.ExecutionFailed || st.Executions.Get("exec").Active {
			t.Fatal("拒绝未提交 ExecutionFailed")
		}
		check(k, usage.BudgetReserved, 1, 0)
		// 首次后台认领也遇到分片故障，稍后由另一进程恢复。
		if err := core.Reconciler(nil).Step(ctx, 4); !errors.Is(err, errSettlement) {
			t.Fatalf("retry: %v", err)
		}
		restart()
		check(k, usage.BudgetReserved, 1, 0)
		clk.Advance(usage.BudgetCheckInterval)
		restart()
		check(k, usage.BudgetReleasedUnstarted, 0, 0)
	case "cancel":
		s.Budgets = releaseOutage{budget}
		if err := s.CancelEffect(ctx, sid, id); !errors.Is(err, errSettlement) {
			t.Fatalf("cancel: %v", err)
		}
		executionMust(t, s.Close(ctx, sid, "user", "done"))
		check(k, usage.BudgetReserved, 1, 0)
		restart()
		check(k, usage.BudgetReleasedUnstarted, 0, 0)
	case "late":
		var ev effect.Evidence
		executionMust(t, s.DispatchEffect(ctx, sid, id, service.EffectDispatchAdapter{ID: "adapter", Command: cmd, Dispatch: func(_ context.Context, row effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			ev = effect.Evidence{Key: row.Key, AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, ReceiverReceiptID: "receipt", Outcome: effect.Succeeded}
			return nil, nil
		}}, effect.ApprovalProof{}))
		executionMust(t, s.Close(ctx, sid, "user", "done"))
		unknown := ev
		unknown.Outcome = effect.Unknown
		unknown.ReceiverReceiptID = "unknown"
		executionMust(t, s.RecordEffectEvidence(ctx, unknown))
		restart()
		check(k, usage.BudgetUnknownHeld, 1, 0)
		clk.Advance(usage.BudgetCheckInterval)
		s.Budgets = settlementOutage{budget}
		if err := s.RecordEffectEvidence(ctx, ev); !errors.Is(err, errSettlement) {
			t.Fatalf("late: %v", err)
		}
		check(k, usage.BudgetUnknownHeld, 1, 0)
		restart()
		check(k, usage.BudgetSettled, 0, 1)
	}
}
