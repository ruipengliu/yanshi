package sim

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

// 在验签与加锁消费之间插入一个确定的竞争步骤，不依赖协程调度。
type competingConsumer struct {
	effect.Effects
	before func()
}

func (c competingConsumer) ConsumeExecution(ctx context.Context, key effect.Key, p effect.VerifiedExecution) (effect.Effect, error) {
	c.before()
	return c.Effects.ConsumeExecution(ctx, key, p)
}

func simulateControlled(t *testing.T, scenario string) string {
	t.Helper()
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	w, err := New(Options{Seed: 82, Effects: true})
	must(err)
	w.effectSim.active = &simEffect{scenario: effectKeyedRetry}
	opts := w.effectSim.core.Options()
	s := w.effectSim.svc
	must(s.KernelKeys.GenerateKey(auth.PurposeExecutionProof, simEffectBusinessLine, "execution"))
	const user = "controlled-user"
	sid, err := s.Create(ctx, service.CreateRequest{BusinessLine: simEffectBusinessLine, EndUser: user, TargetID: simTargetID})
	must(err)
	execID, err := ids.WithSession("exec", "transfer", sid)
	must(err)
	must(w.stores.Budgets.InitBudget(ctx, simEffectBusinessLine, user, execID, sid, map[string]int64{"calls": 3}, w.clock.Now()))
	st, err := s.Load(ctx, sid)
	must(err)
	must(s.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: execID, ExecEpoch: 1, BizVersion: "v1"}}}))
	params := []byte(`{"recipient":"alice","amount":"5"}`)
	digest, err := jcs.ParamsSHA256(params)
	must(err)
	result, err := s.SubmitProposal(ctx, sid, &v2.Proposal{ProposalId: "transfer", ExecId: execID, ExecEpoch: 1, ConsumedSeq: st.Seq,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		Intents: []*v2.EffectIntent{{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "transfer", CapabilityVersion: "v1",
			Recipient: "alice", Resource: "account", ParamsJson: params, SafetyProjection: &v2.SafetyProjection{Recipient: "alice", PayloadSha256: digest}}},
	}, nil)
	must(err)
	key := effect.Key{SessionID: sid, EffectID: result.GetEffectIdsByIntent()["send"]}
	must(s.Decide(ctx, sid, key.EffectID, true, "sim-approver"))
	row, err := s.Effects.Get(ctx, key)
	must(err)
	cmd, err := service.ApprovalInputFromEffect(st, row)
	must(err)
	must(s.DispatchEffect(ctx, sid, key.EffectID, service.EffectDispatchAdapter{ID: row.AdapterID, Command: cmd,
		Dispatch: func(context.Context, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error) {
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row)))
	build := func() *v2.ControlledDispatch {
		d, err := s.BuildControlledDispatch(ctx, key, service.ControlledDispatchOptions{})
		must(err)
		return d
	}
	d := build()
	// 丢弃签发进程，在同一虚拟时刻仅从持久状态和原密钥重建。
	restart := func() *service.Service { return wiring.New(w.stores, opts).Service }
	s = restart()
	if !proto.Equal(d, build()) {
		t.Fatal("恢复后信封发生变化")
	}
	req := &v2.ExecutionCheckRequest{RequestId: "sim", SessionId: sid, EffectId: key.EffectID, DispatchEpoch: d.Request.DispatchEpoch,
		DeliveryNo: d.Request.DeliveryNo, ExecutionProof: d.Authorization.ExecutionProof}
	check := func(svc *service.Service, want string) {
		t.Helper()
		r, err := svc.CheckExecution(ctx, req, service.ExecutionCaller{Kind: service.CallerAdapter, BusinessLine: simEffectBusinessLine, ReceiverID: "alice"})
		must(err)
		if r.Authorized != (want == "") || r.RejectionCode != want {
			t.Fatalf("response=%v want %q", r, want)
		}
	}
	switch scenario {
	case "lost_response":
		check(s, "")
		w.clock.Advance(time.Second)
		check(restart(), "delivery_already_consumed")
	case "revocation":
		s.Effects = competingConsumer{s.Effects, func() { _, err := w.stores.Effects.BumpAuthorizationEpoch(ctx, key); must(err) }}
		check(s, "invalid_proof")
	case "competing_checks":
		s.Effects = competingConsumer{s.Effects, func() { check(restart(), "") }}
		check(s, "delivery_already_consumed")
	}
	final, err := w.stores.Effects.Get(ctx, key)
	must(err)
	if scenario == "revocation" {
		if final.ConsumedDeliveryNo != 0 || final.ExecutionProofID != "" {
			t.Fatal("撤回后仍消费投递")
		}
	} else if final.ConsumedDeliveryNo != 1 || final.ExecutionProofID == "" {
		t.Fatal("消费未持久化")
	}
	return final.ExecutionProofID
}

func TestControlledDispatchRecovery(t *testing.T) {
	for _, scenario := range []string{"lost_response", "revocation", "competing_checks"} {
		t.Run(scenario, func(t *testing.T) {
			first, second := simulateControlled(t, scenario), simulateControlled(t, scenario)
			if first != second {
				t.Fatal("同种子执行许可标识不一致")
			}
		})
	}
}
