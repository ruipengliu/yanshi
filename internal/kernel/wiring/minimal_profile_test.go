package wiring_test

import (
	"context"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func minimalMemoryStores(clk clock.Clock) storage.CoreStores {
	s := wiring.Memory(clk)
	s.Outbox = nil
	s.Nodes = nil
	s.Inbox = nil
	s.ArtifactMeta = nil
	s.Snapshots = nil
	s.JanitorQueue = nil
	s.Archives = nil
	return s
}

// TestMinimalProfileCoreLifecycleAndCrashReconciliation 证明 L0 内核在零可选能力存储
// （无 Outbox、Node、Archive、JanitorQueue、Snapshots、ArtifactMeta）下可完整运行
// Session -> Input -> Proposal -> Approval -> Dispatch -> Unknown -> Reconcile Evidence -> Close -> Delete。
func TestMinimalProfileCoreLifecycleAndCrashReconciliation(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFake(now)

	stores := minimalMemoryStores(clk)
	if stores.Outbox != nil || stores.Nodes != nil || stores.Inbox != nil || stores.Archives != nil ||
		stores.JanitorQueue != nil || stores.Snapshots != nil || stores.ArtifactMeta != nil {
		t.Fatal("minimalMemoryStores must omit all optional capability stores")
	}
	if err := stores.ValidateForRoles(true, map[spi.Role]bool{spi.RoleGateway: true, spi.RoleWorker: true}); err != nil {
		t.Fatalf("ValidateForRoles(minimal, gateway+worker) = %v, want nil", err)
	}

	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		t.Fatalf("NewKernelKeyring: %v", err)
	}
	if err := keys.GenerateKey(auth.PurposeApprovalProof, "bank", "k1"); err != nil {
		t.Fatalf("KernelKeyring.GenerateKey: %v", err)
	}
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bank", ID: "teller", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "https://decider.invalid"},
	})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	k, err := wiring.Build(stores, wiring.Options{
		Clock:   clk,
		Targets: reg,
		Security: wiring.SecurityOptions{
			KernelKeys: keys,
		},
		ResolveEffect: func(_ context.Context, _ *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
			if intent.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT {
				return service.EffectPolicy{
					AdapterID:            effect.OutputAdapterID,
					ExitKind:             policy.ExitReplyArtifact,
					LocalDestination:     true,
					AllowWithoutApproval: true,
					Capability: &v1.AdapterCapabilitySpec{
						CapabilityId:             "output",
						CapabilityVersion:        "1",
						CanonicalizerVersion:     "jcs-v1",
						IdempotencyMode:          v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
						IdempotencyWindowSeconds: 600,
						ReconcileMode:            v1.ReconcileMode_RECONCILE_MODE_NONE,
						CancelMode:               v1.CancelMode_CANCEL_MODE_NONE,
					},
					ReconcileUntil: now.Add(time.Hour),
				}, nil
			}
			return service.EffectPolicy{
				AdapterID:               "bank-adapter",
				ExitKind:                policy.ExitCapabilityAdapter,
				DestinationBusinessLine: "bank",
				AllowedDestinations:     []string{"acct-2"},
				Capability: &v1.AdapterCapabilitySpec{
					CapabilityId:             "bank.transfer",
					CapabilityVersion:        "1",
					CanonicalizerVersion:     "jcs-v1",
					IdempotencyMode:          v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
					IdempotencyWindowSeconds: 600,
					ReconcileMode:            v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
					CancelMode:               v1.CancelMode_CANCEL_MODE_NONE,
				},
				RequiredParams: []string{"amount"},
				ReconcileUntil: now.Add(time.Hour),
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("wiring.Build(minimal): %v", err)
	}
	if k.Hub != nil || k.Artifacts != nil {
		t.Fatalf("expected Hub and Artifacts nil in minimal profile, got Hub=%v Artifacts=%v", k.Hub, k.Artifacts)
	}

	sid, err := k.Service.Create(ctx, service.CreateRequest{
		BusinessLine: "bank",
		EndUser:      "alice",
		TargetID:     "teller",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	sub, err := k.Service.SubmitWithID(ctx, sid, "in-1", []*v1.ContentBlock{
		{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "transfer 100"}}},
	})
	if err != nil {
		t.Fatalf("SubmitWithID: %v", err)
	}
	st, err := k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatalf("Load after submit: %v", err)
	}
	if err := k.Store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: sub.ExecID, ExecEpoch: 1, BizVersion: "v1",
		}},
	}); err != nil {
		t.Fatalf("Commit ExecutionStarted: %v", err)
	}

	paramsJSON := []byte(`{"amount":100}`)
	paramsHash, err := jcs.ParamsSHA256(paramsJSON)
	if err != nil {
		t.Fatalf("ParamsSHA256: %v", err)
	}
	prop := &v1.Proposal{
		ProposalId:       "prop-1",
		ExecId:           sub.ExecID,
		ExecEpoch:        1,
		ExpectedStateRev: 0,
		ConsumedSeq:      st.Seq,
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		Intents: []*v1.EffectIntent{{
			IntentId:          "transfer-1",
			Kind:              v1.EffectKind_EFFECT_KIND_CAPABILITY,
			CapabilityId:      "bank.transfer",
			CapabilityVersion: "1",
			Recipient:         "acct-2",
			Resource:          "ledger/transfer",
			ParamsJson:        paramsJSON,
			SafetyProjection:  &v1.SafetyProjection{Recipient: "acct-2", PayloadSha256: paramsHash, Texts: []string{"transfer 100"}},
		}},
	}
	resp, err := k.Service.SubmitProposal(ctx, sid, prop, nil)
	if err != nil || resp.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		t.Fatalf("SubmitProposal = (%+v, %v), want accepted", resp, err)
	}
	effID := resp.GetEffectIdsByIntent()["transfer-1"]

	// 1. 审批并派发：模拟派发途中网络断连（未收到回执 -> 诚实落盘 unknown，随后对账确认成功）。
	proof, err := k.Service.ApproveEffect(ctx, sid, effID, "approver-1", effect.ApprovalInput{
		ParamsJSON:     []byte(`{"amount":100}`),
		RequiredParams: []string{"amount"},
	}, 5*time.Minute)
	if err != nil {
		t.Fatalf("ApproveEffect: %v", err)
	}
	row, err := k.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effID})
	if err != nil {
		t.Fatalf("Effects.Get: %v", err)
	}
	st, err = k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatalf("Load before dispatch: %v", err)
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		t.Fatalf("ApprovalInputFromEffect: %v", err)
	}
	cmd.RequiredParams = []string{"amount"}

	if err := k.Service.DispatchEffect(ctx, sid, effID, service.EffectDispatchAdapter{
		ID:      "bank-adapter",
		Command: cmd,
		Dispatch: func(_ context.Context, _ *session.State, _ effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			return nil, context.DeadlineExceeded
		},
	}, proof); err == nil {
		t.Fatal("DispatchEffect should propagate transport timeout")
	}

	// 2. 超时崩溃后账本诚实停留在 DispatchStarted + Pending（绝不猜测成功或失败）；
	// 随后外部对账查得真实银行成功回执，记录终态证据。
	row, err = k.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effID})
	if err != nil || row.DispatchStage != effect.DispatchStarted || row.OutcomeKnowledge != effect.Pending {
		t.Fatalf("after timeout: row=(%s,%s,%v), want (dispatch_started,pending)", row.DispatchStage, row.OutcomeKnowledge, err)
	}
	if err := k.Service.RecordEffectEvidence(ctx, effect.Evidence{
		Key:               row.Key,
		AdapterID:         row.AdapterID,
		Recipient:         row.Recipient,
		ParamsSHA256:      row.ParamsSHA256,
		DispatchEpoch:     row.DispatchEpoch,
		ReceiverReceiptID: "bank-rcpt-001",
		Outcome:           effect.Succeeded,
	}); err != nil {
		t.Fatalf("RecordEffectEvidence: %v", err)
	}
	row, err = k.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effID})
	if err != nil || row.OutcomeKnowledge != effect.Succeeded {
		t.Fatalf("after reconcile: row=(%s, %v), want succeeded", row.OutcomeKnowledge, err)
	}

	// 3. 关闭与删除在零可选能力存储下正常收敛。
	if err := k.Service.Close(ctx, sid, "user", "done"); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := k.Service.Delete(ctx, sid, "user_request", ""); err != nil {
		t.Fatalf("Delete: %v", err)
	}
}
