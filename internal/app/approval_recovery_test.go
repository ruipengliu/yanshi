package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/adapter/a2a"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
)

func TestApprovalA2AProjection(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("approval")
	core, p, _ := newExecutionCore(t, app.Memory(clk), clk, gen)
	sid, err := gen.Session("user")
	executionMust(t, err)
	seedExecution(t, ctx, core.Store, sid)
	core.Service.ApprovalFields = map[string]func(*v1.EffectIntent) ([]string, error){a2a.AdapterID: a2a.ApprovalParams}
	resolve := core.Service.ResolveEffect
	core.Service.ResolveEffect = func(ctx context.Context, st *session.State, i *v1.EffectIntent) (service.EffectPolicy, error) {
		rules, err := resolve(ctx, st, i)
		rules.AdapterID = a2a.AdapterID
		return rules, err
	}
	intent := makeBoundIntent(t, "send", v1.EffectKind_EFFECT_KIND_CAPABILITY, "send", "v1", "peer", "resource", map[string]string{"task": "request", "context": "details"})
	p.Intents = []*v1.EffectIntent{intent}
	if _, err = core.Service.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, effect.ErrInvalid) {
		t.Fatalf("inconsistent projection: %v", err)
	}
	intent.SafetyProjection.Texts = []string{"request", "details"}
	res, err := core.Service.SubmitProposal(ctx, sid, p, nil)
	executionMust(t, err)
	st, err := core.Service.Load(ctx, sid)
	executionMust(t, err)
	var manifest struct{ Params map[string]string }
	executionMust(t, json.Unmarshal([]byte(st.EffectStates[res.EffectIdsByIntent["send"]].Approval.GetSummary()), &manifest))
	if manifest.Params["task"] != "request" || manifest.Params["context"] != "details" {
		t.Fatal("incomplete A2A manifest")
	}
}

func TestExpiredApprovalAfterDispatch(t *testing.T) {
	for _, kind := range []string{"poll", "unknown", "postgres"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			stores := app.Memory(clk)
			if kind == "postgres" {
				pool, n := pgtest.FreshDatabase(t)
				stores = app.Postgres(pool, n, clk)
			}
			gen := ids.Sequential("approval")
			core, p, cmd := newExecutionCore(t, stores, clk, gen)
			svc := core.Service
			keys, err := auth.NewKernelKeyring(clk, 0)
			executionMust(t, err)
			executionMust(t, keys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval"))
			svc.KernelKeys = keys
			sid, err := gen.Session("user")
			executionMust(t, err)
			seedExecution(t, ctx, core.Store, sid)
			resolve := svc.ResolveEffect
			svc.ResolveEffect = func(ctx context.Context, st *session.State, i *v1.EffectIntent) (service.EffectPolicy, error) {
				rules, err := resolve(ctx, st, i)
				rules.AllowWithoutApproval = false
				rules.Capability.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
				rules.Capability.IdempotencyWindowSeconds = 600
				if kind == "unknown" {
					rules.Capability.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_NONE
				}
				return rules, err
			}
			res, err := svc.SubmitProposal(ctx, sid, p, nil)
			executionMust(t, err)
			key := effect.Key{SessionID: sid, EffectID: res.EffectIdsByIntent["send"]}
			executionMust(t, svc.Decide(ctx, sid, key.EffectID, true, "end_user:user"))
			row, err := stores.Effects.Get(ctx, key)
			executionMust(t, err)
			cmd.Approver = row.ApprovalApprover
			calls := 0
			executionMust(t, svc.DispatchEffect(ctx, sid, key.EffectID, service.EffectDispatchAdapter{ID: "adapter", Command: cmd, Dispatch: func(_ context.Context, e effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
				calls++
				row = e
				return nil, nil
			}}, service.ApprovalProofFromEffect(row)))
			clk.Advance(effect.MaxApprovalTTL)
			if err := svc.CancelExpiredApproval(ctx, key); !errors.Is(err, service.ErrConflict) {
				t.Fatalf("cancel after dispatch: %v", err)
			}
			r := core.Reconciler(executionPoller{effect.Evidence{Key: key, AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, ReceiverReceiptID: "first", Outcome: effect.Succeeded}})
			if err := r.Step(ctx, 1); !errors.Is(err, auth.ErrApprovalExpired) {
				t.Fatalf("retry authorization: %v", err)
			}
			after, err := stores.Effects.Get(ctx, key)
			executionMust(t, err)
			want := effect.Succeeded
			if kind == "unknown" {
				want = effect.Unknown
			}
			st, err := svc.Load(ctx, sid)
			executionMust(t, err)
			if after.OutcomeKnowledge != want || after.CancelDisposition != effect.CancelNone || after.DeliveryNo != 1 || calls != 1 || !after.ReconcileLeaseUntil.IsZero() || st.EffectStates[key.EffectID].OutcomeSeq == 0 {
				t.Fatalf("outcome=%s deliveries=%d lease=%v", after.OutcomeKnowledge, after.DeliveryNo, after.ReconcileLeaseUntil)
			}
		})
	}
}

// 模拟旧版本已经落盘的待办，升级后允许拒绝，但不能签发新许可。
func TestLegacyApprovalCannotBeApproved(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("legacy")
	core, _, _ := newExecutionCore(t, app.Memory(clk), clk, gen)
	sid, err := gen.Session("user")
	executionMust(t, err)
	seedExecution(t, ctx, core.Store, sid)
	id, err := gen.ForSession("eff", sid)
	executionMust(t, err)
	svc := core.Service
	svc.KernelKeys, err = auth.NewKernelKeyring(clk, 0)
	executionMust(t, err)
	executionMust(t, svc.KernelKeys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval"))
	intent := makeBoundIntent(t, "send", v1.EffectKind_EFFECT_KIND_CAPABILITY, "send", "v1", "peer", "resource", map[string]string{"private": "secret"})
	key := effect.Key{SessionID: sid, EffectID: id}
	cmd := effect.ApprovalInput{ApprovalTarget: effect.ApprovalTarget{Key: key, CapabilityID: "send", Recipient: "peer"}, ParamsJSON: intent.ParamsJson, Projection: intent.SafetyProjection}
	digest, err := svc.EffectApproval.Bind(ctx, cmd)
	executionMust(t, err)
	projection, err := proto.Marshal(cmd.Projection)
	executionMust(t, err)
	deadline := clk.Now().Add(time.Minute)
	_, err = svc.Effects.Create(ctx, effect.Effect{Key: key, ExecID: "exec", AdapterID: "adapter", CapabilityID: "send", CapabilityVersion: "v1", Recipient: "peer", Resource: "resource", ParamsJSON: string(cmd.ParamsJSON), SafetyProjectionProto: string(projection), ParamsSHA256: digest.ParamsSHA256, ProjectionSHA256: digest.ProjectionSHA256, DispatchStage: effect.AwaitingApproval, ReconcileUntil: deadline})
	executionMust(t, err)
	st, err := svc.Load(ctx, sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{ExecId: "exec", ExecEpoch: 1, ProposalId: "old", StateRev: 1, ConsumedSeq: 2, EffectIds: []string{id}}}}, &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{RunId: "exec", CallId: id, Summary: `{"recipient":"peer"}`, Deadline: timestamppb.New(deadline)}}}))
	for range 2 {
		if err := svc.Decide(ctx, sid, id, true, "end_user:user"); !errors.Is(err, service.ErrConflict) {
			t.Fatalf("legacy decision: %v", err)
		}
	}
	if _, err := svc.ApproveEffect(ctx, sid, id, "user", cmd, time.Minute); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("legacy proof: %v", err)
	}
	executionMust(t, svc.Decide(ctx, sid, id, false, "end_user:user"))
	row, err := svc.Effects.Get(ctx, key)
	executionMust(t, err)
	if row.CancelDisposition != effect.CancelledBeforeDispatch || row.ApprovalProofID != "" || row.DeliveryNo != 0 {
		t.Fatal("legacy approval escaped rejection")
	}
}

func TestExpiredApprovalCompensation(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			gen := ids.Sequential("expire")
			stores := app.Memory(clk)
			if backend == "postgres" {
				pool, n := pgtest.FreshDatabase(t)
				stores = app.Postgres(pool, n, clk)
			}
			core, p, _ := newExecutionCore(t, stores, clk, gen)
			sid, err := gen.Session("user")
			executionMust(t, err)
			seedExecution(t, ctx, core.Store, sid)
			svc := core.Service
			svc.KernelKeys, err = auth.NewKernelKeyring(clk, 0)
			executionMust(t, err)
			executionMust(t, svc.KernelKeys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval"))
			resolve := svc.ResolveEffect
			svc.ResolveEffect = func(ctx context.Context, st *session.State, i *v1.EffectIntent) (service.EffectPolicy, error) {
				rules, err := resolve(ctx, st, i)
				rules.AllowWithoutApproval = false
				rules.BudgetCharges = map[string]int64{"calls": 1}
				return rules, err
			}
			executionMust(t, stores.Budgets.InitBudget(ctx, "biz", "user", "exec", sid, map[string]int64{"calls": 1}, clk.Now()))
			res, err := svc.SubmitProposal(ctx, sid, p, nil)
			executionMust(t, err)
			key := effect.Key{SessionID: sid, EffectID: res.EffectIdsByIntent["send"]}
			executionMust(t, svc.Decide(ctx, sid, key.EffectID, true, "end_user:user"))
			st, err := svc.Load(ctx, sid)
			executionMust(t, err)
			if err := svc.CancelExpiredApproval(ctx, key); !errors.Is(err, service.ErrConflict) {
				t.Fatalf("premature expiry %v", err)
			}
			clk.Advance(effect.MaxApprovalTTL)
			tx := svc.ExecutionTransaction
			svc.ExecutionTransaction = func(ctx context.Context, id string, fn func(context.Context, service.ExecutionStores) error) error {
				return tx(ctx, id, func(ctx context.Context, stores service.ExecutionStores) error {
					copyStore := *stores.Store
					copyStore.Waking = crashApprovalWake{}
					stores.Store = &copyStore
					return fn(ctx, stores)
				})
			}
			if err := svc.CancelExpiredApproval(ctx, key); err == nil {
				t.Fatal("missing wake failure")
			}
			svc.ExecutionTransaction = tx
			row, err := stores.Effects.Get(ctx, key)
			executionMust(t, err)
			if row.CancelDisposition != effect.CancelNone || row.ApprovalProofToken == "" {
				t.Fatal("wake failed without rollback")
			}
			executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 2, BizVersion: "v1"}}}))
			before := st.Seq
			var wg sync.WaitGroup
			for range 2 {
				wg.Go(func() {
					if err := svc.CancelExpiredApproval(ctx, key); err != nil {
						t.Errorf("concurrent expiry: %v", err)
					}
				})
			}
			wg.Wait()
			executionMust(t, svc.CancelExpiredApproval(ctx, key))
			after, err := svc.Load(ctx, sid)
			executionMust(t, err)
			budget, err := stores.Budgets.GetBudget(ctx, "biz", "user", "exec")
			executionMust(t, err)
			if after.Seq != before+1 || after.EffectStates[key.EffectID].OutcomeSeq != after.Seq || budget.Reserved["calls"] != 0 || budget.Consumed["calls"] != 0 {
				t.Fatal("duplicate expiry or unreleased budget")
			}
		})
	}
}

func TestApprovalMemoryFields(t *testing.T) {
	for _, tc := range []struct {
		name    string
		extra   map[string]string
		invalid bool
	}{
		{"base", nil, false}, {"replace", map[string]string{"replaces": "prior"}, false}, {"expiry", map[string]string{"valid_until": "2031-06-05"}, false},
		{"both", map[string]string{"replaces": "prior", "valid_until": "2031-06-05"}, false},
		{"alias", map[string]string{"Replaces": "unlisted"}, true}, {"conflict", map[string]string{"valid_until": "2031-06-05", "VALID_UNTIL": "2032-01-01"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			keys, err := auth.NewKernelKeyring(clk, 0)
			executionMust(t, err)
			executionMust(t, keys.GenerateKey(auth.PurposeApprovalProof, "biz", "sign"))
			def := &agentdef.Def{Name: "companion", Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Capabilities: []string{"memory_save"}, Context: agentdef.Context{Scope: agentdef.ScopeRun}}
			agents, err := agentdef.NewRegistry(def)
			executionMust(t, err)
			core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, IDs: ids.Sequential, KernelKeys: keys, Agents: agents})
			svc := core.Service
			sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: def.Name})
			executionMust(t, err)
			sub, err := svc.Submit(ctx, sid, model.TextBlocks("记住我的偏好"))
			executionMust(t, err)
			st, err := svc.Load(ctx, sid)
			executionMust(t, err)
			executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.RunID, RunId: sub.RunID, ExecEpoch: 1, BizVersion: "1", StartSeq: st.Seq}}}))
			caps, err := runtime.ExecutionCapabilities(ctx, core.Catalog, agents, st, def.View(), svc.CurrentCapabilityScope)
			executionMust(t, err)
			var version string
			for _, cp := range caps {
				if cp.CapabilityId == "memory_save" {
					version = cp.CapabilityVersion
				}
			}
			if version == "" {
				t.Fatal("memory unavailable")
			}
			svc.ResolveEffect = func(ctx context.Context, st *session.State, i *v1.EffectIntent) (service.EffectPolicy, error) {
				rules, err := core.ResolveEffect(ctx, st, i)
				rules.AllowWithoutApproval = false
				return rules, err
			}
			params := map[string]string{"category": "preference", "content": "喜欢热茶"}
			maps.Copy(params, tc.extra)
			intent := makeBoundIntent(t, "save", v1.EffectKind_EFFECT_KIND_CAPABILITY, "memory_save", version, "memory", "user", params)
			res, err := svc.SubmitProposal(ctx, sid, &v1.Proposal{ProposalId: "p", ExecId: sub.RunID, ExecEpoch: 1, ConsumedSeq: st.Seq, Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS}, Intents: []*v1.EffectIntent{intent}}, nil)
			if tc.invalid {
				if err == nil {
					t.Fatal("accepted ambiguous fields")
				}
				return
			}
			executionMust(t, err)
			id := res.EffectIdsByIntent["save"]
			after, err := svc.Load(ctx, sid)
			executionMust(t, err)
			var manifest struct{ Params map[string]string }
			executionMust(t, json.Unmarshal([]byte(after.EffectStates[id].Approval.GetSummary()), &manifest))
			if !maps.Equal(manifest.Params, params) {
				t.Fatalf("manifest=%v want=%v", manifest.Params, params)
			}
			executionMust(t, svc.Decide(ctx, sid, id, true, "end_user:user"))
			row, err := svc.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: id})
			executionMust(t, err)
			_, err = svc.AuthorizeEffectDispatch(ctx, row)
			executionMust(t, err)
			for field := range tc.extra {
				altered := maps.Clone(params)
				altered[field] = "changed"
				// 连同投影一起重算，确保拒绝来自已签名的绑定，而非投影自身不一致。
				changed := makeBoundIntent(t, "save", intent.Kind, intent.CapabilityId, version, intent.Recipient, intent.Resource, altered)
				projection, err := proto.Marshal(changed.SafetyProjection)
				executionMust(t, err)
				row.ParamsJSON, row.SafetyProjectionProto = string(changed.ParamsJson), string(projection)
				if _, err = svc.AuthorizeEffectDispatch(ctx, row); !errors.Is(err, auth.ErrInvalidKernelToken) {
					t.Fatalf("accepted changed %s", field)
				}
			}
		})
	}
}
