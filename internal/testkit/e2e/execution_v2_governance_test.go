package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	adaptermcp "github.com/ruipengliu/yanshi/internal/extensions/mcp"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/gateway/channel"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/model/echo"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

type y5AdapterStub struct {
	mu         sync.Mutex
	dispatched []effect.Effect
	polled     []effect.Effect
	cancelled  []effect.Effect
	onDispatch func(context.Context, effect.Effect) (*effect.Evidence, error)
	onPoll     func(context.Context, effect.Effect) (*effect.Evidence, error)
	onCancel   func(context.Context, effect.Effect) (*effect.Evidence, error)
}

func (a *y5AdapterStub) Dispatch(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	a.mu.Lock()
	a.dispatched = append(a.dispatched, e)
	fn := a.onDispatch
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, e)
	}
	return nil, nil
}

func (a *y5AdapterStub) Reconcile(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	a.mu.Lock()
	a.polled = append(a.polled, e)
	fn := a.onPoll
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, e)
	}
	return nil, nil
}

func (a *y5AdapterStub) Cancel(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	a.mu.Lock()
	a.cancelled = append(a.cancelled, e)
	fn := a.onCancel
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, e)
	}
	return nil, nil
}

func makeBoundIntent(t *testing.T, id string, kind v2.EffectKind, capID, capVer, recipient, resource string, params any) *v2.EffectIntent {
	t.Helper()
	raw, err := json.Marshal(params)
	executionMust(t, err)
	sha, err := jcs.ParamsSHA256(raw)
	executionMust(t, err)
	return &v2.EffectIntent{
		IntentId:          id,
		Kind:              kind,
		CapabilityId:      capID,
		CapabilityVersion: capVer,
		Recipient:         recipient,
		Resource:          resource,
		ParamsJson:        raw,
		SafetyProjection: &v2.SafetyProjection{
			Recipient:     recipient,
			PayloadSha256: sha,
			Texts:         []string{id + ":" + resource},
		},
	}
}

func TestExecutionV2ResolveEffectAllKindsAndScheduleCancelInteractionChild(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	targets, err := target.NewRegistry(
		&target.Target{BusinessLine: "biz",
			ID: "parent", Version: "1",
			Decider:      target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
			Capabilities: []string{"agent:helper"},
		},
		&target.Target{BusinessLine: "biz",
			ID: "helper", Version: "1", AllowedModels: []string{"echo/any"},
			Decider: target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
		},
	)
	executionMust(t, err)

	var sid string
	var stepNum atomic.Int32
	var interactionEffID, scheduleEffID, childEffID, cancelEffID string
	var gotChildSuccess atomic.Bool
	mux := v2DecideMux(func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
		if sid != "" && req.GetSessionId() != sid {
			return &v2.Proposal{
				ProposalId: "child-prop", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				Intents: []*v2.EffectIntent{makeOutputIntent(t, "child-out", "user", "helper summary")},
			}, nil
		}
		n := stepNum.Add(1)
		switch n {
		case 1:
			// 并行提出 SCHEDULE + CHILD_EXECUTION + INTERACTION，等待全部结算。
			schedIntent := makeBoundIntent(t, "sched-1", v2.EffectKind_EFFECT_KIND_SCHEDULE, "", "", "user", "daily-reminder", map[string]any{
				"action":      "create",
				"schedule_id": "daily-reminder",
				"text":        "喝水提醒",
				"time_zone":   "UTC",
				"rrule":       "FREQ=DAILY;BYHOUR=9;BYMINUTE=0",
			})
			childIntent := makeBoundIntent(t, "child-1", v2.EffectKind_EFFECT_KIND_CHILD_EXECUTION, "", "", "helper", "summarize this task", map[string]any{
				"agent": "helper",
				"task":  "summarize this task",
			})
			interIntent := makeBoundIntent(t, "inter-1", v2.EffectKind_EFFECT_KIND_INTERACTION, "", "", "user", "confirm://action", map[string]any{
				"kind":    "confirm",
				"version": 1,
			})
			return &v2.Proposal{
				ProposalId: "prop-1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
				Intents: []*v2.EffectIntent{schedIntent, childIntent, interIntent},
			}, nil
		case 2:
			for _, ev := range req.GetNewFacts() {
				if e := ev.GetEffectEvidenceRecorded(); e != nil && e.GetEffectId() == childEffID &&
					e.GetOutcomeKnowledge() == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
					gotChildSuccess.Store(true)
				}
			}
			// 提交一个等待取消的长效果 + 随后的 OUTPUT 并完成。
			return &v2.Proposal{
				ProposalId: "prop-2", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				Intents: []*v2.EffectIntent{
					makeOutputIntent(t, "final-out", "user", "all non-output effects converged"),
				},
			}, nil
		default:
			return nil, fmt.Errorf("unexpected decide call %d", n)
		}
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := hc

	stores := wiring.Memory(clk)
	// 不传 opts.ResolveEffect，验证生产默认 Core.ResolveEffect 路由全类型效果。
	core := wiring.New(stores, wiring.Options{
		Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops,
		Models:   wiring.ModelOptions{Model: echo.Provider{}},
		Security: wiring.SecurityOptions{AcceptRelay: func(_ context.Context, bl, _ string) (bool, error) { return bl == "biz", nil }},
	})

	sid, err = core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "parent"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("run all"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	// 先推几步完成第 1 轮调度与子会话派发、以及子会话执行与 INTERACTION 开启。
	runWorkerSteps(t, w, 40, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		exec := st.Executions.Get(sub.ExecID)
		if exec == nil || len(exec.EffectIDs) < 3 {
			return false
		}
		scheduleEffID, childEffID, interactionEffID = exec.EffectIDs[0], exec.EffectIDs[1], exec.EffectIDs[2]
		return st.Schedules["daily-reminder"] != nil &&
			st.EffectStates.Get(childEffID).OutcomeKnowledge == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED &&
			st.EffectStates.Get(interactionEffID).Dispatched
	})

	// 响应 INTERACTION，唤醒父 Execution 进入第 2 轮 Decide 并发送 OUTPUT。
	respDigest := sha256.Sum256([]byte(`{"approved":true}`))
	executionMust(t, core.Service.RespondInteraction(t.Context(), sid, service.InteractionResponse{
		EffectID: interactionEffID, InteractionID: interactionEffID, ResponseID: "resp-1", Responder: "user",
		Version: 1, ResponseSHA256: hex.EncodeToString(respDigest[:]), Provenance: v2.Provenance_PROVENANCE_USER_DIRECT,
	}))

	runWorkerSteps(t, w, 15, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		r := st.Executions.Get(sub.ExecID)
		return r != nil && r.Status == session.ExecutionDone
	})
	if !gotChildSuccess.Load() {
		t.Fatal("parent Decide did not receive child execution Succeeded evidence")
	}
	if scheduleEffID == "" {
		t.Fatal("expected schedule effect ID")
	}

	// 单独验证 EFFECT_KIND_CANCEL：对新提交但未派发的高危效果执行取消效果。
	sub2, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("cancel test"))
	executionMust(t, err)
	st2, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st2, &v2.Event{Payload: &v2.Event_ExecutionStarted{
		ExecutionStarted: &v2.ExecutionStarted{ExecId: sub2.ExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: st2.Seq},
	}}))
	pendingSched := makeBoundIntent(t, "sched-cancel-target", v2.EffectKind_EFFECT_KIND_SCHEDULE, "", "", "user", "cancel-target", map[string]any{
		"action": "create", "schedule_id": "cancel-target", "text": "temp", "time_zone": "UTC", "rrule": "FREQ=DAILY;BYHOUR=10;BYMINUTE=0",
	})
	pTarget, err := core.Service.SubmitProposal(t.Context(), sid, &v2.Proposal{
		ProposalId: "prop-target", ExecId: sub2.ExecID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st2.Seq,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		Intents: []*v2.EffectIntent{pendingSched},
	}, nil)
	executionMust(t, err)
	targetID := pTarget.GetEffectIdsByIntent()["sched-cancel-target"]
	st2b, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	cancelIntent := makeBoundIntent(t, "cancel-target-eff", v2.EffectKind_EFFECT_KIND_CANCEL, "", "", "user", targetID, map[string]any{"target_effect_id": targetID})
	cancelIntent.TargetEffectId = targetID
	pCancel, err := core.Service.SubmitProposal(t.Context(), sid, &v2.Proposal{
		ProposalId: "prop-cancel", ExecId: sub2.ExecID, ExecEpoch: 1, ExpectedStateRev: st2b.Executions.Get(sub2.ExecID).StateRev, ConsumedSeq: st2b.Seq,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
		Intents: []*v2.EffectIntent{cancelIntent},
	}, nil)
	executionMust(t, err)
	cancelEffID = pCancel.GetEffectIdsByIntent()["cancel-target-eff"]
	executionMust(t, core.Service.DispatchCancelEffect(t.Context(), sid, cancelEffID))
	targetRow, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: targetID})
	executionMust(t, err)
	if targetRow.CancelDisposition != effect.CancelledBeforeDispatch {
		t.Fatalf("expected target effect CancelledBeforeDispatch, got %s", targetRow.CancelDisposition)
	}
	cancelRow, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: cancelEffID})
	executionMust(t, err)
	if cancelRow.OutcomeKnowledge != effect.Succeeded {
		t.Fatalf("expected cancel effect Succeeded, got %s", cancelRow.OutcomeKnowledge)
	}
}

func TestExecutionV2WaitEffectsParallelAndWaitTimerPG(t *testing.T) {
	for _, mode := range []string{"memory", "postgres", "insufficient", "postgres-insufficient"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			stores := wiring.Memory(clk)
			if strings.HasPrefix(mode, "postgres") {
				pool, notifier := pgtest.FreshDatabase(t)
				cfg := pool.Config()
				cfg.MaxConns = 4
				limited, err := pgxpool.NewWithConfig(ctx, cfg)
				executionMust(t, err)
				t.Cleanup(limited.Close)
				stores = pgwiring.Postgres(limited, notifier, clk)
			}

			targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
				ID: "companion", Version: "1",
				Decider: target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
			})
			executionMust(t, err)

			stubA := &y5AdapterStub{}
			stubB := &y5AdapterStub{}
			var turn atomic.Int32
			var joinedEvidenceCount int
			var wokeAfterTimer atomic.Bool
			resumeAt := clk.Now().Add(5 * time.Minute)

			mux := v2DecideMux(func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
				switch turn.Add(1) {
				case 1:
					return &v2.Proposal{
						ProposalId: "prop-parallel", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
						ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
						Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
						Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
						Intents: []*v2.EffectIntent{
							makeBoundIntent(t, "branch-a", v2.EffectKind_EFFECT_KIND_CAPABILITY, "branch_a", "v1", "adapter-a", "res-a", map[string]any{"n": 1}),
							makeBoundIntent(t, "branch-b", v2.EffectKind_EFFECT_KIND_CAPABILITY, "branch_b", "v1", "adapter-b", "res-b", map[string]any{"n": 2}),
						},
					}, nil
				case 2:
					for _, ev := range req.GetNewFacts() {
						if ev.GetEffectEvidenceRecorded() != nil {
							joinedEvidenceCount++
						}
					}
					return &v2.Proposal{
						ProposalId: "prop-timer", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
						ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
						Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
						Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER, ResumeAt: timestamppb.New(resumeAt)},
					}, nil
				case 3:
					if !clk.Now().Before(resumeAt) {
						wokeAfterTimer.Store(true)
					}
					return &v2.Proposal{
						ProposalId: "prop-done", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
						ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
						Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
						Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
						Intents: []*v2.EffectIntent{makeOutputIntent(t, "done-out", "user", "parallel and timer ok")},
					}, nil
				default:
					return nil, errors.New("unexpected decide turn")
				}
			})
			hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				return rec.Result(), nil
			})}
			loops := hc

			limit := int64(2)
			if strings.HasSuffix(mode, "insufficient") {
				limit = 1
			}
			core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops,
				AdapterCatalog: testAdapterCatalog(t, testAdapter("adapter-a", "branch_a", "adapter-a", "res-a"), testAdapter("adapter-b", "branch_b", "adapter-b", "res-b")),
				EffectAdapters: map[string]effect.AdapterClient{"adapter-a": stubA, "adapter-b": stubB}, Limits: wiring.LimitOptions{ManagedCallLimits: map[string]int64{"biz": limit}}})

			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
			executionMust(t, err)
			sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("go"))
			executionMust(t, err)

			w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
			if limit == 1 {
				runWorkerSteps(t, w, 12, func() bool {
					st, err := core.Service.Load(ctx, sid)
					executionMust(t, err)
					return st.Executions.Get(sub.ExecID).Status == session.ExecutionFailed
				})
				b, err := stores.Budgets.GetBudget(ctx, "biz", "user", sub.ExecID)
				executionMust(t, err)
				if b.Reserved["calls"]+b.Consumed["calls"] != 0 || len(stubA.dispatched)+len(stubB.dispatched) != 0 || turn.Load() != 1 {
					t.Fatal("batch exceeded hard limit or retried")
				}
				return
			}
			runWorkerSteps(t, w, 15, func() bool {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				r := st.Executions.Get(sub.ExecID)
				stubA.mu.Lock()
				da := len(stubA.dispatched)
				stubA.mu.Unlock()
				stubB.mu.Lock()
				db := len(stubB.dispatched)
				stubB.mu.Unlock()
				return r != nil && r.Status == session.ExecutionWaiting && da == 1 && db == 1
			})

			budget, err := stores.Budgets.GetBudget(ctx, "biz", "user", sub.ExecID)
			executionMust(t, err)
			if budget.Reserved["calls"] != 2 || budget.RootSessionID != sid {
				t.Fatalf("reserved=%v", budget.Reserved)
			}
			// 先结算 branch-a：仍有 branch-b 未结算，不能提前进入第 2 轮 Decide。
			rowA := stubA.dispatched[0]
			executionMust(t, core.Service.RecordEffectEvidence(ctx, effect.Evidence{
				Key: rowA.Key, AdapterID: rowA.AdapterID, Recipient: rowA.Recipient,
				ParamsSHA256: rowA.ParamsSHA256, DispatchEpoch: rowA.DispatchEpoch,
				ReceiverReceiptID: "rcpt-a", Outcome: effect.Succeeded,
			}))
			runWorkerSteps(t, w, 5, func() bool {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				r := st.Executions.Get(sub.ExecID)
				return r != nil && r.Status == session.ExecutionWaiting
			})
			if turn.Load() != 1 {
				t.Fatalf("expected decide not called with only 1 of 2 branches settled, turn=%d", turn.Load())
			}

			// 再结算 branch-b：两分支汇合后进入第 2 轮 Decide，然后提交 WAIT_TIMER 并持久停放。
			rowB := stubB.dispatched[0]
			executionMust(t, core.Service.RecordEffectEvidence(ctx, effect.Evidence{
				Key: rowB.Key, AdapterID: rowB.AdapterID, Recipient: rowB.Recipient,
				ParamsSHA256: rowB.ParamsSHA256, DispatchEpoch: rowB.DispatchEpoch,
				ReceiverReceiptID: "rcpt-b", Outcome: effect.Succeeded,
			}))
			runWorkerSteps(t, w, 10, func() bool {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				r := st.Executions.Get(sub.ExecID)
				exec := st.Executions.Get(sub.ExecID)
				return turn.Load() == 2 && r != nil && r.Status == session.ExecutionWaiting &&
					exec != nil && exec.Status == session.ExecutionWaiting && !exec.ResumeAt.IsZero()
			})

			// 到点前不得提前唤醒。
			clk.Advance(4 * time.Minute)
			_, _ = w.Step(ctx)
			if turn.Load() != 2 {
				t.Fatalf("WAIT_TIMER woke prematurely before resume_at")
			}

			// 越过 resume_at 后唤醒进入第 3 轮并完成 OUTPUT。
			clk.Advance(2 * time.Minute)
			runWorkerSteps(t, w, 10, func() bool {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				r := st.Executions.Get(sub.ExecID)
				return r != nil && r.Status == session.ExecutionDone
			})
			budget, err = stores.Budgets.GetBudget(ctx, "biz", "user", sub.ExecID)
			executionMust(t, err)
			if budget.Consumed["calls"] != 2 || budget.Reserved["calls"] != 0 {
				t.Fatalf("settled=%v reserved=%v", budget.Consumed, budget.Reserved)
			}
			if joinedEvidenceCount != 2 || !wokeAfterTimer.Load() {
				t.Fatalf("joined=%d wokeAfterTimer=%v", joinedEvidenceCount, wokeAfterTimer.Load())
			}
		})
	}
}

func TestExecutionV2ReconcilerThreeAdapterClassesCrashCancelLate(t *testing.T) {
	t.Run("no_proof_zero_retry_honest_unknown_wakes_wait_effects", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
			ID: "companion", Version: "1",
			Decider: target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
		})
		executionMust(t, err)

		noProofStub := &y5AdapterStub{
			onDispatch: func(_ context.Context, _ effect.Effect) (*effect.Evidence, error) {
				return nil, nil // 丢回执 / Worker 强杀
			},
		}
		var sawUnknownFact atomic.Bool
		var turn atomic.Int32
		mux := v2DecideMux(func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
			if turn.Add(1) == 1 {
				return &v2.Proposal{
					ProposalId: "prop-unknown-1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
					ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
					Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
					Intents: []*v2.EffectIntent{
						makeBoundIntent(t, "wire-transfer", v2.EffectKind_EFFECT_KIND_CAPABILITY, "wire", "v1", "no-proof", "acct-1", map[string]any{"amt": 100}),
					},
				}, nil
			}
			for _, ev := range req.GetNewFacts() {
				if e := ev.GetEffectEvidenceRecorded(); e != nil && e.GetOutcomeKnowledge() == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN {
					sawUnknownFact.Store(true)
				}
			}
			return &v2.Proposal{
				ProposalId: "prop-unknown-2", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				Intents: []*v2.EffectIntent{makeOutputIntent(t, "out-unknown", "user", "transfer outcome is unknown; please check bank statement")},
			}, nil
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		loops := hc
		stores := wiring.Memory(clk)
		core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops,
			AdapterCatalog: testAdapterCatalog(t, testAdapter("no-proof", "wire", "no-proof", "acct-1")),
			EffectAdapters: map[string]effect.AdapterClient{"no-proof": noProofStub}})

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("pay"))
		executionMust(t, err)

		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Executions.Get(sub.ExecID)
			return r != nil && r.Status == session.ExecutionWaiting && len(noProofStub.dispatched) == 1
		})

		// 运行对账器：无证明能力自动重投为 0，并诚实暴露 OUTCOME_KNOWLEDGE_UNKNOWN 唤醒等待方。
		clk.Advance(time.Hour)
		reconciler := core.Reconciler(nil)
		executionMust(t, reconciler.Step(t.Context(), 10))
		if len(noProofStub.dispatched) != 1 || len(noProofStub.polled) != 0 {
			t.Fatalf("no-proof adapter unexpectedly retried or polled: dispatched=%d polled=%d", len(noProofStub.dispatched), len(noProofStub.polled))
		}
		effID := noProofStub.dispatched[0].EffectID
		row, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
		executionMust(t, err)
		if row.OutcomeKnowledge != effect.Unknown || row.DeliveryNo != 1 {
			t.Fatalf("expected Unknown/DeliveryNo=1, got %+v", row)
		}

		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Executions.Get(sub.ExecID)
			return r != nil && r.Status == session.ExecutionDone
		})
		if !sawUnknownFact.Load() {
			t.Fatal("expected L1 Decide to receive OUTCOME_KNOWLEDGE_UNKNOWN")
		}
		events, err := stores.Log.Read(t.Context(), sid, 0, 100)
		executionMust(t, err)
		var sawDelivered bool
		for _, ev := range events {
			if ev.GetOutputDelivered() != nil {
				sawDelivered = true
			}
		}
		if !sawDelivered {
			t.Fatal("expected recovery OUTPUT to be delivered before completing run after consumed UNKNOWN")
		}
	})

	t.Run("idempotent_retry_and_poll_after_close_and_conflicted_review", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
			ID: "companion", Version: "1",
			Decider: target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
		})
		executionMust(t, err)

		pollerStub := &y5AdapterStub{}
		retryStub := &y5AdapterStub{}
		pollerStub.onPoll = func(_ context.Context, e effect.Effect) (*effect.Evidence, error) {
			return &effect.Evidence{
				Key: e.Key, AdapterID: e.AdapterID, Recipient: e.Recipient,
				ParamsSHA256: e.ParamsSHA256, DispatchEpoch: e.DispatchEpoch,
				ReceiverReceiptID: "poll-ok", Outcome: effect.Succeeded,
			}, nil
		}
		retryStub.onCancel = func(_ context.Context, e effect.Effect) (*effect.Evidence, error) {
			return &effect.Evidence{
				Key: e.Key, AdapterID: e.AdapterID, Recipient: e.Recipient,
				ParamsSHA256: e.ParamsSHA256, DispatchEpoch: e.DispatchEpoch,
				ReceiverReceiptID: "cancel-ack", Outcome: effect.FailedConfirmed,
				CancellationVerified: true, EvidenceRef: "proof://cancelled",
			}, nil
		}

		stores := wiring.Memory(clk)
		poller := testAdapter("poller", "charge", "poller", "order-1")
		poller.Spec.ReconcileMode = v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
		retrier := testAdapter("retrier", "notify", "retrier", "msg-1")
		retrier.Spec.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		retrier.Spec.IdempotencyWindowSeconds = 120
		retrier.Spec.ReconcileMode = v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
		retrier.Spec.CancelMode = v2.CancelMode_CANCEL_MODE_REQUEST
		core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(),
			AdapterCatalog: testAdapterCatalog(t, poller, retrier),
			EffectAdapters: map[string]effect.AdapterClient{"poller": pollerStub, "retrier": retryStub},
		})

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("reconcile"))
		executionMust(t, err)
		st0, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		executionMust(t, core.Store.Commit(t.Context(), st0, &v2.Event{Payload: &v2.Event_ExecutionStarted{
			ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: st0.Seq},
		}}))
		intentPoll := makeBoundIntent(t, "eff-poll", v2.EffectKind_EFFECT_KIND_CAPABILITY, "charge", "v1", "poller", "order-1", map[string]any{"id": "o1"})
		intentRetry := makeBoundIntent(t, "eff-retry", v2.EffectKind_EFFECT_KIND_CAPABILITY, "notify", "v1", "retrier", "msg-1", map[string]any{"id": "m1"})
		prop, err := core.Service.SubmitProposal(t.Context(), sid, &v2.Proposal{
			ProposalId: "prop-reconcile", ExecId: sub.ExecID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st0.Seq,
			Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
			Intents: []*v2.EffectIntent{intentPoll, intentRetry},
		}, nil)
		executionMust(t, err)

		effRetryID := prop.GetEffectIdsByIntent()["eff-retry"]
		effPollID := prop.GetEffectIdsByIntent()["eff-poll"]
		stLoaded, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		_, err = core.DispatchPendingEffect(t.Context(), stLoaded, sub.ExecID)
		executionMust(t, err)
		_, err = core.DispatchPendingEffect(t.Context(), stLoaded, sub.ExecID)
		executionMust(t, err)

		// 幂等适配器去重窗内重投一次。
		clk.Advance(time.Minute)
		reconciler := core.Reconciler(nil)
		executionMust(t, reconciler.Step(t.Context(), 10))
		if len(retryStub.dispatched) != 2 || retryStub.dispatched[0].EffectID != effRetryID || retryStub.dispatched[1].EffectID != effRetryID {
			t.Fatalf("expected keyed retry with identical EffectID, got %+v", retryStub.dispatched)
		}

		// 并发取消 retry 效果：对账器停止重投并走 Cancel 验证取消证明。
		executionMust(t, core.Service.CancelEffect(t.Context(), sid, effRetryID))
		clk.Advance(5 * time.Second)
		executionMust(t, reconciler.Step(t.Context(), 10))
		rowRetry, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effRetryID})
		executionMust(t, err)
		if len(retryStub.dispatched) != 2 || rowRetry.CancelDisposition != effect.CancellationAcknowledged || rowRetry.OutcomeKnowledge != effect.FailedConfirmed {
			t.Fatalf("expected cancel acknowledged & no further retries: dispatched=%d row=%+v", len(retryStub.dispatched), rowRetry)
		}

		// 关闭 Session 后，对账器继续轮询可查询适配器并写 EffectReconciledAfterClose。
		executionMust(t, core.Service.Close(t.Context(), sid, "user", "done"))
		clk.Advance(10 * time.Second)
		executionMust(t, reconciler.Step(t.Context(), 10))
		rowPoll, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effPollID})
		executionMust(t, err)
		if rowPoll.OutcomeKnowledge != effect.Succeeded {
			t.Fatalf("expected polled outcome Succeeded after close, got %+v", rowPoll)
		}

		// 矛盾迟到终态证据 -> 进入 ConflictedReview。
		executionMust(t, core.Service.RecordEffectEvidence(t.Context(), effect.Evidence{
			Key: rowPoll.Key, AdapterID: rowPoll.AdapterID, Recipient: rowPoll.Recipient,
			ParamsSHA256: rowPoll.ParamsSHA256, DispatchEpoch: rowPoll.DispatchEpoch,
			ReceiverReceiptID: "contradict-fail", Outcome: effect.FailedConfirmed,
		}))
		rowConflict, err := stores.Effects.Get(t.Context(), rowPoll.Key)
		executionMust(t, err)
		if rowConflict.OutcomeKnowledge != effect.ConflictedReview {
			t.Fatalf("expected ConflictedReview on contradictory terminal evidence, got %+v", rowConflict)
		}
		envelopes, err := stores.Outbox.List(t.Context(), "biz")
		executionMust(t, err)
		var sawAfterClose bool
		for _, env := range envelopes {
			if env.Kind == outbox.EffectReconciledAfterClose && env.CallID == effPollID {
				sawAfterClose = true
			}
		}
		if !sawAfterClose {
			t.Fatalf("expected EffectReconciledAfterClose in outbox, got %+v", envelopes)
		}
	})
}

func TestExecutionV2ApprovalProofAndSecurityNegatives(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	keys, err := auth.NewKernelKeyring(clk, time.Hour)
	executionMust(t, err)
	executionMust(t, keys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval-1"))
	executionMust(t, keys.GenerateKey(auth.PurposeStepToken, "biz", "step-1"))

	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider:      target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
		Capabilities: []string{"transfer"},
	})
	executionMust(t, err)

	var dispatched atomic.Int32
	highRiskCap := capability.Func{
		S: capability.Spec{Name: "transfer", ApprovalParams: []string{"amount"}, ApprovalRecipient: "bank", Risk: v2.Risk_RISK_HIGH},
		Fn: func(_ context.Context, _ capability.Invocation) ([]*v2.ContentBlock, error) {
			dispatched.Add(1)
			return model.TextBlocks("transferred"), nil
		},
	}

	stores := wiring.Memory(clk)
	core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), Local: []capability.Capability{highRiskCap}, Security: wiring.SecurityOptions{KernelKeys: keys}})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("send $100"))
	executionMust(t, err)
	st0, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st0, &v2.Event{Payload: &v2.Event_ExecutionStarted{
		ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: st0.Seq},
	}}))

	tgt, err := targets.Resolve(st0.Created.GetBusinessLine(), st0.Target.GetTargetId(), st0.Target.GetVersion())
	executionMust(t, err)
	caps, err := runtime.ExecutionCapabilities(t.Context(), core.Catalog, st0, tgt, core.Service.CurrentCapabilityScope)
	executionMust(t, err)
	var transferVer string
	for _, cp := range caps {
		if cp.GetCapabilityId() == "transfer" {
			transferVer = cp.GetCapabilityVersion()
		}
	}
	if transferVer == "" {
		t.Fatalf("missing transfer capability in %+v", caps)
	}
	intent := makeBoundIntent(t, "eff-high", v2.EffectKind_EFFECT_KIND_CAPABILITY, "transfer", transferVer, "bank", "acct-dst", map[string]any{"amount": "100"})
	intent.SourceDependencies = []*v2.SourceVersion{{SourceKind: "example.memory", SourceId: "mem-auth", SourceEpoch: 2}}
	prop, err := core.Service.SubmitProposal(t.Context(), sid, &v2.Proposal{
		ProposalId: "prop-high", ExecId: sub.ExecID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st0.Seq,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
		Intents: []*v2.EffectIntent{intent},
	}, nil)
	executionMust(t, err)
	effID := prop.GetEffectIdsByIntent()["eff-high"]

	// 高危效果初始必须为 AwaitingApproval，DispatchPendingEffect 绝不无凭证自动派发。
	stLoaded, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	handled, err := core.DispatchPendingEffect(t.Context(), stLoaded, sub.ExecID)
	executionMust(t, err)
	if handled || dispatched.Load() != 0 {
		t.Fatalf("high-risk effect dispatched without approval: handled=%v count=%d", handled, dispatched.Load())
	}

	// 1. 步令牌冒充 ApprovalProof 必须被拒。
	stepTok, err := keys.SignStepToken("biz", auth.StepTokenBinding{
		Audience: service.ExecutionModelAudience, SessionID: sid, ExecID: sub.ExecID, ExecEpoch: 1, BusinessLine: "biz", EndUser: "user",
	}, auth.KernelTokenLifetime{JTI: "step_jti", IssuedAt: clk.Now(), ExpiresAt: clk.Now().Add(time.Minute)})
	executionMust(t, err)
	adapter := service.EffectDispatchAdapter{
		ID:      effect.CapabilityAdapterID,
		Command: effect.ApprovalInput{ParamsJSON: intent.GetParamsJson(), Projection: intent.GetSafetyProjection()},
		Dispatch: func(_ context.Context, row effect.Effect, _ effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
			return &effect.Evidence{
				Key: row.Key, AdapterID: row.AdapterID, Recipient: row.Recipient,
				ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch,
				ReceiverReceiptID: "high-1", Outcome: effect.Succeeded,
			}, nil
		},
	}
	if err := core.Service.DispatchEffect(t.Context(), sid, effID, adapter, effect.ApprovalProof{Token: stepTok}); err == nil {
		t.Fatal("accepted step_token substituted as ApprovalProof")
	}

	// 2. 签发合规 Ed25519 ApprovalProof 并用 JWKS 公钥验证。
	proof, err := core.Service.ApproveEffect(t.Context(), sid, effID, "user", adapter.Command, effect.MaxApprovalTTL)
	executionMust(t, err)
	jwksVerifier, err := auth.NewKernelVerifierFromJWKS(clk, effect.MaxApprovalTTL, keys.JWKS())
	executionMust(t, err)
	cmdWithTarget := adapter.Command
	rowApproved, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
	executionMust(t, err)
	cmdWithTarget.ApprovalTarget = effect.ApprovalTarget{
		Key: rowApproved.Key, Audience: effect.CapabilityAdapterID, Domain: "biz",
		CapabilityID: "transfer", CapabilityVersion: transferVer, Recipient: "bank", Resource: "acct-dst", Approver: "user",
		RevocationEpoch: rowApproved.ApprovalRevocationEpoch,
	}
	cmdWithTarget.Approver = "user"
	if _, err := core.Service.EffectApproval.VerifyDispatch(t.Context(), jwksVerifier, proof.Token, cmdWithTarget); err != nil {
		t.Fatalf("JWKS verifier failed valid ApprovalProof: %v", err)
	}

	// 3. 参数篡改、换目标必须被拒。
	tampered := adapter
	tampered.Command.ParamsJSON = []byte(`{"amount":"9999"}`)
	if err := core.Service.DispatchEffect(t.Context(), sid, effID, tampered, proof); err == nil {
		t.Fatal("accepted tampered params_json")
	}
	swappedTarget := adapter
	swappedTarget.Command.Approver = "attacker"
	if err := core.Service.DispatchEffect(t.Context(), sid, effID, swappedTarget, proof); err == nil {
		t.Fatal("accepted swapped approver target")
	}

	// 4. 在途来源被撤回时，即便持有效 ApprovalProof 仍须在派发前复查被拒。
	_, err = core.Service.RevokeSource(t.Context(), service.RevokeSourceRequest{
		BusinessLine: "biz", EndUser: "user", Kind: "example.memory", ID: "mem-auth", MinValidEpoch: 3, Reason: "revoked",
	})
	executionMust(t, err)
	if err := core.Service.DispatchEffect(t.Context(), sid, effID, adapter, proof); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("expected policy.ErrDenied after midflight revocation, got %v", err)
	}

	// 5. 对全新高危效果验证正常批准派发 + (effect_id, jti) 防重放 + 过期拒绝。
	sid2, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	sub2, err := core.Service.Submit(t.Context(), sid2, model.TextBlocks("send $50"))
	executionMust(t, err)
	st1, err := core.Service.Load(t.Context(), sid2)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st1, &v2.Event{Payload: &v2.Event_ExecutionStarted{
		ExecutionStarted: &v2.ExecutionStarted{ExecId: sub2.ExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: st1.Seq},
	}}))
	intent2 := makeBoundIntent(t, "eff-high-2", v2.EffectKind_EFFECT_KIND_CAPABILITY, "transfer", transferVer, "bank", "acct-dst", map[string]any{"amount": "50"})
	prop2, err := core.Service.SubmitProposal(t.Context(), sid2, &v2.Proposal{
		ProposalId: "prop-high-2", ExecId: sub2.ExecID, ExecEpoch: 1, ExpectedStateRev: st1.Executions.Get(sub2.ExecID).StateRev, ConsumedSeq: st1.Seq,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
		Intents: []*v2.EffectIntent{intent2},
	}, nil)
	executionMust(t, err)
	eff2 := prop2.GetEffectIdsByIntent()["eff-high-2"]
	adapter2 := service.EffectDispatchAdapter{
		ID:      effect.CapabilityAdapterID,
		Command: effect.ApprovalInput{ParamsJSON: intent2.GetParamsJson(), Projection: intent2.GetSafetyProjection(), Approver: "user"},
		Dispatch: func(_ context.Context, row effect.Effect, cmd effect.ApprovalInput, gotProof effect.ApprovalProof) (*effect.Evidence, error) {
			vExec, err := core.Service.EffectApproval.VerifyExecution(t.Context(), jwksVerifier, gotProof.Token, cmd)
			if err != nil {
				return nil, err
			}
			if err := stores.Effects.ConsumeApproval(t.Context(), row.Key, vExec); err != nil {
				return nil, err
			}
			// 同一 (effect_id, jti) 重放消费必须被 ErrReplay 拒绝。
			if replayErr := stores.Effects.ConsumeApproval(t.Context(), row.Key, vExec); !errors.Is(replayErr, effect.ErrReplay) {
				return nil, fmt.Errorf("expected ErrReplay on second ConsumeApproval, got %w", replayErr)
			}
			return &effect.Evidence{
				Key: row.Key, AdapterID: row.AdapterID, Recipient: row.Recipient,
				ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch,
				ReceiverReceiptID: "high-2", Outcome: effect.Succeeded,
			}, nil
		},
	}
	proof2, err := core.Service.ApproveEffect(t.Context(), sid2, eff2, "user", adapter2.Command, effect.MaxApprovalTTL)
	executionMust(t, err)
	adapter2.Command.Approver = "user"
	executionMust(t, core.Service.DispatchEffect(t.Context(), sid2, eff2, adapter2, proof2))

	// 推进超过 MaxApprovalTTL 后 VerifyExecution 拒绝过期凭证。
	clk.Advance(effect.MaxApprovalTTL + time.Second)
	row2, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid2, EffectID: eff2})
	executionMust(t, err)
	cmd2 := adapter2.Command
	cmd2.ApprovalTarget = effect.ApprovalTarget{
		Key: row2.Key, Audience: effect.CapabilityAdapterID, Domain: "biz",
		CapabilityID: "transfer", CapabilityVersion: transferVer, Recipient: "bank", Resource: "acct-dst", Approver: "user",
		RevocationEpoch: row2.ApprovalRevocationEpoch,
	}
	if _, err := core.Service.EffectApproval.VerifyExecution(t.Context(), jwksVerifier, proof2.Token, cmd2); !errors.Is(err, auth.ErrApprovalExpired) {
		t.Fatalf("expected ErrApprovalExpired for expired ApprovalProof, got %v", err)
	}
}

func TestExecutionV2DeviceNodeDeadlineLateResultAndAdapterRoleSeparation(t *testing.T) {
	t.Run("node_deadline_and_hub_late_result", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		execCalls := 0
		executor := nodesdk.NewExecutor(nodesdk.NewMemLedger(), nodesdk.Capability{
			Spec: &v2.CapabilitySpec{Name: "camera_snap", Risk: v2.Risk_RISK_LOW},
			Handler: func(context.Context, string) ([]*v2.ContentBlock, error) {
				execCalls++
				return model.TextBlocks("snapped"), nil
			},
		})
		executor.Now = clk.Now

		// 1. Expired deadline on Invoke must not execute handler.
		expiredRes, err := executor.Execute(t.Context(), &v2.Invoke{
			CallId: "expired-1", Capability: "camera_snap", ArgumentsJson: `{}`,
			Deadline: timestamppb.New(clk.Now().Add(-time.Second)),
		})
		executionMust(t, err)
		if !expiredRes.GetIsError() || execCalls != 0 {
			t.Fatalf("expected deadline error without executing handler: res=%+v calls=%d", expiredRes, execCalls)
		}

		// 2. Hub.Result normal + late Inbox withdrawal -> LateNodeResult settles Effect!
		targets, err := target.NewRegistry(&target.Target{BusinessLine: "local",
			ID: "companion", Version: "1",
			Decider:      target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
			Capabilities: []string{"device:*"},
		})
		executionMust(t, err)
		stores := wiring.Memory(clk)
		core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), Security: wiring.SecurityOptions{NodeAuth: node.InsecureDevAuth{}}})
		_, err = core.Hub.Connect(t.Context(), &v2.Hello{
			NodeId: "phone-1", Label: "phone", BusinessLine: "local", EndUser: "local",
			Capabilities: []*v2.CapabilitySpec{{Name: "camera_snap", Risk: v2.Risk_RISK_LOW}},
		})
		executionMust(t, err)

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "local", EndUser: "local", TargetID: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("take photo"))
		executionMust(t, err)
		st0, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		executionMust(t, core.Store.Commit(t.Context(), st0, &v2.Event{Payload: &v2.Event_ExecutionStarted{
			ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: st0.Seq, CallBudget: &v2.ExecutionCallBudget{Version: 1, Limit: proto.Int64(1)}},
		}}))
		executionMust(t, stores.Budgets.InitBudget(t.Context(), "local", "local", sub.ExecID, sid, map[string]int64{"calls": 1}, clk.Now()))
		tgt, err := targets.Resolve(st0.Created.GetBusinessLine(), st0.Target.GetTargetId(), st0.Target.GetVersion())
		executionMust(t, err)
		caps, err := runtime.ExecutionCapabilities(t.Context(), core.Catalog, st0, tgt, core.Service.CurrentCapabilityScope)
		executionMust(t, err)
		var camVer string
		for _, cp := range caps {
			if cp.GetCapabilityId() == "phone__camera_snap" {
				camVer = cp.GetCapabilityVersion()
			}
		}
		if camVer == "" {
			t.Fatalf("missing phone__camera_snap capability in %+v", caps)
		}
		nodeIntent := makeBoundIntent(t, "eff-node", v2.EffectKind_EFFECT_KIND_CAPABILITY, "phone__camera_snap", camVer, "phone-1", "camera://rear", map[string]any{"res": "1080p"})
		prop, err := core.Service.SubmitProposal(t.Context(), sid, &v2.Proposal{
			ProposalId: "prop-node", ExecId: sub.ExecID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st0.Seq,
			Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
			Intents: []*v2.EffectIntent{nodeIntent},
		}, nil)
		executionMust(t, err)
		effID := prop.GetEffectIdsByIntent()["eff-node"]

		st1, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		handled, err := core.DispatchPendingEffect(t.Context(), st1, sub.ExecID)
		executionMust(t, err)
		if !handled {
			t.Fatal("expected Node effect to be dispatched")
		}
		pending, _, err := core.Hub.Inbox.Pending(t.Context(), "local", "phone-1")
		executionMust(t, err)
		if len(pending) != 1 || pending[0].GetCallId() != service.NodeEffectCallID(sid, effID) {
			t.Fatalf("unexpected node inbox pending: %+v", pending)
		}

		// 模拟 Inbox 已撤回并闭会话，端侧重传结果 via Hub.Result -> Hub.LateResults -> RecordEffectEvidence(AfterClose)。
		executionMust(t, core.Hub.Inbox.Remove(t.Context(), "local", "phone-1", pending[0].GetCallId()))
		executionMust(t, core.Service.Close(t.Context(), sid, "local", "closed_early"))

		res, err := executor.Execute(t.Context(), pending[0])
		executionMust(t, err)
		core.Service.Budgets = settlementOutage{stores.Budgets}
		if err := core.Hub.Result(t.Context(), "local", "phone-1", res); !errors.Is(err, errSettlement) {
			t.Fatalf("missing settlement outage: %v", err)
		}
		core.Service.Budgets = stores.Budgets

		row, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
		executionMust(t, err)
		if row.OutcomeKnowledge != effect.Succeeded || execCalls != 1 {
			t.Fatalf("expected late Hub.Result to settle effect Succeeded, row=%+v calls=%d", row, execCalls)
		}

		// 相同决定重传不改变知识，矛盾终态送人工核查。
		executionMust(t, core.Hub.Result(t.Context(), "local", "phone-1", res))
		b, err := stores.Budgets.GetBudget(t.Context(), "local", "local", sub.ExecID)
		executionMust(t, err)
		artifacts, err := core.Artifacts.List(t.Context(), sid)
		executionMust(t, err)
		if b.Consumed["calls"] != 1 || b.Reserved["calls"] != 0 || len(artifacts) != 1 {
			t.Fatalf("budget=%+v artifacts=%d", b, len(artifacts))
		}
		res.IsError = true
		res.OutcomeKnowledge = v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED.Enum()
		executionMust(t, core.Hub.Result(t.Context(), "local", "phone-1", res))
		row, err = stores.Effects.Get(t.Context(), row.Key)
		executionMust(t, err)
		if row.OutcomeKnowledge != effect.ConflictedReview {
			t.Fatal("contradictory device evidence was lost")
		}
		// 若会话已标记删除墓碑，LateNodeResult 必须被安全丢弃而不返回瞬时错误。
		executionMust(t, core.Service.Delete(t.Context(), sid, lifecycle.ReasonErasure, "del-late"))
		executionMust(t, core.Hub.Result(t.Context(), "local", "phone-1", res))
	})

	t.Run("split_adapter_worker_mcp_capability", func(t *testing.T) {
		clk := clock.NewFake(time.Now().Truncate(time.Second))
		const internalToken = "split-adapter-secret"
		const upstreamSecret = "upstream-oauth-secret"

		mcpBackend := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "crm", Version: "1"}, nil)
		mcpBackend.AddTool(&mcpsdk.Tool{Name: "lookup", InputSchema: json.RawMessage(`{"type":"object"}`), Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true}},
			func(_ context.Context, req *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
				if req.Params.Meta["yanshi/end_user"] != "u1" {
					return nil, errors.New("missing end_user metadata")
				}
				return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "customer-ok"}}}, nil
			})
		upstreamHandler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return mcpBackend }, &mcpsdk.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
		upstreamSrv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+upstreamSecret {
				t.Errorf("adapter failed to inject upstream secret")
			}
			upstreamHandler.ServeHTTP(w, r)
		}))
		upstreamClient := upstreamSrv.Client()

		connector := &mcpcap.Connector{HTTPClient: upstreamClient,
			Servers: []mcpcap.Server{{
				Name: "crm", BusinessLine: "biz", URL: upstreamSrv.URL, Timeout: 5 * time.Second,
				Headers: map[string]string{"Authorization": "Bearer " + upstreamSecret},
			}},
			Artifacts: &artifact.Service{Meta: artifact.NewMemMeta(), Blobs: artifact.NewMemBlobs(), IDs: ids.Random(), Clock: clk},
		}
		defer connector.Close()

		adapterSrv := httptest.NewTestServer(t, adaptermcp.Handler{Token: internalToken, Source: connector, RequireControlled: true})
		adapterClient := adapterSrv.Client()

		remoteMCP, err := adaptermcp.NewRemoteSource(adapterSrv.URL, internalToken, &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if strings.Contains(r.Header.Get("Authorization"), upstreamSecret) {
					t.Errorf("worker leaked upstream secret")
				}
				if r.URL.Path == "/v2/adapter/mcp/invoke" {
					t.Error("unexpected legacy invocation")
				}
				return adapterClient.Transport.RoundTrip(r)
			}),
		})
		executionMust(t, err)

		mcpTools, err := remoteMCP.Tools(t.Context(), "biz", []string{"crm/*"})
		executionMust(t, err)
		if len(mcpTools) != 1 || mcpTools[0].Spec.Name != "mcp_crm__lookup" {
			t.Fatalf("unexpected remoteMCP tools: %+v", mcpTools)
		}

		targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
			ID: "companion", Version: "1",
			Decider:      target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
			Capabilities: []string{"mcp:crm/*"},
		})
		executionMust(t, err)

		keys, err := auth.NewKernelKeyring(clk, 0)
		executionMust(t, err)
		executionMust(t, keys.GenerateKey(auth.PurposeExecutionProof, "biz", "biz-exec"))
		stores := wiring.Memory(clk)
		core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, MCP: remoteMCP, Blobs: artifact.NewMemBlobs(), Security: wiring.SecurityOptions{KernelKeys: keys}})
		connector.Controlled, err = mcpcap.NewLocalControlledConfig(keys.JWKS(), clk.Now, core.Service.CheckExecution)
		executionMust(t, err)

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "u1", TargetID: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("lookup crm"))
		executionMust(t, err)
		st0, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		executionMust(t, core.Store.Commit(t.Context(), st0, &v2.Event{Payload: &v2.Event_ExecutionStarted{
			ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: st0.Seq},
		}}))

		tgt, err := targets.Resolve(st0.Created.GetBusinessLine(), st0.Target.GetTargetId(), st0.Target.GetVersion())
		executionMust(t, err)
		caps, err := runtime.ExecutionCapabilities(t.Context(), core.Catalog, st0, tgt, core.Service.CurrentCapabilityScope)
		executionMust(t, err)
		var mcpVer string
		for _, cp := range caps {
			if cp.GetCapabilityId() == "mcp_crm__lookup" {
				mcpVer = cp.GetCapabilityVersion()
			}
		}
		if mcpVer == "" {
			t.Fatalf("missing mcp_crm__lookup capability in %+v", caps)
		}
		mcpIntent := makeBoundIntent(t, "eff-mcp", v2.EffectKind_EFFECT_KIND_CAPABILITY, "mcp_crm__lookup", mcpVer, "crm", "crm/lookup", map[string]any{"q": "u1"})
		prop, err := core.Service.SubmitProposal(t.Context(), sid, &v2.Proposal{
			ProposalId: "prop-mcp", ExecId: sub.ExecID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st0.Seq,
			Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
			Intents: []*v2.EffectIntent{mcpIntent},
		}, nil)
		executionMust(t, err)
		effID := prop.GetEffectIdsByIntent()["eff-mcp"]

		st1, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		handled, err := core.DispatchPendingEffect(t.Context(), st1, sub.ExecID)
		executionMust(t, err)
		if !handled {
			t.Fatal("expected split worker->adapter MCP dispatch to handle effect")
		}
		row, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
		executionMust(t, err)
		if row.OutcomeKnowledge != effect.Succeeded {
			t.Fatalf("expected MCP effect Succeeded via remote adapter, got %+v", row)
		}
	})
}

type approvalUser struct{}

func (approvalUser) Verify(string) (auth.Principal, error) {
	return auth.Principal{BusinessLine: "biz", EndUser: "user"}, nil
}

func TestPublicEffectApproval(t *testing.T) {
	for _, pg := range []bool{false, true} {
		for _, mode := range []string{"approve", "reject", "deadline", "late", "rollback", "lost_reply", "before_wake", "race", "retry", "expired", "expired_removed", "expired_revoked", "expired_blocked", "expired_retired", "closed_expiry", "undeclared", "wrong_target", "fraction", "blocked", "missing", "conflict", "unavailable"} {
			t.Run(fmt.Sprintf("pg=%v/%s", pg, mode), func(t *testing.T) {
				approve := mode != "reject"
				clk := clock.NewFake(time.Unix(1700000000, 0))
				keys, err := auth.NewKernelKeyring(clk, time.Hour)
				executionMust(t, err)
				executionMust(t, keys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval-1"))
				executionMust(t, keys.GenerateKey(auth.PurposeStepToken, "biz", "step-1"))

				targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
					ID: "companion", Version: "1",
					Decider:      target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
					Capabilities: []string{"transfer"},
				})
				executionMust(t, err)

				var dispatched atomic.Int32
				seen := map[string]int{}
				highRiskCap := capability.Func{
					S: capability.Spec{Name: "transfer", ApprovalParams: []string{"amount"}, ApprovalRecipient: "bank", Risk: v2.Risk_RISK_HIGH, Idempotent: mode == "retry"},
					Fn: func(_ context.Context, inv capability.Invocation) ([]*v2.ContentBlock, error) {
						seen[inv.CallID]++
						if dispatched.Add(1) == 1 && mode == "retry" {
							return nil, context.DeadlineExceeded
						}
						return model.TextBlocks("transferred"), nil
					},
				}

				if mode == "undeclared" {
					highRiskCap.S.ApprovalParams = nil
				}
				stores := wiring.Memory(clk)
				if pg {
					pool, n := pgtest.FreshDatabase(t)
					stores = pgwiring.Postgres(pool, n, clk)
				}
				core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), Local: []capability.Capability{highRiskCap}, Security: wiring.SecurityOptions{KernelKeys: keys}})

				sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
				executionMust(t, err)
				sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("send $100"))
				executionMust(t, err)
				st0, err := core.Service.Load(t.Context(), sid)
				executionMust(t, err)
				executionMust(t, core.Store.Commit(t.Context(), st0, &v2.Event{Payload: &v2.Event_ExecutionStarted{
					ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: st0.Seq},
				}}))

				tgt, err := targets.Resolve(st0.Created.GetBusinessLine(), st0.Target.GetTargetId(), st0.Target.GetVersion())
				executionMust(t, err)
				caps, err := runtime.ExecutionCapabilities(t.Context(), core.Catalog, st0, tgt, core.Service.CurrentCapabilityScope)
				executionMust(t, err)
				var transferVer string
				for _, cp := range caps {
					if cp.GetCapabilityId() == "transfer" {
						transferVer = cp.GetCapabilityVersion()
					}
				}
				if transferVer == "" {
					t.Fatalf("missing transfer capability in %+v", caps)
				}
				intent := makeBoundIntent(t, "eff-high", v2.EffectKind_EFFECT_KIND_CAPABILITY, "transfer", transferVer, "bank", "acct-dst", map[string]any{"amount": "100"})
				switch mode {
				case "wrong_target":
					intent.Recipient = "other"
					intent.SafetyProjection.Recipient = "other"
				case "missing":
					intent = makeBoundIntent(t, "eff-high", intent.Kind, "transfer", transferVer, "bank", "acct-dst", map[string]string{"memo": "100"})
				case "conflict":
					intent = makeBoundIntent(t, "eff-high", intent.Kind, "transfer", transferVer, "bank", "acct-dst", map[string]string{"amount": "100", "recipient": "other"})
				case "blocked", "unavailable":
					core.Service.Moderator = funcModerator(func(_ context.Context, r moderation.Request) (moderation.Verdict, error) {
						if r.Stage != moderation.Output || !strings.Contains(r.Text, "100") {
							t.Fatal("missing public field")
						}
						if mode == "unavailable" {
							return moderation.Verdict{}, context.DeadlineExceeded
						}
						return moderation.Verdict{Block: true}, nil
					})
				}
				intent.SourceDependencies = []*v2.SourceVersion{{SourceKind: "example.memory", SourceId: "mem-auth", SourceEpoch: 2}}
				prop, err := core.Service.SubmitProposal(t.Context(), sid, &v2.Proposal{
					ProposalId: "prop-high", ExecId: sub.ExecID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st0.Seq,
					Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
					Intents: []*v2.EffectIntent{intent},
				}, nil)
				switch mode {
				case "undeclared", "wrong_target", "missing", "conflict", "blocked", "unavailable":
					after, loadErr := core.Service.Load(t.Context(), sid)
					executionMust(t, loadErr)
					if err == nil || mode == "blocked" && !errors.Is(err, moderation.ErrRejected) || mode == "unavailable" && !errors.Is(err, moderation.ErrUnavailable) ||
						after.EffectStates.Len() != 0 || after.Executions.Get(sub.ExecID).StateRev != 0 || dispatched.Load() != 0 {
						t.Fatalf("unsafe proposal: err=%v effects=%d", err, after.EffectStates.Len())
					}
					return
				}
				executionMust(t, err)
				effID := prop.GetEffectIdsByIntent()["eff-high"]

				api := (&httpapi.Server{Service: core.Service, Auth: approvalUser{}}).Handler()
				request := func(method, path, body string) *httptest.ResponseRecorder {
					w := httptest.NewRecorder()
					r := httptest.NewRequest(method, "/v2/sessions/"+sid+path, strings.NewReader(body))
					r.Header.Set("Authorization", "Bearer test")
					r.Header.Set("Content-Type", "application/json")
					api.ServeHTTP(w, r)
					return w
				}
				before := request("GET", "", "")
				if mode == "fraction" {
					clk.Advance(time.Hour - time.Millisecond)
					if request("POST", "/approvals/"+effID, `{"approve":true}`).Code != 409 {
						t.Fatal("sub-second approval extended or failed internally")
					}
					clk.Advance(time.Millisecond)
					executionMust(t, core.Service.ExpireEffectApproval(t.Context(), sid, effID))
					return
				}
				if mode == "deadline" || mode == "late" {
					st, err := core.Service.Load(t.Context(), sid)
					executionMust(t, err)
					deadline := st.EffectStates.Get(effID).Approval.Deadline.AsTime()
					clk.Advance(deadline.Sub(clk.Now()) - time.Microsecond)
					handled, err := core.DispatchPendingEffect(t.Context(), st, sub.ExecID)
					executionMust(t, err)
					if handled {
						t.Fatal("premature timeout")
					}
					clk.Advance(time.Microsecond)
					if mode == "late" {
						clk.Advance(time.Hour)
					}
					handled, err = core.DispatchPendingEffect(t.Context(), st, sub.ExecID)
					executionMust(t, err)
					if !handled {
						t.Fatal("expired effect still pending")
					}
					if request("POST", "/approvals/"+effID, `{"approve":true}`).Code != 409 {
						t.Fatal("late approval")
					}
					st, err = core.Service.Load(t.Context(), sid)
					executionMust(t, err)
					if ready, _ := st.Executions.Get(sub.ExecID).ReadyToResume(st, clk.Now()); !ready || dispatched.Load() != 0 || st.EffectStates.Get(effID).Decision.GetBy() != "timeout" {
						t.Fatal("timeout did not unblock execution")
					}
					return
				}
				if mode == "race" {
					var wg sync.WaitGroup
					for _, op := range []func() error{
						func() error { return core.Service.Decide(t.Context(), sid, effID, true, "end_user:user") },
						func() error { return core.Service.Decide(t.Context(), sid, effID, false, "end_user:user") },
						func() error { return core.Service.CancelEffect(t.Context(), sid, effID) },
						func() error { return core.Service.ExpireEffectApproval(t.Context(), sid, effID) },
					} {
						wg.Go(func() {
							if e := op(); e != nil && !errors.Is(e, service.ErrConflict) {
								t.Errorf("race: %v", e)
							}
						})
					}
					wg.Wait()
					st, err := core.Service.Load(t.Context(), sid)
					executionMust(t, err)
					if tr := st.EffectStates.Get(effID); tr.Approval != nil || tr.OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED || tr.Decision.GetBy() == "timeout" || dispatched.Load() != 0 {
						t.Fatal("inconsistent race result")
					}
					return
				}
				if mode == "rollback" || mode == "lost_reply" || mode == "before_wake" {
					tx := core.Service.ExecutionTransaction
					crash := errors.New("crash")
					core.Service.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
						err := tx(ctx, scope, func(ctx context.Context, stores service.ExecutionStores) error {
							if mode == "before_wake" {
								copyStore := *stores.Store
								copyStore.Waking = crashApprovalWake{}
								stores.Store = &copyStore
							}
							if err := fn(ctx, stores); err != nil {
								return err
							}
							if mode == "rollback" {
								return crash
							}
							return nil
						})
						if err != nil {
							return err
						}
						return crash
					}
					if request("POST", "/approvals/"+effID, `{"approve":true}`).Code < 500 {
						t.Fatal("fault missing")
					}
					core.Service.ExecutionTransaction = tx
					if strings.Contains(request("GET", "", "").Body.String(), effID) != (mode != "lost_reply") {
						t.Fatal("non-atomic decision")
					}
				}

				ch := channel.Handler{Service: core.Service}
				decide := func(allow bool) *v2.ClientError {
					return ch.Request(t.Context(), channel.Identity{BusinessLine: "biz", EndUser: "user", DeviceID: "phone"}, &v2.ClientRequest{Op: &v2.ClientRequest_Decide{Decide: &v2.DecideApproval{SessionId: sid, EffectId: effID, Approve: allow}}}).Error
				}
				if mode == "expired_blocked" {
					clk.Advance(500 * time.Millisecond)
				}
				if pg {
					if e := decide(approve); e != nil {
						t.Fatal(e)
					}
				}
				for range 2 {
					w := request("POST", "/approvals/"+effID, fmt.Sprintf(`{"approve":%v,"by":"spoof"}`, approve))
					if w.Code != 204 {
						t.Fatalf("decision %d %s", w.Code, w.Body)
					}
				}
				if e := decide(approve); e != nil {
					t.Fatal(e)
				}
				if e := decide(!approve); e == nil {
					t.Fatal("accepted conflicting decision")
				}
				if !strings.Contains(before.Body.String(), effID) || !strings.Contains(before.Body.String(), "acct-dst") || strings.Contains(request("GET", "", "").Body.String(), effID) {
					t.Fatal("pending approval did not converge")
				}
				st, err := core.Service.Load(t.Context(), sid)
				executionMust(t, err)
				if mode == "closed_expiry" {
					executionMust(t, core.Service.Close(t.Context(), sid, "user", "done"))
					closed, err := core.Service.Load(t.Context(), sid)
					executionMust(t, err)
					clk.Advance(effect.MaxApprovalTTL)
					key := effect.Key{SessionID: sid, EffectID: effID}
					if err := core.Service.CancelExpiredApproval(t.Context(), key); !errors.Is(err, service.ErrConflict) {
						t.Fatalf("expiry after close: %v", err)
					}
					after, err := core.Service.Load(t.Context(), sid)
					executionMust(t, err)
					row, err := stores.Effects.Get(t.Context(), key)
					executionMust(t, err)
					if after.Closed == nil || after.Seq != closed.Seq || row.DeliveryNo != 0 || dispatched.Load() != 0 {
						t.Fatal("expiry changed closed session or dispatched")
					}
					return
				}
				if mode == "expired" || strings.HasPrefix(mode, "expired_") {
					if mode == "expired_removed" {
						core.Catalog.Local = capability.NewRegistry()
					}
					if mode == "expired_revoked" {
						core.Service.Policy.Hooks = append(core.Service.Policy.Hooks, failingRiskHook(policy.ErrWithdrawn))
					}
					if mode == "expired_blocked" {
						core.Service.EffectApproval.CheckContent = func(context.Context, *v2.SafetyProjection) error { return moderation.ErrRejected }
					}
					if mode == "expired_retired" {
						executionMust(t, keys.RetireKey(auth.PurposeApprovalProof, "biz", "approval-1"))
						key := effect.Key{SessionID: sid, EffectID: effID}
						if err := core.Service.CancelExpiredApproval(t.Context(), key); !errors.Is(err, auth.ErrInvalidKernelToken) {
							t.Fatalf("missing key proved premature expiry: %v", err)
						}
						row, err := stores.Effects.Get(t.Context(), key)
						executionMust(t, err)
						if row.CancelDisposition != effect.CancelNone || row.DeliveryNo != 0 {
							t.Fatal("missing verifier changed pending delivery")
						}
					}
					if mode == "expired_blocked" {
						// 整秒签发的凭证已过期，账本最长有效期上界还剩半秒。
						clk.Advance(effect.MaxApprovalTTL - 500*time.Millisecond)
					} else {
						clk.Advance(effect.MaxApprovalTTL + time.Second)
					}
					for range 2 {
						_, err = core.DispatchPendingEffect(t.Context(), st, sub.ExecID)
						executionMust(t, err)
					}
					row, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
					executionMust(t, err)
					after, err := core.Service.Load(t.Context(), sid)
					executionMust(t, err)
					tr := after.EffectStates.Get(effID)
					ready, _ := after.Executions.Get(sub.ExecID).ReadyToResume(after, clk.Now())
					if !ready || after.Seq != st.Seq+1 || !tr.Decision.GetApproved() || tr.Approval != nil ||
						tr.CancelDisposition != v2.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH ||
						row.CancelDisposition != effect.CancelledBeforeDispatch || row.OutcomeKnowledge != effect.FailedConfirmed ||
						row.ApprovalProofToken != "" || row.DeliveryNo != 0 || dispatched.Load() != 0 {
						t.Fatalf("ready=%t cancelled=%s outcome=%s deliveries=%d", ready, row.CancelDisposition, row.OutcomeKnowledge, row.DeliveryNo)
					}
					return
				}
				_, err = core.DispatchPendingEffect(t.Context(), st, sub.ExecID)
				if mode == "retry" {
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("first dispatch: %v", err)
					}
					key := effect.Key{SessionID: sid, EffectID: effID}
					row, err := stores.Effects.Get(t.Context(), key)
					executionMust(t, err)
					clk.Advance(row.NextReconcileAt.Sub(clk.Now()))
					executionMust(t, core.Reconciler(nil).Step(t.Context(), 1))
					row, err = stores.Effects.Get(t.Context(), key)
					executionMust(t, err)
					if len(seen) != 1 || seen[effID] != 2 || row.OutcomeKnowledge != effect.Succeeded {
						t.Fatalf("deliveries=%d received=%d outcome=%s", row.DeliveryNo, dispatched.Load(), row.OutcomeKnowledge)
					}
					return
				}
				executionMust(t, err)
				row, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
				executionMust(t, err)
				if approve && (row.ApprovalApprover != "end_user:user" || dispatched.Load() != 1) || !approve && (dispatched.Load() != 0 || row.CancelDisposition != effect.CancelledBeforeDispatch) {
					t.Fatal("wrong approval result")
				}
			})
		}
	}
}

type crashApprovalWake struct{}

func (crashApprovalWake) AppendAndEnqueue(context.Context, lifecycle.Scope, uint64, workqueue.Wake, []outbox.Envelope, ...*v2.Event) (uint64, error) {
	return 0, errors.New("crash before wake")
}
