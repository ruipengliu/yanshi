package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/extloop"
	"yanshi/internal/ids"
	"yanshi/internal/jcs"
	"yanshi/internal/mcpcap"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/node"
	"yanshi/internal/outbox"
	"yanshi/internal/policy"
	"yanshi/internal/revocation"
	"yanshi/internal/runtime"
	"yanshi/internal/sandbox"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

func TestExecutionV2CodexP1OutputAndDebounceHardening(t *testing.T) {
	t.Run("p1_1_output_blocks_unprojected_params_payload", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		loops := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.p1-1.test",
		}}, &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
				params, _ := json.Marshal(map[string]any{"text": "safe", "hidden": "[moderation-test]"})
				h, _ := jcs.ParamsSHA256(params)
				return &v1.Proposal{
					ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
					ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
					Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
					Intents: []*v1.EffectIntent{{
						IntentId: "out", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, CapabilityId: "output", CapabilityVersion: "v1",
						Recipient: "user", Resource: "output://user/1", ParamsJson: params,
						SafetyProjection: &v1.SafetyProjection{Recipient: "user", PayloadSha256: h, Texts: []string{"safe"}},
					}},
				}, nil
			}).ServeHTTP(rec, r)
			return rec.Result(), nil
		})})

		stores := app.Memory(clk)
		core := app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops, Moderator: moderation.Mock{},
		})
		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi"))
		executionMust(t, err)
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			return st.Run(sub.RunID).Status == session.RunFailed
		})
		events, err := stores.Log.Read(t.Context(), sid, 0, 100)
		executionMust(t, err)
		var blockedReason string
		for _, ev := range events {
			if ev.GetOutputDelivered() != nil {
				t.Fatalf("unprojected output must not be delivered: %v", ev)
			}
			if b := ev.GetOutputBlocked(); b != nil {
				blockedReason = b.GetReason()
			}
		}
		if blockedReason != "invalid_safety_projection" {
			t.Fatalf("expected invalid_safety_projection, got %q", blockedReason)
		}
	})

	t.Run("p1_2_output_rechecks_revocation_after_moderation", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)
		stores := app.Memory(clk)
		var core *app.Core
		mod := funcModerator(func(ctx context.Context, req moderation.Request) (moderation.Verdict, error) {
			if req.Stage == moderation.Output {
				// 仅在 OUTPUT 审核窗口期撤回所依赖来源，验证审核通过后的二次披露检查拦截交付。
				_, err := core.Service.RevokeSource(ctx, service.RevokeSourceRequest{
					BusinessLine: "biz", EndUser: "user", Kind: "starnook.note", ID: "n1", MinValidEpoch: 2, Reason: "revoked_midflight",
				})
				executionMust(t, err)
			}
			return moderation.Verdict{Block: false}, nil
		})
		loops := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.p1-2.test",
		}}, &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
				out := makeOutputIntent(t, "out", "user", "hello")
				out.SourceDependencies = []*v1.SourceVersion{{SourceKind: "starnook.note", SourceId: "n1", SourceEpoch: 1}}
				return &v1.Proposal{
					ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
					ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
					Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
					Intents: []*v1.EffectIntent{out},
				}, nil
			}).ServeHTTP(rec, r)
			return rec.Result(), nil
		})})
		core = app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops, Moderator: mod,
			Revocations: revocation.Checker{Store: stores.Revocations},
		})
		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi"))
		executionMust(t, err)
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			return st.Run(sub.RunID).Status == session.RunFailed
		})
		events, err := stores.Log.Read(t.Context(), sid, 0, 100)
		executionMust(t, err)
		var sawBlocked string
		for _, ev := range events {
			if ev.GetOutputDelivered() != nil {
				t.Fatalf("revoked output was delivered")
			}
			if b := ev.GetOutputBlocked(); b != nil {
				sawBlocked = b.GetReason()
			}
		}
		if sawBlocked != "source_revoked" {
			t.Fatalf("expected source_revoked, got %q", sawBlocked)
		}
	})

	t.Run("p1_3_debounce_rechecks_disclosure_before_decide", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)
		stores := app.Memory(clk)
		var core *app.Core
		var decideCount, hookCalls atomic.Int32
		var sid, runID string
		handler := v2DecideMux(func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			if decideCount.Add(1) == 1 {
				// 第 1 次 Decide 提交前注入插话触发 barrier 冲突并进入 debounce。
				st, loadErr := core.Service.Load(ctx, sid)
				executionMust(t, loadErr)
				executionMust(t, core.Store.Commit(ctx, st, &v1.Event{
					Envelope: &v1.EventEnvelope{BusinessLine: "biz", EndUser: "user", Provenance: v1.Provenance_PROVENANCE_USER_DIRECT},
					Payload:  &v1.Event_Steered{Steered: &v1.Steered{RunId: runID, Input: model.TextBlocks("steer")}},
				}))
			}
			return &v1.Proposal{
				ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			}, nil
		})
		loops := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.p1-3.test",
			Debounce: time.Millisecond,
		}}, &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, r)
			return rec.Result(), nil
		})})
		core = app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
			DisclosureHooks: []policy.RiskHook{
				riskHookFunc(func(_ context.Context, req policy.DisclosureRequest, cur policy.DisclosureDecision) (policy.DisclosureDecision, error) {
					// 第 1 次为首步 pre-decide，第 2 次为防抖前 pre-decide，第 3 次为防抖窗结束后的二次复查：此时拒绝外部披露。
					if req.Exit == policy.ExitExternalLoop && hookCalls.Add(1) >= 3 {
						return policy.DisclosureDecision{Decision: policy.Deny}, policy.ErrDenied
					}
					return cur, nil
				}),
			},
		})
		sid, err = core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi"))
		executionMust(t, err)
		runID = sub.RunID

		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			stNow, _ := core.Service.Load(t.Context(), sid)
			return stNow.Run(runID).Status == session.RunFailed
		})
		if decideCount.Load() != 1 || hookCalls.Load() < 3 {
			t.Fatalf("expected post-debounce disclosure denial on 3rd check to block 2nd Decide, decide=%d hooks=%d", decideCount.Load(), hookCalls.Load())
		}
	})
}

func TestExecutionV2CodexP1CapabilitiesDelegationAndSandbox(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	agents, err := agentdef.NewRegistry(
		&agentdef.Def{
			Name: "parent", Version: "1", Loop: &agentdef.LoopRef{Server: "main"},
			Capabilities: []string{"safe_cap", "sandbox:*"},
			Delegation:   agentdef.DelegationConfig{MaxDepth: 1, MaxFanout: 1},
			Context:      agentdef.Context{Scope: agentdef.ScopeRun},
		},
		&agentdef.Def{
			Name: "depth2", Version: "1", Loop: &agentdef.LoopRef{Server: "main"},
			Capabilities: []string{"safe_cap", "extra_cap"},
			Delegation:   agentdef.DelegationConfig{MaxDepth: 2, MaxFanout: 1},
			Context:      agentdef.Context{Scope: agentdef.ScopeRun},
		},
	)
	executionMust(t, err)

	localSafe := capability.Func{S: capability.Spec{Name: "safe_cap", ReadOnly: true}, Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
		return model.TextBlocks("ok"), nil
	}}
	localExtra := capability.Func{S: capability.Spec{Name: "extra_cap", ReadOnly: true}, Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
		return model.TextBlocks("extra"), nil
	}}
	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
		SandboxTools: true, Local: []capability.Capability{localSafe, localExtra},
	})
	// 注入 sandbox 工具确认 ExecutionCapabilities 暴露沙箱能力，且 ResolveEffect 仅接受绑定当前 Session 沙箱节点 ID 的意图。
	core.Catalog.Sandbox = &capability.SandboxTools{Specs: sandbox.Specs(), NodeID: sandbox.NodeID}

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "parent"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("go"))
	executionMust(t, err)
	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.RunID, BizVersion: "1", ExecEpoch: 1, RunId: sub.RunID, StartSeq: st.Seq},
	}}))

	def, err := agents.Get(st.Agent)
	executionMust(t, err)
	caps, err := runtime.ExecutionCapabilities(t.Context(), core.Catalog, agents, st, def.View(), core.Service.CurrentCapabilityScope)
	executionMust(t, err)
	var safeVer, sbxCap, sbxVer string
	for _, cp := range caps {
		if strings.HasPrefix(cp.GetCapabilityId(), "sandbox__") && sbxCap == "" {
			sbxCap, sbxVer = cp.GetCapabilityId(), cp.GetCapabilityVersion()
		}
		if cp.GetCapabilityId() == "safe_cap" {
			safeVer = cp.GetCapabilityVersion()
		}
	}
	if safeVer == "" {
		t.Fatalf("missing safe_cap from ExecutionCapabilities")
	}
	if sbxCap == "" || sbxVer == "" {
		t.Fatalf("missing sandbox capability from v2 ExecutionCapabilities")
	}

	// 错误的 recipient（非本 Session 的 sbx_<sid>）须 fail-closed 拒绝。
	badSandboxIntent := makeBoundIntent(t, "sbx-bad", v1.EffectKind_EFFECT_KIND_CAPABILITY, sbxCap, sbxVer, "sandbox", "sbx://1", map[string]any{"code": "print(1)"})
	if _, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
		ProposalId: "p-sbx-bad", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{badSandboxIntent},
	}, nil); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("expected sandbox proposal with wrong recipient to fail closed with ErrInvalid, got %v", err)
	}

	// 绑定到本 Session 沙箱节点 ID 的意图应通过 ResolveEffect 并以 SandboxAdapterID 派发至 SandboxQueue + Inbox，Close 时撤回。
	sbxNodeID := sandbox.NodeID(sid)
	sbxIntent := makeBoundIntent(t, "sbx-ok", v1.EffectKind_EFFECT_KIND_CAPABILITY, sbxCap, sbxVer, sbxNodeID, sbxNodeID, map[string]any{"code": "print(1)"})
	sbxResp, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
		ProposalId: "p-sbx-ok", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{sbxIntent},
	}, nil)
	executionMust(t, err)
	sbxEffID := sbxResp.GetEffectIdsByIntent()["sbx-ok"]
	if sbxEffID == "" {
		t.Fatalf("missing sandbox effect id: %+v", sbxResp)
	}
	st, err = core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	handled, err := core.DispatchPendingEffect(t.Context(), st, sub.RunID, sub.RunID, 1)
	executionMust(t, err)
	if !handled {
		t.Fatalf("expected sandbox effect to be dispatched")
	}
	pending, _, err := stores.Inbox.Pending(t.Context(), "user", sbxNodeID)
	executionMust(t, err)
	if len(pending) != 1 || pending[0].GetCallId() != service.NodeEffectCallID(sid, sbxEffID) {
		t.Fatalf("expected sandbox inbox item for effect %s, got %+v", sbxEffID, pending)
	}
	executionMust(t, core.Service.Close(t.Context(), sid, "end_user:user", "done"))
	afterPending, _, err := stores.Inbox.Pending(t.Context(), "user", sbxNodeID)
	executionMust(t, err)
	if len(afterPending) != 0 {
		t.Fatalf("expected Close/afterClose to withdraw dispatched v2 sandbox effect from inbox, got %+v", afterPending)
	}

	// 新建一个干净 Session 继续校验 badVer 与 MaxDepth=1。
	sid, err = core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "parent"})
	executionMust(t, err)
	sub, err = core.Service.Submit(t.Context(), sid, model.TextBlocks("go-bounds"))
	executionMust(t, err)
	st, err = core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.RunID, BizVersion: "1", ExecEpoch: 1, RunId: sub.RunID, StartSeq: st.Seq},
	}}))

	badVer := makeBoundIntent(t, "bad-ver", v1.EffectKind_EFFECT_KIND_CAPABILITY, "safe_cap", "legacy:wrong", "local", "safe_cap", map[string]any{})
	if _, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
		ProposalId: "p-ver", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{badVer},
	}, nil); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("expected mismatched capability_version to fail closed, got %v", err)
	}

	// MaxDepth=1 时禁止再发起 CHILD_EXECUTION。
	childIntent := makeBoundIntent(t, "ch-1", v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION, "child_execution", "v1", "depth2", "task-1", map[string]any{"agent": "depth2", "task": "sub"})
	if _, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
		ProposalId: "p-depth", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{childIntent},
	}, nil); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("expected CHILD_EXECUTION exceeding MaxDepth=1 to be rejected, got %v", err)
	}

	// 对深度与扇出测试 MaxFanout=1 且检验祖先交集。
	sid2, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "depth2"})
	executionMust(t, err)
	sub2, err := core.Service.Submit(t.Context(), sid2, model.TextBlocks("go2"))
	executionMust(t, err)
	st2, err := core.Service.Load(t.Context(), sid2)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st2, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: sub2.RunID, BizVersion: "1", ExecEpoch: 1, RunId: sub2.RunID, StartSeq: st2.Seq},
	}}))
	c1 := makeBoundIntent(t, "c1", v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION, "child_execution", "v1", "parent", "t1", map[string]any{"agent": "parent", "task": "t1"})
	c2 := makeBoundIntent(t, "c2", v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION, "child_execution", "v1", "parent", "t2", map[string]any{"agent": "parent", "task": "t2"})
	if _, err := core.Service.SubmitProposal(t.Context(), sid2, &v1.Proposal{
		ProposalId: "p-c1", ExecId: sub2.RunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st2.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE},
		Intents: []*v1.EffectIntent{c1},
	}, nil); err != nil {
		t.Fatalf("expected first child within MaxFanout=1 to succeed: %v", err)
	}
	st2After, err := core.Service.Load(t.Context(), sid2)
	executionMust(t, err)
	if _, err := core.Service.SubmitProposal(t.Context(), sid2, &v1.Proposal{
		ProposalId: "p-c2", ExecId: sub2.RunID, ExecEpoch: 1, ExpectedStateRev: 1, ConsumedSeq: st2After.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{c2},
	}, nil); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("expected second child exceeding MaxFanout=1 to fail, got %v", err)
	}
}

func TestExecutionV2CodexP1RunFencingApprovalAndCancelTarget(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	keys, err := auth.NewKernelKeyring(clk, time.Hour)
	executionMust(t, err)
	executionMust(t, keys.GenerateKey(auth.PurposeApprovalProof, "biz", "k1"))
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Capabilities: []string{"high_cap"},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
	})
	executionMust(t, err)

	var highCalls atomic.Int32
	highCap := capability.Func{
		S: capability.Spec{Name: "high_cap", ApprovalParams: []string{"x"}, ApprovalRecipient: "local", Risk: v1.Risk_RISK_HIGH},
		Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
			highCalls.Add(1)
			return model.TextBlocks("approved-and-ran"), nil
		},
	}
	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{
		Clock: clk, IDs: ids.Sequential, KernelKeys: keys, Agents: agents,
		Blobs: artifact.NewMemBlobs(), Local: []capability.Capability{highCap},
	})

	// 通过 ApproveEffect 签发并持久化凭证后，DispatchPendingEffect 能真正完成派发并携带证明。
	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("do high"))
	executionMust(t, err)
	st0, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st0, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.RunID, BizVersion: "1", ExecEpoch: 1, RunId: sub.RunID, StartSeq: st0.Seq},
	}}))
	def, err := agents.Get(st0.Agent)
	executionMust(t, err)
	caps, err := runtime.ExecutionCapabilities(t.Context(), core.Catalog, agents, st0, def.View(), core.Service.CurrentCapabilityScope)
	executionMust(t, err)
	highVer := caps[0].GetCapabilityVersion()

	highIntent := makeBoundIntent(t, "eff-high", v1.EffectKind_EFFECT_KIND_CAPABILITY, "high_cap", highVer, "local", "res://1", map[string]any{"x": 1})
	prop, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
		ProposalId: "p-high", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st0.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{highIntent},
	}, nil)
	executionMust(t, err)
	effID := prop.GetEffectIdsByIntent()["eff-high"]

	_, err = core.Service.ApproveEffect(t.Context(), sid, effID, "user", effect.ApprovalInput{
		ParamsJSON: highIntent.GetParamsJson(), Projection: highIntent.GetSafetyProjection(),
	}, effect.MaxApprovalTTL)
	executionMust(t, err)

	stApproved, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	handled, err := core.DispatchPendingEffect(t.Context(), stApproved, sub.RunID, sub.RunID, 1)
	executionMust(t, err)
	if !handled || highCalls.Load() != 1 {
		t.Fatalf("expected DispatchPendingEffect to dispatch approved effect, handled=%v calls=%d", handled, highCalls.Load())
	}

	// Run 被打断后，OpenInteraction / DispatchEffect / BuildDecideRequest / SubmitProposal 均必须返回 ErrConflict。
	sidInt, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	subInt, err := core.Service.Submit(t.Context(), sidInt, model.TextBlocks("interrupt"))
	executionMust(t, err)
	stInt0, err := core.Service.Load(t.Context(), sidInt)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), stInt0, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: subInt.RunID, BizVersion: "1", ExecEpoch: 1, RunId: subInt.RunID, StartSeq: stInt0.Seq},
	}}))
	interIntent := makeBoundIntent(t, "eff-int", v1.EffectKind_EFFECT_KIND_INTERACTION, "", "", "user", "confirm://1", map[string]any{"kind": "confirm", "version": 1})
	pInt, err := core.Service.SubmitProposal(t.Context(), sidInt, &v1.Proposal{
		ProposalId: "p-int", ExecId: subInt.RunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: stInt0.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE},
		Intents: []*v1.EffectIntent{interIntent},
	}, nil)
	executionMust(t, err)
	effInt := pInt.GetEffectIdsByIntent()["eff-int"]

	// target_effect_id 与 params_json 不一致时拒绝，持久化后再派发取消时能重建 TargetEffectID。
	badCancel := makeBoundIntent(t, "cancel-bad", v1.EffectKind_EFFECT_KIND_CANCEL, "cancel", "v1", "user", "cancel://1", map[string]any{"target_effect_id": "other-eff"})
	badCancel.TargetEffectId = effInt
	stInt1, err := core.Service.Load(t.Context(), sidInt)
	executionMust(t, err)
	if _, err := core.Service.SubmitProposal(t.Context(), sidInt, &v1.Proposal{
		ProposalId: "p-cancel-bad", ExecId: subInt.RunID, ExecEpoch: 1, ExpectedStateRev: 1, ConsumedSeq: stInt1.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{badCancel},
	}, nil); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("expected mismatched cancel target_effect_id to be rejected, got %v", err)
	}

	// 中断 Run 后，任何并发的 DispatchInteractionEffect 必须被围栏拦截。
	executionMust(t, core.Service.Interrupt(t.Context(), sidInt, subInt.RunID))
	if err := core.Service.DispatchInteractionEffect(t.Context(), sidInt, effInt); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("expected interrupted run to block DispatchInteractionEffect with ErrConflict, got %v", err)
	}
}

func TestExecutionV2CodexP1ResultArtifactsAsyncDeadlineUnknownMCP(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1", Loop: &agentdef.LoopRef{Server: "main"},
		Capabilities: []string{"echo_cap", "mcp:crm/*", "device:*"},
		Context:      agentdef.Context{Scope: agentdef.ScopeRun},
	})
	executionMust(t, err)

	// 非只读 MCP 写入传输故障不记为 FailedConfirmed，而 MCP IsError 记为 FailedConfirmed。
	var mcpMode atomic.Int32 // 1 = tool IsError, 2 = ok, 3 = closed server transport err
	mcpFalse := false
	mcpSrv := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "crm", Version: "1"}, nil)
	mcpSrv.AddTool(&mcpsdk.Tool{Name: "write_item", InputSchema: json.RawMessage(`{"type":"object"}`), Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: &mcpFalse}},
		func(_ context.Context, _ *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
			if mcpMode.Load() == 1 {
				return &mcpsdk.CallToolResult{IsError: true, Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "mcp-tool-rejected"}}}, nil
			}
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "mcp-write-ok"}}}, nil
		})
	mcpHandler := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return mcpSrv }, &mcpsdk.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	httpSrv := httptest.NewServer(mcpHandler)
	defer httpSrv.Close()
	srvCfg := mcpcap.Server{Name: "crm", BusinessLine: "biz", URL: httpSrv.URL, Timeout: 5 * time.Second}
	srvCfg.Tools.Allow = []string{"*"}
	srvCfg.Tools.NoApproval = []string{"write_item"}
	connector := &mcpcap.Connector{
		Servers: []mcpcap.Server{srvCfg},
	}
	defer connector.Close()

	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
		NodeAuth: node.InsecureDevAuth{}, MCP: connector,
		Local: []capability.Capability{
			capability.Func{
				S: capability.Spec{Name: "echo_cap", ReadOnly: true},
				Fn: func(_ context.Context, inv capability.Invocation) ([]*v1.ContentBlock, error) {
					return model.TextBlocks("cap-result-payload"), nil
				},
			},
		},
	})
	_, err = core.Hub.Connect(t.Context(), &v1.Hello{
		NodeId: "phone-1", Label: "phone", BusinessLine: "biz", EndUser: "user",
		Capabilities: []*v1.CapabilitySpec{{Name: "ping", Risk: v1.Risk_RISK_LOW}},
	})
	executionMust(t, err)

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("test results"))
	executionMust(t, err)
	st0, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st0, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.RunID, BizVersion: "1", ExecEpoch: 1, RunId: sub.RunID, StartSeq: st0.Seq},
	}}))

	def, err := agents.Get(st0.Agent)
	executionMust(t, err)
	caps, err := runtime.ExecutionCapabilities(t.Context(), core.Catalog, agents, st0, def.View(), core.Service.CurrentCapabilityScope)
	executionMust(t, err)
	vers := map[string]string{}
	for _, cp := range caps {
		vers[cp.GetCapabilityId()] = cp.GetCapabilityVersion()
	}

	echoIntent := makeBoundIntent(t, "eff-echo", v1.EffectKind_EFFECT_KIND_CAPABILITY, "echo_cap", vers["echo_cap"], "local", "echo://1", map[string]any{})
	nodeIntent := makeBoundIntent(t, "eff-node", v1.EffectKind_EFFECT_KIND_CAPABILITY, "phone__ping", vers["phone__ping"], "phone-1", "node://phone-1/ping", map[string]any{})
	mcpErrIntent := makeBoundIntent(t, "eff-mcp-err", v1.EffectKind_EFFECT_KIND_CAPABILITY, "mcp_crm__write_item", vers["mcp_crm__write_item"], "crm", "crm://write/1", map[string]any{"v": 1})
	prop, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
		ProposalId: "p-q1", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st0.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{echoIntent, nodeIntent, mcpErrIntent},
	}, nil)
	executionMust(t, err)

	mcpMode.Store(1) // MCP 返回 IsError: true -> FailedConfirmed + 错误结果工件
	for range 3 {
		stNow, loadErr := core.Service.Load(t.Context(), sid)
		executionMust(t, loadErr)
		handled, dErr := core.DispatchPendingEffect(t.Context(), stNow, sub.RunID, sub.RunID, 1)
		executionMust(t, dErr)
		if !handled {
			break
		}
	}

	// Node 异步效果 NextReconcileAt 应等于 ReconcileUntil（超过 5s 后推进仍保持 Pending）。
	nodeEffID := prop.GetEffectIdsByIntent()["eff-node"]
	nodeRow, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: nodeEffID})
	executionMust(t, err)
	if !nodeRow.NextReconcileAt.Equal(nodeRow.ReconcileUntil) || nodeRow.ReconcileUntil.Sub(clk.Now()) <= 10*time.Second {
		t.Fatalf("expected async node NextReconcileAt == ReconcileUntil (>10s), got next=%v until=%v", nodeRow.NextReconcileAt, nodeRow.ReconcileUntil)
	}
	clk.Advance(10 * time.Second)
	executionMust(t, core.Reconciler(nil).Step(t.Context(), 10))
	nodeRowAfter10s, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: nodeEffID})
	executionMust(t, err)
	if nodeRowAfter10s.OutcomeKnowledge != effect.Pending {
		t.Fatalf("expected async node to remain Pending at 10s, got %s", nodeRowAfter10s.OutcomeKnowledge)
	}

	// 端侧节点返回结构化内容并检验 DecideRequest.EffectResults 是否正确加载三处结果。
	pending, _, err := core.Hub.Inbox.Pending(t.Context(), "user", "phone-1")
	executionMust(t, err)
	executionMust(t, core.Hub.Result(t.Context(), "user", "phone-1", &v1.InvokeResult{
		CallId: pending[0].GetCallId(), Content: model.TextBlocks("node-pong-payload"),
	}))

	// 推进到下轮 DecideRequest，验证 EffectResults 含 echo_cap / node / mcp IsError 工件引用与内联结果，事件日志不含大正文。
	stReady, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	req, err := core.Service.BuildDecideRequest(t.Context(), stReady, sub.RunID)
	executionMust(t, err)
	if len(req.GetEffectResults()) != 3 {
		t.Fatalf("expected 3 EffectResults in DecideRequest, got %d (%+v)", len(req.GetEffectResults()), req.GetEffectResults())
	}
	seenPayloads := map[string]bool{}
	for _, view := range req.GetEffectResults() {
		if view.GetInlineOmitted() || view.GetInlineBody() == nil || view.GetEvidenceRef() == "" {
			t.Fatalf("expected populated EffectResultView, got %+v", view)
		}
		seenPayloads[model.Text(view.GetInlineBody().GetContent())] = true
	}
	for _, want := range []string{"cap-result-payload", "node-pong-payload", "mcp-tool-rejected"} {
		if !seenPayloads[want] {
			t.Fatalf("missing result body %q in DecideRequest.effect_results (%v)", want, seenPayloads)
		}
	}

	// 非只读 MCP 发生传输断开错误时不伪造 FailedConfirmed，保持 Pending 等待对账。
	mcpTransportErr := makeBoundIntent(t, "eff-mcp-net", v1.EffectKind_EFFECT_KIND_CAPABILITY, "mcp_crm__write_item", vers["mcp_crm__write_item"], "crm", "crm://write/2", map[string]any{"v": 2})
	stReady2, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	pNet, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
		ProposalId: "p-mcp-net", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: stReady2.Seq - stReady2.Seq + stReady2.Executions[sub.RunID].StateRev, ConsumedSeq: stReady2.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{mcpTransportErr},
	}, nil)
	executionMust(t, err)
	httpSrv.Close() // 关闭上游触发传输失败
	stNet, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	_, err = core.DispatchPendingEffect(t.Context(), stNet, sub.RunID, sub.RunID, 1)
	if err == nil {
		t.Fatalf("expected MCP transport error from DispatchPendingEffect")
	}
	mcpNetID := pNet.GetEffectIdsByIntent()["eff-mcp-net"]
	mcpNetRow, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: mcpNetID})
	executionMust(t, err)
	if mcpNetRow.OutcomeKnowledge != effect.Pending {
		t.Fatalf("non-readonly MCP transport failure must remain Pending, got %s", mcpNetRow.OutcomeKnowledge)
	}
}

func TestExecutionV2CodexP1FinishUnknownDurabilityAndP2Fixes(t *testing.T) {
	t.Run("p1_11_finish_unknown_atomic_rollback_on_event_log_failure", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		stores := app.Memory(clk)
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		var failLogAppend atomic.Bool
		core := app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
			EffectAdapters: map[string]effect.AdapterClient{
				"async-ext": &y5AdapterStub{onDispatch: func(context.Context, effect.Effect) (*effect.Evidence, error) { return nil, nil }},
			},
		})
		origTx := core.Service.ExecutionTransaction
		core.Service.ExecutionTransaction = func(ctx context.Context, sid string, apply func(context.Context, service.ExecutionStores) error) error {
			return origTx(ctx, sid, func(tx context.Context, es service.ExecutionStores) error {
				wrapped := failAppendLog{Log: es.Store.Log, WakingLog: es.Store.Waking, fail: &failLogAppend}
				es.Store = &session.Store{Log: wrapped, Waking: wrapped, IDs: es.Store.IDs, Clock: es.Store.Clock}
				return apply(tx, es)
			})
		}
		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi"))
		executionMust(t, err)
		st0, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		executionMust(t, core.Store.Commit(t.Context(), st0, &v1.Event{Payload: &v1.Event_ExecutionStarted{
			ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.RunID, BizVersion: "1", ExecEpoch: 1, RunId: sub.RunID, StartSeq: st0.Seq},
		}}))
		intent := makeBoundIntent(t, "eff-u", v1.EffectKind_EFFECT_KIND_CAPABILITY, "pay", "v1", "async-ext", "res://1", map[string]any{})
		prop, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
			ProposalId: "p-u", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st0.Seq,
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
			Intents: []*v1.EffectIntent{intent},
		}, nil)
		executionMust(t, err)
		effID := prop.GetEffectIdsByIntent()["eff-u"]
		st1, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		_, err = core.DispatchPendingEffect(t.Context(), st1, sub.RunID, sub.RunID, 1)
		executionMust(t, err)

		// 超时触发 FinishUnknown，日志追加失败时事务必须回滚且不能清空 NextReconcileAt。
		clk.Advance(2 * time.Hour)
		failLogAppend.Store(true)
		reconciler := core.Reconciler(nil)
		if stepErr := reconciler.Step(t.Context(), 10); stepErr == nil {
			t.Fatal("expected reconciler.Step to propagate FinishUnknown transaction failure")
		}
		rowAfterFail, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
		executionMust(t, err)
		if rowAfterFail.OutcomeKnowledge != effect.Pending || rowAfterFail.NextReconcileAt.IsZero() {
			t.Fatalf("expected rollback to keep Pending and NextReconcileAt, got %+v", rowAfterFail)
		}

		// 租约到期恢复后，下轮 Step 原子提交 Unknown 状态与 EffectEvidenceRecorded 事件。
		clk.Advance(time.Minute)
		failLogAppend.Store(false)
		executionMust(t, reconciler.Step(t.Context(), 10))
		rowDone, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
		executionMust(t, err)
		if rowDone.OutcomeKnowledge != effect.Unknown {
			t.Fatalf("expected Unknown after retry, got %s", rowDone.OutcomeKnowledge)
		}
		stDone, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		if stDone.EffectStates[effID].OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN {
			t.Fatalf("expected OUTCOME_KNOWLEDGE_UNKNOWN event persisted atomically")
		}
	})

	t.Run("p2_4_unhandled_failure_after_done_fails_run", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)
		stores := app.Memory(clk)
		var core *app.Core
		loops := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.p2-4.test",
		}}, &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
				// 随 DONE 一并提交效果：效果失败发生于 ConsumedSeq 之后。
				return &v1.Proposal{
					ProposalId: "p-done", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
					ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
					Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
					Intents: []*v1.EffectIntent{
						makeBoundIntent(t, "late-fail", v1.EffectKind_EFFECT_KIND_CAPABILITY, "fail", "v1", "fail-ext", "res://1", map[string]any{}),
					},
				}, nil
			}).ServeHTTP(rec, r)
			return rec.Result(), nil
		})})
		core = app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
			EffectAdapters: map[string]effect.AdapterClient{
				"fail-ext": &y5AdapterStub{onDispatch: func(_ context.Context, e effect.Effect) (*effect.Evidence, error) {
					return &effect.Evidence{
						Key: e.Key, AdapterID: e.AdapterID, Recipient: e.Recipient,
						ParamsSHA256: e.ParamsSHA256, DispatchEpoch: e.DispatchEpoch,
						ReceiverReceiptID: "fail:1", Outcome: effect.FailedConfirmed,
					}, nil
				}},
			},
		})
		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi"))
		executionMust(t, err)
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			return st.Run(sub.RunID).Status == session.RunFailed
		})
		events, err := stores.Log.Read(t.Context(), sid, 0, 100)
		executionMust(t, err)
		for _, ev := range events {
			if rf := ev.GetRunFailed(); rf != nil && rf.GetReason() != "effect_failed_after_done" {
				t.Fatalf("expected reason effect_failed_after_done, got %q", rf.GetReason())
			}
		}
	})

	t.Run("p2_5_and_p2_7_rejected_proposals_and_sanitized_errors", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		// 提案被内核连续拒绝会累加 modelErrors 直到达到 MaxModelErrors 结束 Run。
		loopsRej := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.p2-5.test",
		}}, &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
				return &v1.Proposal{
					ProposalId: "p-bad-wait", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
					ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
					Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS, EffectIds: []string{"nonexistent"}},
				}, nil
			}).ServeHTTP(rec, r)
			return rec.Result(), nil
		})})
		stores := app.Memory(clk)
		coreRej := app.NewCore(stores, app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loopsRej})
		sidRej, err := coreRej.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		subRej, err := coreRej.Service.Submit(t.Context(), sidRej, model.TextBlocks("hi"))
		executionMust(t, err)
		cfgRej := coreRej.WorkerConfig("w1", workqueue.Pool{}, nil)
		cfgRej.MaxModelErrors = 2
		wRej := runtime.New(cfgRej)
		for range 10 {
			_, _ = wRej.Step(t.Context())
			st, err := coreRej.Service.Load(t.Context(), sidRej)
			executionMust(t, err)
			if st.Run(subRej.RunID).Status == session.RunFailed {
				break
			}
		}
		stRej, err := coreRej.Service.Load(t.Context(), sidRej)
		executionMust(t, err)
		if stRej.Run(subRej.RunID).Status != session.RunFailed {
			t.Fatalf("expected RunFailed after repeated rejected proposals, got %v", stRej.Run(subRej.RunID).Status)
		}

		// 外部畸形提案字段原文不得泄露到 RunFailed.reason。
		const secretLeak = "RAW_PROPOSAL_SECRET_XYZ"
		loopsMal := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.p2-7.test",
		}}, &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			if strings.HasSuffix(r.URL.Path, "/negotiate") {
				_, _ = rec.WriteString(`{"protocolMajor":2,"protocolMinor":0,"guaranteeTier":"TIER_L0_MEDIATED"}`)
			} else {
				_, _ = rec.WriteString(`{"proposalId":"` + secretLeak + `","unknownField":123}`)
			}
			return rec.Result(), nil
		})})
		stores2 := app.Memory(clk)
		coreMal := app.NewCore(stores2, app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loopsMal})
		sidMal, err := coreMal.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		_, err = coreMal.Service.Submit(t.Context(), sidMal, model.TextBlocks("hi"))
		executionMust(t, err)
		cfgMal := coreMal.WorkerConfig("w2", workqueue.Pool{}, nil)
		cfgMal.MaxModelErrors = 1
		wMal := runtime.New(cfgMal)
		for range 5 {
			did, _ := wMal.Step(t.Context())
			if !did {
				break
			}
		}
		eventsMal, err := stores2.Log.Read(t.Context(), sidMal, 0, 100)
		executionMust(t, err)
		var rfReason string
		for _, ev := range eventsMal {
			if rf := ev.GetRunFailed(); rf != nil {
				rfReason = rf.GetReason()
			}
		}
		if rfReason == "" || strings.Contains(rfReason, secretLeak) || strings.Contains(rfReason, "unknownField") {
			t.Fatalf("RunFailed.reason leaked raw malformed proposal payload: %q", rfReason)
		}
	})
}

type failAppendLog struct {
	eventlog.Log
	eventlog.WakingLog
	fail *atomic.Bool
}

func (f failAppendLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	return f.Log.Read(ctx, sid, after, limit)
}

func (f failAppendLog) Delete(ctx context.Context, sid string) error {
	return f.Log.Delete(ctx, sid)
}

func (f failAppendLog) Append(ctx context.Context, sid string, seq uint64, out []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if f.fail.Load() {
		return 0, errors.New("injected append failure")
	}
	return f.Log.Append(ctx, sid, seq, out, events...)
}

func (f failAppendLog) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, class workqueue.Class, out []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if f.fail.Load() {
		return 0, errors.New("injected append failure")
	}
	return f.WakingLog.AppendAndEnqueue(ctx, sid, seq, class, out, events...)
}

type riskHookFunc func(context.Context, policy.DisclosureRequest, policy.DisclosureDecision) (policy.DisclosureDecision, error)

func (f riskHookFunc) TightenDisclosure(ctx context.Context, req policy.DisclosureRequest, d policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return f(ctx, req, d)
}
