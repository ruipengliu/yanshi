package delegation_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func pairTargets(t *testing.T, childCapabilities ...string) target.Registry {
	t.Helper()
	reg, err := target.NewRegistry(
		&target.Target{BusinessLine: "bl", ID: "parent", Version: "1", Default: true,
			Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"}, AllowedModels: []string{"test/any"}, Capabilities: []string{"agent:child"}},
		&target.Target{BusinessLine: "bl", ID: "child", Version: "1", Default: true,
			Capabilities: childCapabilities,
			Decider:      target.DeciderEndpoint{URL: "http://127.0.0.1:1"}, AllowedModels: []string{"test/any"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func TestChildSessionID(t *testing.T) {
	parent, err := ids.SessionID("parent", "user")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{parent} {
		child, err := delegation.ChildSessionID(p, "external/call", "user")
		if err != nil {
			t.Fatal(err)
		}
		retry, err := delegation.ChildSessionID(p, "external/call", "user")
		if err != nil || retry != child {
			t.Fatalf("retry changed identity: %s, %s, %v", child, retry, err)
		}
		h := sha256.Sum256([]byte(p + "\x00external/call"))
		token := hex.EncodeToString(h[:16])
		slot, err := ids.SessionSlotOf(child)
		if err != nil {
			t.Fatal(err)
		}
		if slot != shard.Hash("ses_"+token) || len(child) != 47 {
			t.Fatalf("child data slot/format: %s", child)
		}
		parentSlot, _ := ids.SessionSlotOf(p)
		if slot == parentSlot {
			t.Fatal("test vector must distinguish child and parent slots")
		}
		u, err := ids.EndUserSlotOfSession(child)
		if err != nil || u != shard.Hash("user") {
			t.Fatalf("child EndUser slot: %s, %v", child, err)
		}
	}
	for _, bad := range []string{"ses_v2_000_000_token", "ses_legacy"} {
		if _, err := delegation.ChildSessionID(bad, "c", "user"); err == nil {
			t.Fatalf("invalid parent %q accepted", bad)
		}
	}
}

func TestParseArgsArtifacts(t *testing.T) {
	const a, b = "art_v1_001_abc", "art_v1_002_def"
	got, err := delegation.ParseArgs(`{"task":"t","artifacts":["artifact://` + a + `"," ` + b + `","artifact://` + a + `"]}`)
	if err != nil || !slices.Equal(got.Artifacts, []string{a, b}) {
		t.Fatalf("artifacts = %v, %v", got.Artifacts, err)
	}
	for _, bad := range []string{
		`{"task":"t","artifacts":["https://example.com/x.png"]}`,
		`{"task":"t","artifacts":["art_legacy"]}`,
		`{"task":"t","artifacts":["artifact://"]}`,
	} {
		if _, err := delegation.ParseArgs(bad); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
	var many []string
	for i := range delegation.MaxArtifacts + 1 {
		many = append(many, fmt.Sprintf(`"art_v1_000_x%d"`, i))
	}
	if _, err := delegation.ParseArgs(`{"task":"t","artifacts":[` + strings.Join(many, ",") + `]}`); err == nil {
		t.Fatal("accepted more than MaxArtifacts")
	}
}

// 副本 ID 由目标 Session、委托调用与来源推导：重复派发、重复回写得到同一个 ID，落在目标 Session 的槽位上。
func TestCopyID(t *testing.T) {
	dst, err := ids.SessionID("child", "user")
	if err != nil {
		t.Fatal(err)
	}
	id, err := delegation.CopyID(dst, "call", "art_v1_000_src")
	if err != nil {
		t.Fatal(err)
	}
	again, _ := delegation.CopyID(dst, "call", "art_v1_000_src")
	other, _ := delegation.CopyID(dst, "call2", "art_v1_000_src")
	if id != again || id == other {
		t.Fatalf("copy ids %s %s %s", id, again, other)
	}
	slot, err := ids.SlotOf(id)
	want, _ := ids.SessionSlotOf(dst)
	if err != nil || slot != want {
		t.Fatalf("copy %s slot %d, want %d (%v)", id, slot, want, err)
	}
}

func TestDelegationDisclosureCeilingCannotExpand(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	targets := pairTargets(t, "read")
	// 用目录指纹表示 read@1 和 read@2，子目标始终保留旧版工具。
	readV1 := capability.Func{S: capability.Spec{Name: "read", Description: "v1"}}
	read := runtime.ToolVersion(capability.Tool{Spec: readV1.Spec()})
	readV2 := runtime.ToolVersion(capability.Tool{Spec: capability.Spec{Name: "read", Description: "v2"}})
	core := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, Targets: targets, Local: []capability.Capability{readV1}})
	svc := core.Service
	late := &v2.CapabilityVersion{CapabilityId: "late", CapabilityVersion: "1"}
	parentScope, childScope := []*v2.CapabilityVersion{read, late}, []*v2.CapabilityVersion{read}
	svc.CapabilityScope = func(_ context.Context, st *session.State) ([]*v2.CapabilityVersion, error) {
		if st.Created.GetParent() == nil {
			return parentScope, nil
		}
		return childScope, nil
	}
	pid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "parent",
		DeleteAt: clk.Now().Add(time.Hour), Envelope: &v2.EventEnvelope{DataLabels: []string{policy.UntrustedExternal}}})
	if err != nil {
		t.Fatal(err)
	}
	cid, err := delegation.ChildSessionID(pid, "call", "u")
	if err != nil {
		t.Fatal(err)
	}
	inv := &v2.Invoke{SessionId: pid, ExecId: "exec", CallId: "call", Capability: "child", ArgumentsJson: `{"task":"check"}`}
	if err := core.Delegator.Dispatch(ctx, delegation.NodeID(cid), inv); err != nil {
		t.Fatal(err)
	}
	child, err := svc.Load(ctx, cid)
	if err != nil {
		t.Fatal(err)
	}
	inherited := session.TaintFromEnvelope(child.CreatedEnvelope)
	if !inherited.Untrusted() || !inherited.RestrictCapabilities || len(inherited.CapabilityScope) != 1 ||
		!inherited.ExpiresAt.Equal(clk.Now().Add(time.Hour)) {
		t.Fatalf("child inherited: %+v", inherited)
	}
	childScope = []*v2.CapabilityVersion{read, late}
	if err := core.Delegator.Dispatch(ctx, delegation.NodeID(cid), inv); err != nil {
		t.Fatal(err)
	}
	child, err = svc.Load(ctx, cid)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := svc.CurrentCapabilityScope(ctx, child)
	if err != nil || !scope.Restricted || len(scope.Allowed) != 1 || scope.Allowed[0].GetCapabilityId() != "read" {
		t.Fatalf("retry expanded created ceiling: %v, %v", scope, err)
	}
	tgt, err := targets.Resolve("bl", child.Target.GetTargetId(), child.Target.GetVersion())
	if err != nil {
		t.Fatal(err)
	}
	intent := &v2.EffectIntent{
		Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "read", CapabilityVersion: read.GetCapabilityVersion(),
		Recipient: "local", Resource: "read",
	}
	if _, err := core.ResolveEffect(ctx, child, intent); err != nil {
		t.Fatalf("read@1 unavailable before rotation: %v", err)
	}
	parentScope = []*v2.CapabilityVersion{readV2, late}
	scope, err = svc.CurrentCapabilityScope(ctx, child)
	if err != nil || !scope.Restricted || scope.Allowed != nil {
		t.Fatalf("revoked ancestor version survived: %v, %v", scope, err)
	}
	ceiling := child.SessionTaintContext()
	if !ceiling.RestrictCapabilities || len(policy.IntersectCapabilityScope(ceiling.CapabilityScope, []*v2.CapabilityVersion{read})) != 1 {
		t.Fatalf("child lost read@1 from its creation ceiling: %+v", ceiling)
	}
	if caps, err := runtime.ExecutionCapabilities(ctx, core.Catalog, child, tgt, svc.CurrentCapabilityScope); err != nil || len(caps) != 0 {
		t.Errorf("capabilities after rotation = %v, %v", caps, err)
	}
	if tools, err := runtime.DispatchableExecutionTools(ctx, core.Catalog, child, tgt, svc.CurrentCapabilityScope); err != nil || len(tools) != 0 {
		t.Errorf("dispatchable tools after rotation = %v, %v", tools, err)
	}
	if _, err := core.ResolveEffect(ctx, child, intent); !errors.Is(err, service.ErrInvalid) || !strings.Contains(err.Error(), "capability_unavailable") {
		t.Errorf("expected read@1 to be unavailable after rotation, got %v", err)
	}
}

type disclosureHook func(policy.DisclosureRequest) policy.DisclosureDecision

func (h disclosureHook) TightenDisclosure(_ context.Context, req policy.DisclosureRequest, _ policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return h(req), nil
}

func pendingDelegation(t *testing.T, clk *clock.Fake, hooks ...policy.RiskHook) (*wiring.Kernel, *v2.Invoke, string) {
	t.Helper()
	ctx := t.Context()
	core := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:   clk,
		Targets: pairTargets(t),
		Blobs:   artifact.NewMemBlobs(),
		ApprovalFields: map[string]func(*v2.EffectIntent) ([]string, error){
			effect.ChildExecutionAdapterID: func(*v2.EffectIntent) ([]string, error) {
				return []string{"target", "task"}, nil
			},
		},
		Security: wiring.SecurityOptions{
			DisclosureHooks: hooks,
			ConsentEnabled:  func(string, consent.Kind) bool { return true },
		},
	})
	pid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "parent"})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := core.Service.Submit(ctx, pid, model.TextBlocks("委托检查"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := core.Service.Load(ctx, pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := core.Store.Commit(ctx, st,
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1}}},
	); err != nil {
		t.Fatal(err)
	}
	params := []byte(`{"target":"child","task":"check"}`)
	digest := sha256.Sum256(params)
	prop, err := core.Service.SubmitProposal(ctx, pid, &v2.Proposal{
		ProposalId: "p1", ExecId: sub.ExecID, ExecEpoch: 1, ConsumedSeq: st.Seq,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, EffectIds: []string{"call"}},
		Intents: []*v2.EffectIntent{{
			IntentId: "call", Kind: v2.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
			CapabilityId: "child", CapabilityVersion: "1", Recipient: "child", Resource: "child", ParamsJson: params,
			SafetyProjection: &v2.SafetyProjection{Recipient: "child", PayloadSha256: hex.EncodeToString(digest[:])},
		}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	effID := prop.GetEffectIdsByIntent()["call"]
	if effID == "" {
		t.Fatalf("expected accepted effect id for intent call, got %v", prop.GetEffectIdsByIntent())
	}
	inv := &v2.Invoke{
		SessionId: pid, ExecId: sub.ExecID, CallId: effID, Capability: "child",
		ArgumentsJson: `{"task":"check"}`, Deadline: timestamppb.New(clk.Now().Add(time.Hour)),
	}
	cid, err := delegation.ChildSessionID(pid, effID, "u")
	if err != nil {
		t.Fatal(err)
	}
	return core, inv, cid
}

func TestDelegationUsesParentApproval(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("expired=%t", expired), func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			core, inv, cid := pendingDelegation(t, clk, disclosureHook(func(req policy.DisclosureRequest) policy.DisclosureDecision {
				if req.Exit == policy.ExitCapabilityAdapter && req.Destination == "child" {
					return policy.DisclosureDecision{Decision: policy.RequireApproval}
				}
				return policy.DisclosureDecision{}
			}))
			parent, err := core.Service.Load(ctx, inv.GetSessionId())
			if err != nil {
				t.Fatal(err)
			}
			if err := core.Delegator.Dispatch(ctx, delegation.NodeID(cid), inv); err != nil {
				t.Fatal(err)
			}
			if _, err := core.Service.Load(ctx, cid); !errors.Is(err, service.ErrNotFound) {
				t.Fatalf("unapproved delegation created child: %v", err)
			}
			approval := parent.EffectStates.Get(inv.GetCallId()).Approval
			if approval == nil {
				t.Fatal("expected SubmitProposal to record ApprovalRequested")
			}
			if err := core.Store.Commit(ctx, parent,
				&v2.Event{Payload: &v2.Event_ApprovalDecided{ApprovalDecided: &v2.ApprovalDecided{
					ExecId: inv.GetExecId(), EffectId: inv.GetCallId(), Approved: true, By: "user",
				}}},
			); err != nil {
				t.Fatal(err)
			}
			if expired {
				clk.Advance(approval.GetDeadline().AsTime().Sub(clk.Now()))
			}
			if err := core.Delegator.Dispatch(ctx, delegation.NodeID(cid), inv); err != nil {
				t.Fatal(err)
			}
			child, err := core.Service.Load(ctx, cid)
			if expired {
				if !errors.Is(err, service.ErrNotFound) {
					t.Fatalf("expired approval created child: %v", err)
				}
			} else if err != nil || child.DelegatedExecID == "" || session.TaintFromEnvelope(child.CreatedEnvelope).ExplicitApproved {
				t.Fatalf("approved dispatch or inherited approval: %+v, %v", child, err)
			}
		})
	}
}

func TestDelegationReportKeepsChildDisclosureRestrictions(t *testing.T) {
	for _, constraint := range []string{"none", "destination", "retention", "a2a", "consent-origin"} {
		t.Run(constraint, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			core, inv, cid := pendingDelegation(t, clk)
			parent, err := core.Service.Load(ctx, inv.GetSessionId())
			if err != nil {
				t.Fatal(err)
			}
			if constraint == "consent-origin" {
				line, user := parent.Created.GetBusinessLine(), parent.Created.GetEndUser()
				for _, owner := range []string{line, "another"} {
					if err := core.Stores.Consents.Put(ctx, owner, user, consent.Kind("medical"), clk.Now()); err != nil {
						t.Fatal(err)
					}
				}
				env := session.TaintEnvelope(parent, policy.DeclareConsentLabels([]string{"consent:medical"}, line))
				if err := core.Store.Commit(ctx, parent, &v2.Event{Envelope: env, Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
					ExecId: inv.GetExecId(), Steered: true, Input: model.TextBlocks("补充说明"),
				}}}); err != nil {
					t.Fatal(err)
				}
				if origins := parent.SessionTaintContext().ConsentOrigins; len(origins) != 1 || origins[0].BusinessLine != line {
					t.Fatalf("父级同意来源 %v", origins)
				}
			}
			if _, err := core.Stores.Effects.MarkDispatchStarted(ctx, effect.Key{SessionID: parent.SessionID, EffectID: inv.GetCallId()}, effect.Dispatch{
				ReconcileAt: clk.Now().Add(time.Minute),
			}); err != nil {
				t.Fatal(err)
			}
			if err := core.Store.Commit(ctx, parent, &v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
				EffectId: inv.GetCallId(), AdapterId: effect.ChildExecutionAdapterID, CapabilityVersion: "1", Recipient: delegation.NodeID(cid),
			}}}); err != nil {
				t.Fatal(err)
			}
			if err := core.Delegator.Dispatch(ctx, delegation.NodeID(cid), inv); err != nil {
				t.Fatal(err)
			}
			child, err := core.Service.Load(ctx, cid)
			if err != nil {
				t.Fatal(err)
			}
			var taint policy.TaintContext
			switch constraint {
			case "destination":
				taint.RestrictDestinations, taint.Destinations = true, []string{parent.SessionID}
			case "retention":
				taint.ExpiresAt = clk.Now().Add(time.Minute)
			case "a2a":
				taint.Labels = []string{policy.NoThirdPartyA2A}
			case "consent-origin":
				taint = policy.DeclareConsentLabels([]string{"consent:medical"}, "another")
			}
			eid := child.DelegatedExecID
			if err := core.Store.Commit(ctx, child,
				&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: eid, BizVersion: "1", ExecEpoch: 1}}},
				&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: "out1", AdapterId: effect.OutputAdapterID, CapabilityVersion: "1"}}},
				&v2.Event{Envelope: session.TaintEnvelope(child, taint), Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
					ExecId: eid, ProposalId: "cp1", EffectId: "out1", ParamsJson: []byte(`{"text":"子任务结果"}`),
				}}},
				&v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
					ExecId: eid, ExecEpoch: 1, ProposalId: "cp1", StateRev: 1, ConsumedSeq: child.Seq,
					ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
				}}},
			); err != nil {
				t.Fatal(err)
			}
			if constraint == "consent-origin" {
				req := child.DisclosureRequest(policy.ExitReplyArtifact, parent.SessionID)
				req.Local = true
				decision, err := core.Service.Policy.AuthorizeDisclosure(ctx, req)
				if err != nil || decision.Decision != policy.Allow || len(decision.ConsentOrigins) != 2 {
					t.Fatalf("子级披露应独立获准，并有两个同意来源 %+v，%v", decision, err)
				}
			}
			if err := core.Delegator.Report(ctx, child); err != nil {
				t.Fatal(err)
			}
			parent, err = core.Service.Load(ctx, parent.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			events, err := eventlog.ReadAll(ctx, core.Stores.Log, parent.SessionID, 0)
			if err != nil {
				t.Fatal(err)
			}
			var ev *v2.EffectEvidenceRecorded
			for i := len(events) - 1; i >= 0; i-- {
				if e := events[i].GetEffectEvidenceRecorded(); e != nil && e.GetEffectId() == inv.GetCallId() {
					ev = e
					break
				}
			}
			blocked := constraint != "none" && constraint != "a2a"
			wantOutcome := v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
			if blocked {
				wantOutcome = v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED
			}
			if ev == nil || ev.GetOutcomeKnowledge() != wantOutcome {
				t.Fatalf("parent evidence = %+v, want %v", ev, wantOutcome)
			}
			if got := slices.Contains(parent.SessionTaintContext().Labels, policy.NoThirdPartyA2A); got != (constraint == "a2a") {
				t.Fatalf("parent inherited A2A restriction = %t", got)
			}
			restored, err := session.FromSnapshot(parent.Snapshot())
			if err != nil {
				t.Fatalf("FromSnapshot: %v", err)
			}
			if got := slices.Contains(restored.SessionTaintContext().Labels, policy.NoThirdPartyA2A); got != (constraint == "a2a") {
				t.Fatalf("restored parent inherited A2A restriction = %t", got)
			}
		})
	}
}

func TestA2ADeniesCaptureAfterDelegation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		otherParty bool
	}{
		{"restricted_label", false},
		{"other_speaker_envelope", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1000, 0))
			core := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, Targets: pairTargets(t)})
			svc := core.Service
			pid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "parent"})
			if err != nil {
				t.Fatal(err)
			}
			st, err := svc.Load(ctx, pid)
			if err != nil {
				t.Fatal(err)
			}
			const eid = "parent-exec"
			input := &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
				ExecId: eid, Input: model.TextBlocks("summarize"),
			}}}
			if tc.otherParty {
				input.Envelope = &v2.EventEnvelope{Provenance: v2.Provenance_PROVENANCE_OTHER_PARTY}
			} else {
				input.Envelope = session.TaintEnvelope(st, policy.TaintContext{Labels: []string{policy.NoThirdPartyA2A}})
			}
			events := []*v2.Event{
				input,
				{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: eid, BizVersion: "1", ExecEpoch: 1}}},
				{Envelope: &v2.EventEnvelope{Provenance: v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED, DataLabels: []string{policy.UntrustedExternal}},
					Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: eid, Steered: true, Input: model.TextBlocks("public page")}}},
			}
			if err := core.Store.Commit(ctx, st, events...); err != nil {
				t.Fatal(err)
			}
			if st.SessionTaintContext().Provenance != v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED {
				t.Fatal("mixed external content must outrank speaker provenance")
			}
			if !slices.Contains(st.SessionTaintContext().Labels, policy.NoThirdPartyA2A) {
				t.Fatal("parent missing NoThirdPartyA2A restriction")
			}
			cid, err := delegation.ChildSessionID(pid, "delegate", "u")
			if err != nil {
				t.Fatal(err)
			}
			inv := &v2.Invoke{SessionId: pid, ExecId: eid, CallId: "delegate", Capability: "child", ArgumentsJson: `{"task":"summarized content"}`}
			if err := core.Delegator.Dispatch(ctx, delegation.NodeID(cid), inv); err != nil {
				t.Fatal(err)
			}
			child, err := svc.Load(ctx, cid)
			if err != nil {
				t.Fatal(err)
			}
			req := child.DisclosureRequest(policy.ExitThirdPartyA2A, "travel-agent")
			req.AllowedLabels = []string{policy.UntrustedExternal, policy.NoThirdPartyA2A}
			req.ExplicitApproved, req.ApprovalExpiresAt = true, clk.Now().Add(time.Minute)
			if !slices.Contains(session.TaintFromEnvelope(child.CreatedEnvelope).Labels, policy.NoThirdPartyA2A) {
				t.Fatal("delegation dropped the capture restriction")
			}
			decision, err := (&policy.Evaluator{Clock: clk}).AuthorizeDisclosure(ctx, req)
			if !errors.Is(err, policy.ErrDenied) || decision.Decision != policy.Deny {
				t.Fatalf("explicit approval lifted the capture boundary: %+v, %v", decision, err)
			}
			if err := core.Store.Commit(ctx, child, &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{
				ExecId: "child-exec", ExecEpoch: 1, BizVersion: "1",
			}}}); err != nil {
				t.Fatal(err)
			}
			svc.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
				return service.EffectPolicy{AdapterID: effect.ThirdPartyA2AAdapterID, AllowWithoutApproval: true,
					Capability: &v2.AdapterCapabilitySpec{CapabilityId: "travel", CapabilityVersion: "1", CanonicalizerVersion: "jcs",
						AllowedDataLabels: req.AllowedLabels}, ReconcileUntil: clk.Now().Add(time.Minute)}, nil
			}
			params := []byte(`{}`)
			digest := sha256.Sum256(params)
			_, err = svc.SubmitProposal(ctx, cid, &v2.Proposal{
				ProposalId: "a2a", ExecId: "child-exec", ExecEpoch: 1, ConsumedSeq: child.Seq,
				Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
				Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
				Intents: []*v2.EffectIntent{{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY,
					CapabilityId: "travel", CapabilityVersion: "1", Recipient: "travel-agent", Resource: "book", ParamsJson: params,
					SafetyProjection: &v2.SafetyProjection{Recipient: "travel-agent", PayloadSha256: hex.EncodeToString(digest[:])}}},
			}, nil)
			if !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("child A2A proposal was not rejected: %v", err)
			}
		})
	}
}
