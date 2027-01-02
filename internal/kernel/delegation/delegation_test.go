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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

func textBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

func pairTargets(t *testing.T, childCapabilities ...string) target.Registry {
	t.Helper()
	reg, err := target.NewRegistry(
		&target.Target{BusinessLine: "bl", ID: "parent", Version: "1", Default: true,
			Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"}, Capabilities: []string{"agent:child"}},
		&target.Target{BusinessLine: "bl", ID: "child", Version: "1", Default: true,
			Capabilities: childCapabilities,
			Decider:      target.DeciderEndpoint{URL: "http://127.0.0.1:1"}},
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
	child, err := delegation.ChildSessionID(parent, "external/call", "user")
	if err != nil {
		t.Fatal(err)
	}
	retry, err := delegation.ChildSessionID(parent, "external/call", "user")
	if err != nil || retry != child {
		t.Fatalf("retry changed identity: %s, %s, %v", child, retry, err)
	}
	if !ids.ValidSessionID(child) || child == parent {
		t.Fatalf("child session format: %s", child)
	}
	for _, bad := range []string{"ses_v2_token", "ses_legacy"} {
		if _, err := delegation.ChildSessionID(bad, "c", "user"); err == nil {
			t.Fatalf("invalid parent %q accepted", bad)
		}
	}
}

func TestParseArgsArtifacts(t *testing.T) {
	const a, b = "art_v1_abc", "art_v1_def"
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
		many = append(many, fmt.Sprintf(`"art_v1_x%d"`, i))
	}
	if _, err := delegation.ParseArgs(`{"task":"t","artifacts":[` + strings.Join(many, ",") + `]}`); err == nil {
		t.Fatal("accepted more than MaxArtifacts")
	}
}

func TestCopyID(t *testing.T) {
	dst, err := ids.SessionID("child", "user")
	if err != nil {
		t.Fatal(err)
	}
	id, err := delegation.CopyID(dst, "call", "art_v1_src")
	if err != nil {
		t.Fatal(err)
	}
	again, _ := delegation.CopyID(dst, "call", "art_v1_src")
	other, _ := delegation.CopyID(dst, "call2", "art_v1_src")
	if id != again || id == other || !strings.HasPrefix(id, "art_v1_") {
		t.Fatalf("copy ids %s %s %s", id, again, other)
	}
}

func TestDelegationDisclosureCeilingCannotExpand(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	targets := pairTargets(t, "read")
	readV1 := capability.Func{S: capability.Spec{Name: "read", Description: "v1"}}
	read := capability.ToolVersion(capability.Tool{Spec: readV1.Spec()})
	readV2 := capability.ToolVersion(capability.Tool{Spec: capability.Spec{Name: "read", Description: "v2"}})
	core := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, Targets: targets, Local: []capability.Capability{readV1}})
	svc := core.Service
	late := &v1.CapabilityVersion{CapabilityId: "late", CapabilityVersion: "1"}
	parentScope, childScope := []*v1.CapabilityVersion{read, late}, []*v1.CapabilityVersion{read}
	svc.CapabilityScope = func(_ context.Context, st *session.State) ([]*v1.CapabilityVersion, error) {
		if st.Created.GetParent() == nil {
			return parentScope, nil
		}
		return childScope, nil
	}
	pid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "parent",
		DeleteAt: clk.Now().Add(time.Hour), Envelope: &v1.EventEnvelope{DataLabels: []string{policy.UntrustedExternal}}})
	if err != nil {
		t.Fatal(err)
	}
	cid, err := delegation.ChildSessionID(pid, "call", "u")
	if err != nil {
		t.Fatal(err)
	}
	inv := &v1.DispatchInvoke{SessionId: pid, ExecId: "exec", CallId: "call", Capability: "child", ParamsJson: []byte(`{"task":"check"}`)}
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
	childScope = []*v1.CapabilityVersion{read, late}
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
	intent := &v1.EffectIntent{
		Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "read", CapabilityVersion: read.GetCapabilityVersion(),
		Recipient: "local", Resource: "read",
	}
	if _, err := core.ResolveEffect(ctx, child, intent); err != nil {
		t.Fatalf("read@1 unavailable before rotation: %v", err)
	}
	parentScope = []*v1.CapabilityVersion{readV2, late}
	scope, err = svc.CurrentCapabilityScope(ctx, child)
	if err != nil || !scope.Restricted || scope.Allowed != nil {
		t.Fatalf("revoked ancestor version survived: %v, %v", scope, err)
	}
	ceiling := child.SessionTaintContext()
	if !ceiling.RestrictCapabilities || len(policy.IntersectCapabilityScope(ceiling.CapabilityScope, []*v1.CapabilityVersion{read})) != 1 {
		t.Fatalf("child lost read@1 from its creation ceiling: %+v", ceiling)
	}
	if caps, err := authority.ExecutionCapabilities(ctx, core.Catalog, child, tgt, svc.CurrentCapabilityScope); err != nil || len(caps) != 0 {
		t.Errorf("capabilities after rotation = %v, %v", caps, err)
	}
	if tools, err := authority.DispatchableExecutionTools(ctx, core.Catalog, child, tgt, svc.CurrentCapabilityScope); err != nil || len(tools) != 0 {
		t.Errorf("dispatchable tools after rotation = %v, %v", tools, err)
	}
	if _, err := core.ResolveEffect(ctx, child, intent); !errors.Is(err, service.ErrInvalid) || !strings.Contains(err.Error(), "capability_unavailable") {
		t.Errorf("expected read@1 to be unavailable after rotation, got %v", err)
	}
}

type externalPolicyFunc func(spipolicy.Request, spipolicy.Decision) spipolicy.Decision

func (f externalPolicyFunc) Evaluate(_ context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	return f(req, base), nil
}

func pendingDelegation(t *testing.T, clk *clock.Fake, ext spipolicy.Evaluator) (*wiring.Kernel, *v1.DispatchInvoke, string) {
	t.Helper()
	ctx := t.Context()
	core := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:   clk,
		Targets: pairTargets(t),
		Blobs:   artifact.NewMemBlobs(),
		ApprovalFields: map[string]func(*v1.EffectIntent) ([]string, error){
			effect.ChildExecutionAdapterID: func(*v1.EffectIntent) ([]string, error) {
				return []string{"target", "task"}, nil
			},
		},
		Security: wiring.SecurityOptions{
			ExternalPolicy: ext,
		},
	})
	pid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "parent"})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := core.Service.Submit(ctx, pid, textBlocks("委托检查"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := core.Service.Load(ctx, pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := core.Store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1}}},
	); err != nil {
		t.Fatal(err)
	}
	params := []byte(`{"target":"child","task":"check"}`)
	digest := sha256.Sum256(params)
	prop, err := core.Service.SubmitProposal(ctx, pid, &v1.Proposal{
		ProposalId: "p1", ExecId: sub.ExecID, ExecEpoch: 1, ConsumedSeq: st.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, EffectIds: []string{"call"}},
		Intents: []*v1.EffectIntent{{
			IntentId: "call", Kind: v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
			CapabilityId: "child", CapabilityVersion: "1", Recipient: "child", Resource: "child", ParamsJson: params,
			SafetyProjection: &v1.SafetyProjection{Recipient: "child", PayloadSha256: hex.EncodeToString(digest[:])},
		}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	effID := prop.GetEffectIdsByIntent()["call"]
	if effID == "" {
		t.Fatalf("expected accepted effect id for intent call, got %v", prop.GetEffectIdsByIntent())
	}
	inv := &v1.DispatchInvoke{
		SessionId: pid, ExecId: sub.ExecID, CallId: effID, Capability: "child",
		ParamsJson: []byte(`{"task":"check"}`), Deadline: timestamppb.New(clk.Now().Add(time.Hour)),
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
			core, inv, cid := pendingDelegation(t, clk, externalPolicyFunc(func(req spipolicy.Request, base spipolicy.Decision) spipolicy.Decision {
				if req.Stage == spipolicy.StageDisclosure && req.ExitKind == policy.ExitCapabilityAdapter.String() && req.Destination == "child" {
					return spipolicy.Decision{Allow: true, RequireApproval: true}
				}
				return base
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
				&v1.Event{Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{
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
	for _, constraint := range []string{"none", "destination", "retention"} {
		t.Run(constraint, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			core, inv, cid := pendingDelegation(t, clk, nil)
			parent, err := core.Service.Load(ctx, inv.GetSessionId())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := core.Stores.Effects.MarkDispatchStarted(ctx, effect.Key{SessionID: parent.SessionID, EffectID: inv.GetCallId()}, effect.Dispatch{
				ReconcileAt: clk.Now().Add(time.Minute),
			}); err != nil {
				t.Fatal(err)
			}
			if err := core.Store.Commit(ctx, parent, &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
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
			}
			eid := child.DelegatedExecID
			if err := core.Store.Commit(ctx, child,
				&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: eid, BizVersion: "1", ExecEpoch: 1}}},
				&v1.Event{Envelope: session.TaintEnvelope(child, taint), Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
					EffectId: "out1", AdapterId: effect.OutputAdapterID, CapabilityVersion: "1",
					Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
					Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
						ExecId: eid, ProposalId: "cp1", ParamsJson: []byte(`{"text":"子任务结果"}`),
					}},
				}}},
				&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId: eid, ExecEpoch: 1, ProposalId: "cp1", StateRev: 1, ConsumedSeq: child.Seq,
					ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
				}}},
			); err != nil {
				t.Fatal(err)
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
			var ev *v1.EffectEvidenceRecorded
			for i := len(events) - 1; i >= 0; i-- {
				if e := events[i].GetEffectEvidenceRecorded(); e != nil && e.GetEffectId() == inv.GetCallId() {
					ev = e
					break
				}
			}
			blocked := constraint != "none"
			wantOutcome := v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
			if blocked {
				wantOutcome = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED
			}
			if ev == nil || ev.GetOutcomeKnowledge() != wantOutcome {
				t.Fatalf("parent evidence = %+v, want %v", ev, wantOutcome)
			}
		})
	}
}
