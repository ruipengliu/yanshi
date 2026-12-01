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

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/service"
	"yanshi/internal/session"

	"yanshi/internal/delegation"
	"yanshi/internal/ids"
	"yanshi/internal/shard"
)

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
	agents, err := agentdef.NewRegistry(
		&agentdef.Def{Name: "parent", Version: "1", Model: "test/any"},
		&agentdef.Def{Name: "child", Version: "1", Model: "test/any"})
	if err != nil {
		t.Fatal(err)
	}
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, Agents: agents})
	svc := core.Service
	read := &v1.CapabilityVersion{CapabilityId: "read", CapabilityVersion: "1"}
	late := &v1.CapabilityVersion{CapabilityId: "late", CapabilityVersion: "1"}
	parentScope, childScope := []*v1.CapabilityVersion{read, late}, []*v1.CapabilityVersion{read}
	svc.CapabilityScope = func(_ context.Context, st *session.State) ([]*v1.CapabilityVersion, error) {
		if st.Created.GetParent() == nil {
			return parentScope, nil
		}
		return childScope, nil
	}
	pid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "parent",
		DeleteAt: clk.Now().Add(time.Hour), Envelope: &v1.EventEnvelope{DataLabels: []string{policy.UntrustedExternal}}})
	if err != nil {
		t.Fatal(err)
	}
	cid, err := delegation.ChildSessionID(pid, "call", "u")
	if err != nil {
		t.Fatal(err)
	}
	inv := &v1.Invoke{SessionId: pid, RunId: "run", CallId: "call", Capability: "child", ArgumentsJson: `{"task":"check"}`}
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
	if err != nil || len(scope) != 1 || scope[0].GetCapabilityId() != "read" {
		t.Fatalf("retry expanded created ceiling: %v, %v", scope, err)
	}
	parentScope = []*v1.CapabilityVersion{{CapabilityId: "read", CapabilityVersion: "2"}, late}
	scope, err = svc.CurrentCapabilityScope(ctx, child)
	if err != nil || len(scope) != 0 {
		t.Fatalf("revoked ancestor version survived: %v, %v", scope, err)
	}
}

type disclosureHook func(policy.DisclosureRequest) policy.DisclosureDecision

func (h disclosureHook) TightenDisclosure(_ context.Context, req policy.DisclosureRequest, _ policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return h(req), nil
}

func pendingDelegation(t *testing.T, clk *clock.Fake, hooks ...policy.RiskHook) (*app.Core, *v1.Invoke, string) {
	t.Helper()
	ctx := t.Context()
	agents, err := agentdef.NewRegistry(
		&agentdef.Def{Name: "parent", Version: "1", Model: "test/any", Capabilities: []string{"agent:child"}},
		&agentdef.Def{Name: "child", Version: "1", Model: "test/any"})
	if err != nil {
		t.Fatal(err)
	}
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, Agents: agents, DisclosureHooks: hooks})
	pid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "parent"})
	if err != nil {
		t.Fatal(err)
	}
	run, err := core.Service.Submit(ctx, pid, model.TextBlocks("委托检查"))
	if err != nil {
		t.Fatal(err)
	}
	inv := &v1.Invoke{SessionId: pid, RunId: run.RunID, CallId: "call", Capability: "child", ArgumentsJson: `{"task":"check"}`,
		Deadline: timestamppb.New(clk.Now().Add(time.Hour))}
	cid, err := delegation.ChildSessionID(pid, inv.GetCallId(), "u")
	if err != nil {
		t.Fatal(err)
	}
	st, err := core.Service.Load(ctx, pid)
	if err != nil {
		t.Fatal(err)
	}
	err = core.Store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: run.RunID, Attempt: 1}}},
		&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: run.RunID, Attempt: 1,
			ToolCalls: []*v1.ToolCall{{CallId: inv.GetCallId(), Capability: "agent__child", ArgumentsJson: inv.GetArgumentsJson()}}}}})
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
			deadline := clk.Now().Add(time.Minute)
			if err := core.Store.Commit(ctx, parent, &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
				RunId: inv.GetRunId(), CallId: inv.GetCallId(), Attempt: 1, Summary: "委托检查", Deadline: timestamppb.New(deadline),
			}}}); err != nil {
				t.Fatal(err)
			}
			if err := core.Service.Decide(ctx, inv.GetSessionId(), inv.GetCallId(), true, "user"); err != nil {
				t.Fatal(err)
			}
			if expired {
				clk.Advance(time.Minute)
			}
			if err := core.Delegator.Dispatch(ctx, delegation.NodeID(cid), inv); err != nil {
				t.Fatal(err)
			}
			child, err := core.Service.Load(ctx, cid)
			if expired {
				if !errors.Is(err, service.ErrNotFound) {
					t.Fatalf("expired approval created child: %v", err)
				}
			} else if err != nil || child.Delegated == "" || session.TaintFromEnvelope(child.CreatedEnvelope).ExplicitApproved {
				t.Fatalf("approved dispatch or inherited approval: %+v, %v", child, err)
			}
		})
	}
}

func TestDelegationReportKeepsChildDisclosureRestrictions(t *testing.T) {
	for _, constraint := range []string{"none", "destination", "retention", "consent-origin"} {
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
				if err := core.Store.Commit(ctx, parent, &v1.Event{Envelope: env, Payload: &v1.Event_Steered{Steered: &v1.Steered{
					RunId: inv.GetRunId(), Input: model.TextBlocks("补充说明"),
				}}}); err != nil {
					t.Fatal(err)
				}
				if origins := parent.SessionTaintContext().ConsentOrigins; len(origins) != 1 || origins[0].BusinessLine != line {
					t.Fatalf("父级同意来源 %v", origins)
				}
			}
			if err := core.Store.Commit(ctx, parent, &v1.Event{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{
				RunId: inv.GetRunId(), Attempt: 1, CallId: inv.GetCallId(), NodeId: delegation.NodeID(cid), Deadline: inv.GetDeadline(),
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
			case "consent-origin":
				taint = policy.DeclareConsentLabels([]string{"consent:medical"}, "another")
			}
			rid := child.Delegated
			if err := core.Store.Commit(ctx, child,
				&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: rid, Attempt: 1}}},
				&v1.Event{Envelope: session.TaintEnvelope(child, taint), Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{
					RunId: rid, Attempt: 1, Content: model.TextBlocks("子任务结果"),
				}}},
				&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: rid, Attempt: 1}}},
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
			res := parent.History[len(parent.History)-1].GetToolResult()
			want := "子任务结果"
			if constraint != "none" {
				want = policy.ErrDenied.Error()
			}
			if res == nil || res.GetIsError() != (constraint != "none") || model.Text(res.GetContent()) != want {
				t.Fatalf("parent result: %v", res)
			}
		})
	}
}
