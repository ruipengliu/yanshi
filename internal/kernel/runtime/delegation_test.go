package runtime_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type namedCap string

func (c namedCap) Spec() capability.Spec {
	return capability.Spec{Name: string(c), Risk: v1.Risk_RISK_LOW}
}
func (namedCap) Invoke(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
	return nil, nil
}

func TestExecutionCapabilityScopeNarrowing(t *testing.T) {
	ctx := t.Context()
	catalog := &capability.Catalog{Local: capability.NewRegistry(namedCap("read"), namedCap("write"))}
	tgt := &target.Target{BusinessLine: "bl", ID: "child", Version: "1", Capabilities: []string{"read", "write"}}
	readVer := capability.ToolVersion(capability.Tool{Spec: namedCap("read").Spec()})
	st := &session.State{
		SessionID: "ses_v1_000_000_s",
		Target:    &v1.TargetRef{TargetId: "child", Version: "1"},
		Created:   &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"},
	}
	st.CreatedEnvelope = session.TaintEnvelope(st, policy.TaintContext{
		RestrictCapabilities: true,
		CapabilityScope:      []*v1.CapabilityVersion{readVer},
	})
	tools, err := authority.DispatchableExecutionTools(ctx, catalog, st, tgt, nil)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Spec.Name)
	}
	if !slices.Equal(names, []string{"read"}) {
		t.Fatalf("filtered tools = %v, want [read]", names)
	}
	summaries, err := authority.ExecutionCapabilities(ctx, catalog, st, tgt, nil)
	if err != nil || len(summaries) != 1 || summaries[0].GetCapabilityId() != "read" {
		t.Fatalf("summaries = %+v, err = %v", summaries, err)
	}
}

func TestDispatchableExecutionToolsEmptyScope(t *testing.T) {
	ctx := t.Context()
	catalog := &capability.Catalog{Local: capability.NewRegistry(namedCap("read"))}
	tgt := &target.Target{Capabilities: []string{"read"}}
	st := &session.State{Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
	svc := &service.Service{}
	tools, err := authority.DispatchableExecutionTools(ctx, catalog, st, tgt, svc.CurrentCapabilityScope)
	if err != nil || len(tools) != 1 || tools[0].Spec.Name != "read" {
		t.Fatalf("unrestricted tools = %v, %v", tools, err)
	}
	svc.CapabilityScope = func(context.Context, *session.State) ([]*v1.CapabilityVersion, error) {
		return nil, nil
	}
	tools, err = authority.DispatchableExecutionTools(ctx, catalog, st, tgt, svc.CurrentCapabilityScope)
	if err != nil || len(tools) != 0 {
		t.Fatalf("tools with empty authorization = %v, %v", tools, err)
	}
}

func TestDelegationLimitsDepthAndFanout(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	reg, err := target.NewRegistry(
		&target.Target{
			BusinessLine: "bl", ID: "parent", Version: "1", Default: true,
			Decider:    target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
			Delegation: target.DelegationBounds{MaxDepth: 2, MaxFanout: 1},
		},
		&target.Target{
			BusinessLine: "bl", ID: "child", Version: "1", Default: true,
			Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, Targets: reg})
	submitChild := func(sid, execID, intentID string) error {
		st, err := k.Service.Load(ctx, sid)
		if err != nil {
			return err
		}
		if err := k.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: execID, BizVersion: "1", ExecEpoch: 1,
		}}}); err != nil {
			return err
		}
		params := []byte(`{"target":"child","task":"work"}`)
		sum := sha256.Sum256(params)
		_, err = k.Service.SubmitProposal(ctx, sid, &v1.Proposal{
			ProposalId: "p_" + intentID, ExecId: execID, ExecEpoch: 1, ConsumedSeq: st.Seq,
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
			Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
			Intents: []*v1.EffectIntent{{
				IntentId: intentID, Kind: v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
				CapabilityId: "child", CapabilityVersion: "1", Recipient: "child", Resource: "child", ParamsJson: params,
				SafetyProjection: &v1.SafetyProjection{Recipient: "child", PayloadSha256: hex.EncodeToString(sum[:])},
			}},
		}, nil)
		return err
	}

	top, err := k.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "parent"})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := k.Service.Submit(ctx, top, rtTextBlocks("root"))
	if err != nil {
		t.Fatal(err)
	}
	if err := submitChild(top, sub.ExecID, "c1"); err != nil {
		t.Fatalf("first child within fanout=1 failed: %v", err)
	}
	st, _ := k.Service.Load(ctx, top)
	params := []byte(`{"target":"child","task":"work2"}`)
	sum := sha256.Sum256(params)
	_, err = k.Service.SubmitProposal(ctx, top, &v1.Proposal{
		ProposalId: "p_c2", ExecId: sub.ExecID, ExecEpoch: 1, ExpectedStateRev: st.Executions.Get(sub.ExecID).StateRev, ConsumedSeq: st.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		Intents: []*v1.EffectIntent{{
			IntentId: "c2", Kind: v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
			CapabilityId: "child", CapabilityVersion: "1", Recipient: "child", Resource: "child", ParamsJson: params,
			SafetyProjection: &v1.SafetyProjection{Recipient: "child", PayloadSha256: hex.EncodeToString(sum[:])},
		}},
	}, nil)
	if !errors.Is(err, service.ErrInvalid) || !strings.Contains(err.Error(), "fanout") {
		t.Fatalf("expected fanout limit error, got %v", err)
	}

	deep, err := k.Service.Create(ctx, service.CreateRequest{
		BusinessLine: "bl", EndUser: "u", TargetID: "parent",
		Parent: &v1.ParentRef{SessionId: top, ExecId: sub.ExecID, EffectId: "c1", Ancestors: []*v1.TargetRef{{TargetId: "parent", Version: "1"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	deepSub, err := k.Service.Submit(ctx, deep, rtTextBlocks("nested"))
	if err != nil {
		t.Fatal(err)
	}
	if err := submitChild(deep, deepSub.ExecID, "c3"); !errors.Is(err, service.ErrInvalid) || !strings.Contains(err.Error(), "depth") {
		t.Fatalf("expected depth limit error, got %v", err)
	}
}
