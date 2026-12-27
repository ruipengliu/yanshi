package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type staticAgents []capability.AgentInfo

func (a staticAgents) Agents(_, _ string) []capability.AgentInfo { return a }

// countingDir 统计 List 的次数。
type countingDir struct {
	node.Directory
	lists int
}

func (d *countingDir) List(ctx context.Context, scope node.Scope) ([]*node.Info, error) {
	d.lists++
	return d.Directory.List(ctx, scope)
}

// TestNodeListCached：同一 EndUser 的 Node 列表在 NodeCacheTTL 内只查一次，过期后重新查询并看到新登记的设备。
func TestNodeListCached(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	dir := &countingDir{Directory: node.NewMemDirectory(clk)}
	scope := node.Scope{BusinessLine: "bl", EndUser: "u"}
	register := func(id, label string) {
		t.Helper()
		if _, _, err := dir.Register(ctx, node.Info{NodeID: id, Scope: scope, Label: label, Kind: "phone",
			Capabilities: []*v2.CapabilitySpec{{Name: "read_file", Risk: v2.Risk_RISK_LOW, InputSchemaJson: `{"type":"object"}`}}}); err != nil {
			t.Fatal(err)
		}
	}
	register("n1", "phone")
	c := &capability.Catalog{Local: capability.NewRegistry(), Nodes: dir, NodeCacheTTL: 10 * time.Second, Clock: clk}
	target := capability.Target{Scope: scope, SessionID: "ses_v1_000_000_s"}
	tools := func() int {
		t.Helper()
		ts, err := c.Tools(ctx, target, []string{"device:*"})
		if err != nil {
			t.Fatal(err)
		}
		return len(ts)
	}
	first, second := tools(), tools()
	if first != 1 || second != 1 {
		t.Fatal("want one device tool")
	}
	if tool, err := c.Resolve(ctx, target, []string{"device:*"}, "phone__read_file"); err != nil || tool == nil {
		t.Fatalf("resolve = %v, %v", tool, err)
	}
	if dir.lists != 1 {
		t.Fatalf("listed nodes %d times within the TTL", dir.lists)
	}
	register("n2", "laptop")
	if tools() != 1 {
		t.Fatal("new device visible before the cache expired")
	}
	clk.Advance(10 * time.Second)
	if tools() != 2 || dir.lists != 2 {
		t.Fatalf("after TTL: lists %d", dir.lists)
	}
}

func TestStoredNodeRiskRequiresApproval(t *testing.T) {
	tgt := &target.Target{BusinessLine: "bl", ID: "main", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://decider.test"}, Capabilities: []string{"device:*"}}
	targets, err := target.NewRegistry(tgt)
	executionMust(t, err)
	for _, risk := range []v2.Risk{v2.Risk_RISK_UNSPECIFIED, v2.Risk(99)} {
		t.Run(risk.String(), func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			stores := wiring.Memory(clk)
			// 历史登记不会经过新连接的 Hello 校验。
			_, _, err := stores.Dir.Register(ctx, node.Info{NodeID: "n", Label: "pc",
				Scope:        node.Scope{BusinessLine: "bl", EndUser: "u"},
				Capabilities: []*v2.CapabilitySpec{{Name: "send", Risk: risk}}})
			executionMust(t, err)
			core := wiring.New(stores, wiring.Options{Clock: clk, Targets: targets})
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: tgt.ID})
			executionMust(t, err)
			sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("send"))
			executionMust(t, err)
			seedRunningExecution(t, core, sid, sub.ExecID)
			st, err := core.Service.Load(ctx, sid)
			executionMust(t, err)
			caps, err := runtime.ExecutionCapabilities(ctx, core.Catalog, st, tgt, core.Service.CurrentCapabilityScope)
			executionMust(t, err)
			if len(caps) != 1 || caps[0].GetCapabilityId() != "pc__send" {
				t.Fatalf("unexpected capabilities: %v", caps)
			}
			intent := makeBoundIntent(t, "send", v2.EffectKind_EFFECT_KIND_CAPABILITY, "pc__send",
				caps[0].GetCapabilityVersion(), "n", "node://n/send", map[string]any{})
			p, err := core.ResolveEffect(ctx, st, intent)
			executionMust(t, err)
			if p.AdapterID != effect.NodeAdapterID || p.AllowWithoutApproval {
				t.Errorf("adapter = %q, AllowWithoutApproval = %v", p.AdapterID, p.AllowWithoutApproval)
			}
			prop, err := core.Service.SubmitProposal(ctx, sid, &v2.Proposal{
				ProposalId: "p", ExecId: sub.ExecID, ExecEpoch: 1, ConsumedSeq: st.Seq,
				Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
				Intents: []*v2.EffectIntent{intent},
			}, nil)
			executionMust(t, err)
			row, err := stores.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: prop.GetEffectIdsByIntent()["send"]})
			executionMust(t, err)
			if row.DispatchStage != effect.AwaitingApproval {
				t.Fatalf("dispatch stage = %v, want awaiting approval", row.DispatchStage)
			}
		})
	}
}

// 设备与沙箱即使低风险、幂等，也不能把声明转换为只读证据。
func TestRoutedToolsHaveNoReadOnlyEvidence(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	dir := node.NewMemDirectory(clk)
	scope := node.Scope{BusinessLine: "bl", EndUser: "u"}
	spec := &v2.CapabilitySpec{Name: "read_file", Idempotent: true, Risk: v2.Risk_RISK_LOW, InputSchemaJson: `{"type":"object"}`}
	if _, _, err := dir.Register(ctx, node.Info{NodeID: "n1", Scope: scope, Label: "phone", Kind: "phone", Capabilities: []*v2.CapabilitySpec{spec}}); err != nil {
		t.Fatal(err)
	}
	cat := &capability.Catalog{
		Local:   capability.NewRegistry(capability.ClockNow(clk)),
		Nodes:   dir,
		Sandbox: &capability.SandboxTools{Specs: []*v2.CapabilitySpec{spec}, NodeID: func(string) string { return "sbx_s" }},
	}
	tools, err := cat.Tools(ctx, capability.Target{Scope: scope, SessionID: "ses_v1_000_000_s"}, []string{"clock_now", "device:*", "sandbox:*"})
	if err != nil {
		t.Fatal(err)
	}
	if len(tools) != 3 {
		t.Fatalf("tools = %v", tools)
	}
	for _, tool := range tools {
		if want := tool.Spec.Name == "clock_now"; tool.Spec.ReadOnly != want {
			t.Errorf("%s ReadOnly = %v, want %v", tool.Spec.Name, tool.Spec.ReadOnly, want)
		}
	}
}

// Catalog 与 MCP 的工具名会写进 Event，来源推导也必须能识别这些名称。
func TestToolNamesAndProvenance(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(0, 0))
	dir := node.NewMemDirectory(clk)
	scope := node.Scope{BusinessLine: "bl", EndUser: "u"}
	spec := &v2.CapabilitySpec{Name: "read_file", Risk: v2.Risk_RISK_LOW}
	if _, _, err := dir.Register(ctx, node.Info{NodeID: "n1", Scope: scope, Label: "phone", Capabilities: []*v2.CapabilitySpec{spec}}); err != nil {
		t.Fatal(err)
	}
	cat := capability.Catalog{
		Local:   capability.NewRegistry(capability.ClockNow(clk)),
		Nodes:   dir,
		Sandbox: &capability.SandboxTools{Specs: []*v2.CapabilitySpec{spec}, NodeID: sandbox.NodeID},
		Agents:  staticAgents{{Name: "helper"}},
	}
	tools, err := cat.Tools(ctx, capability.Target{Scope: scope, SessionID: "ses_v1_000_000_s"},
		[]string{"device:*", "sandbox:*", "agent:*", "clock_now"})
	if err != nil {
		t.Fatal(err)
	}
	longMCP := "mcp_crm__" + strings.Repeat("long_name_", 4) + "long_nam_14e9fc"
	want := map[string]struct {
		from       session.Provenance
		delegation bool
	}{
		"phone__read_file":   {from: session.FromExternal},
		"sandbox__read_file": {from: session.FromExternal},
		"agent__helper":      {from: session.FromExternal, delegation: true},
		"mcp_crm__Lookup":    {from: session.FromExternal},
		longMCP:              {from: session.FromExternal},
		"clock_now":          {},
	}
	names := []string{mcpcap.ToolName("crm", "Lookup"), mcpcap.ToolName("crm", strings.Repeat("long.name.", 8))}
	for _, tool := range tools {
		names = append(names, tool.Spec.Name)
	}
	for _, name := range names {
		w, ok := want[name]
		if !ok {
			t.Errorf("unexpected tool name %q", name)
			continue
		}
		delete(want, name)
		if capname.IsRouted(name) != (w.from == session.FromExternal) || capname.IsDelegation(name) != w.delegation {
			t.Errorf("%q: routed=%t, delegation=%t", name, capname.IsRouted(name), capname.IsDelegation(name))
		}
	}
	if len(want) != 0 {
		t.Errorf("missing tool names: %v", want)
	}
}
