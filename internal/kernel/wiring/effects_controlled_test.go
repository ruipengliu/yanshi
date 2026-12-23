package wiring

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

func legacyDispatchCount(t *testing.T) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	adapterMust(t, err)
	for _, family := range families {
		if family.GetName() != "yanshi_legacy_path_hits_total" {
			continue
		}
		for _, m := range family.Metric {
			if m.Label[0].GetValue() == "controlled_dispatch_legacy" {
				return m.GetCounter().GetValue()
			}
		}
	}
	t.Fatal("缺少兼容路径指标")
	return 0
}

func TestRequireControlledDispatch(t *testing.T) {
	ctx := t.Context()
	catalog, err := NewStaticAdapterCatalog(registration())
	adapterMust(t, err)
	k, st, _ := adapterKernel(t, Options{AdapterCatalog: catalog})
	security := &k.opts.Security
	security.RequireControlledDispatch = true
	security.KernelKeys = nil
	if !k.ControllerConfig("ctl", nil, nil).RequireControlled {
		t.Fatal("无密钥时沙箱未强制受控")
	}
	row := effect.Effect{Key: effect.Key{SessionID: st.SessionID, EffectID: "effect"}, ExecID: "exec", Recipient: "pc", ReconcileUntil: k.now().Add(time.Minute)}
	tool := capability.Tool{Capability: "read", Spec: capability.Spec{Risk: v2.Risk_RISK_LOW, ReadOnly: true}}
	blocked := func(err error) {
		t.Helper()
		if !errors.Is(err, service.ErrExecutionConfiguration) {
			t.Fatalf("应拒绝裸调用: %v", err)
		}
	}
	before := legacyDispatchCount(t)
	row.AdapterID = effect.SandboxAdapterID
	security.LegacyReadOnlyDispatch = true
	blocked(k.sendReceiver(ctx, st, row, tool))
	security.RequireControlledDispatch = false
	row.ApprovalProofID = "proof"
	blocked(k.sendReceiver(ctx, st, row, tool))
	row.ApprovalProofID = ""
	security.RequireControlledDispatch = true
	client := &bareRecorder{}
	for _, id := range []string{"booking", effect.ThirdPartyA2AAdapterID} {
		row.AdapterID = id
		_, err := k.dispatchCustomAdapter(ctx, client, row)
		blocked(err)
	}
	if client.calls != 0 {
		t.Fatal("裸适配器被调用")
	}
	row.AdapterID = effect.NodeAdapterID
	register := func(readOnly bool, risk v2.Risk) {
		t.Helper()
		_, _, err := k.Hub.Dir.Register(ctx, node.Info{Scope: node.Scope{BusinessLine: "biz", EndUser: "user"}, NodeID: "pc", Label: "desktop",
			Capabilities: []*v2.CapabilitySpec{{Name: "read", Risk: risk, ReadOnly: proto.Bool(readOnly)}}})
		adapterMust(t, err)
	}
	register(true, v2.Risk_RISK_LOW)
	security.LegacyReadOnlyDispatch = false
	blocked(k.sendReceiver(ctx, st, row, tool))
	security.LegacyReadOnlyDispatch = true
	row.ApprovalProofID = "proof"
	blocked(k.sendReceiver(ctx, st, row, tool))
	row.ApprovalProofID = ""
	register(false, v2.Risk_RISK_LOW)
	blocked(k.sendReceiver(ctx, st, row, tool))
	register(true, v2.Risk_RISK_HIGH)
	blocked(k.sendReceiver(ctx, st, row, tool))
	register(true, v2.Risk_RISK_LOW)
	tool.Spec.Risk = v2.Risk_RISK_HIGH
	blocked(k.sendReceiver(ctx, st, row, tool))
	tool.Spec.Risk = v2.Risk_RISK_LOW
	adapterMust(t, k.sendReceiver(ctx, st, row, tool))
	items, _, err := k.Hub.Inbox.PendingItems(ctx, "user", "pc")
	adapterMust(t, err)
	if len(items) != 1 || items[0].GetLegacyInvoke() == nil || legacyDispatchCount(t)-before != 1 {
		t.Fatal("只允许一次低风险只读兼容派发")
	}

	k.Dispatch = nil
	row.AdapterID = effect.SandboxAdapterID
	blocked(k.sendControlled(ctx, st, row, tool))
	k.Hub = nil
	row.AdapterID = effect.NodeAdapterID
	blocked(k.sendControlled(ctx, st, row, tool))
}

func TestMCPReadOnlyDispatch(t *testing.T) {
	k, st, _ := adapterKernel(t, Options{Blobs: artifact.NewMemBlobs()})
	security := &k.opts.Security
	security.RequireControlledDispatch = true
	row := effect.Effect{Key: effect.Key{SessionID: st.SessionID, EffectID: "effect"}, AdapterID: effect.CapabilityAdapterID}
	calls := 0
	tool := capability.Tool{Spec: capability.Spec{Name: "mcp_crm__read", Risk: v2.Risk_RISK_LOW, ReadOnly: true},
		Local: capability.Func{Fn: func(context.Context, capability.Invocation) ([]*v2.ContentBlock, error) {
			calls++
			return nil, nil
		}}}
	before := legacyDispatchCount(t)
	check := func(allowed bool) {
		t.Helper()
		_, err := k.invokeCatalog(t.Context(), st, tool, "exec", row)
		if allowed {
			adapterMust(t, err)
		} else if !errors.Is(err, service.ErrExecutionConfiguration) {
			t.Fatalf("应拒绝裸调用: %v", err)
		}
	}
	check(false)
	security.KernelKeys = nil
	check(false)
	security.LegacyReadOnlyDispatch = true
	row.ApprovalProofID = "proof"
	check(false)
	row.ApprovalProofID = ""
	tool.Spec.ReadOnly = false
	check(false)
	tool.Spec.ReadOnly = true
	tool.Spec.Risk = v2.Risk_RISK_HIGH
	check(false)
	tool.Spec.Risk = v2.Risk_RISK_LOW
	check(true)
	if calls != 1 || legacyDispatchCount(t)-before != 1 {
		t.Fatalf("兼容调用次数 %d", calls)
	}
}
