package wiring

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func TestRequireControlledDispatch(t *testing.T) {
	ctx := t.Context()
	catalog, err := NewStaticAdapterCatalog(registration())
	adapterMust(t, err)
	k, st, _ := adapterKernel(t, Options{AdapterCatalog: catalog})
	security := &k.opts.Security
	security.RequireControlledDispatch = true
	security.KernelKeys = nil
	row := effect.Effect{Key: effect.Key{SessionID: st.SessionID, EffectID: "effect"}, ExecID: "exec", Recipient: "pc", ReconcileUntil: k.now().Add(time.Minute)}
	tool := capability.Tool{Capability: "read", Spec: capability.Spec{Risk: v1.Risk_RISK_LOW, ReadOnly: true}}
	blocked := func(err error) {
		t.Helper()
		if !errors.Is(err, service.ErrExecutionConfiguration) {
			t.Fatalf("应拒绝裸调用: %v", err)
		}
	}
	client := &bareRecorder{}
	row.AdapterID = "booking"
	_, err = k.dispatchCustomAdapter(ctx, client, row)
	blocked(err)
	if client.calls != 0 {
		t.Fatal("裸适配器被调用")
	}
	row.AdapterID = effect.NodeAdapterID
	register := func(readOnly bool, risk v1.Risk) {
		t.Helper()
		_, _, err := k.Hub.Dir.Register(ctx, node.Info{Scope: node.Scope{BusinessLine: "biz", EndUser: "user"}, NodeID: "pc", Label: "desktop",
			Capabilities: []*v1.CapabilitySpec{{Name: "read", Risk: risk, ReadOnly: proto.Bool(readOnly)}}})
		adapterMust(t, err)
	}
	register(true, v1.Risk_RISK_LOW)
	blocked(k.sendReceiver(ctx, st, row, tool))
	security.RequireControlledDispatch = false
	row.ApprovalProofID = "proof"
	blocked(k.sendReceiver(ctx, st, row, tool))
	row.ApprovalProofID = ""
	tool.Spec.Risk = v1.Risk_RISK_HIGH
	register(true, v1.Risk_RISK_HIGH)
	blocked(k.sendReceiver(ctx, st, row, tool))
	register(true, v1.Risk_RISK_LOW)
	tool.Spec.Risk = v1.Risk_RISK_LOW
	adapterMust(t, k.sendReceiver(ctx, st, row, tool))
	items, _, err := k.Hub.Inbox.PendingItems(ctx, "user", "pc")
	adapterMust(t, err)
	if len(items) != 1 || items[0].GetInvoke() == nil {
		t.Fatal("非受控低风险开发模式应派发裸 Invoke")
	}

	k.Hub = nil
	row.AdapterID = effect.NodeAdapterID
	blocked(k.sendControlled(ctx, st, row, tool))
}
