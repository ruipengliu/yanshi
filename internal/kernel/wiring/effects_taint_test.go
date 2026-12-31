package wiring

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func TestExternalReceiptTaintAndApproval(t *testing.T) {
	for _, delivery := range []string{"online", "late"} {
		for _, next := range []string{"gated", "exempt", "reply", "blocked"} {
			t.Run(delivery+"/"+next, func(t *testing.T) {
				ctx := t.Context()
				reg := registration()
				reg.ApprovalMode = ApprovalModeTaintGated
				if next == "exempt" || next == "blocked" {
					reg.ApprovalMode = ApprovalModeExempt
				}
				if next == "blocked" {
					reg.Spec.AllowedDataLabels = nil
				}
				k, st, in := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, reg), Blobs: artifact.NewMemBlobs()})
				key, err := effect.NewKey(k.Store.IDs, st.SessionID)
				adapterMust(t, err)
				hash, err := jcs.ParamsSHA256([]byte("{}"))
				adapterMust(t, err)
				_, err = k.Stores.Effects.Create(ctx, effect.Effect{
					Key: key, ExecID: "exec", AdapterID: effect.NodeAdapterID, CapabilityID: "read", CapabilityVersion: "1",
					Recipient: "device", Resource: "notes", ParamsSHA256: hash, ProjectionSHA256: hash,
					DispatchStage: effect.Ready, ReconcileUntil: k.now().Add(time.Hour),
				})
				adapterMust(t, err)
				row, err := k.Stores.Effects.MarkDispatchStarted(ctx, key, effect.Dispatch{ReconcileAt: k.now().Add(time.Minute)})
				adapterMust(t, err)
				adapterMust(t, k.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
					EffectId: key.EffectID, AdapterId: effect.NodeAdapterID, CapabilityVersion: "1", Recipient: row.Recipient,
					DispatchEpoch: uint64(row.DispatchEpoch), DeliveryNo: 1, ParamsSha256: hash,
				}}}))
				if st.SessionTaintContext().Untrusted() {
					t.Fatal("回执前已有外部污点")
				}
				res := &v1.InvokeResult{
					CallId:  service.NodeEffectCallID(st.SessionID, key.EffectID),
					Content: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "external result"}}}},
				}
				if delivery == "online" {
					err = k.Service.NodeReceipt(ctx, st.SessionID, row.ExecID, res)
				} else {
					err = k.Service.LateNodeResult(ctx, "user", row.Recipient, res)
				}
				adapterMust(t, err)
				st, err = k.Service.Load(ctx, st.SessionID)
				adapterMust(t, err)
				taint := st.SessionTaintContext()
				if taint.Provenance != v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED || !slices.Contains(taint.Labels, policy.UntrustedExternal) {
					t.Fatalf("外部回执的来源或标签缺失: %+v", taint)
				}
				if next == "reply" {
					in.Kind, in.CapabilityId, in.Recipient, in.Resource = v1.EffectKind_EFFECT_KIND_OUTPUT, "output", "user", "output://user/reply"
					in.ParamsJson = []byte(`{"text":"ok"}`)
					hash, err := jcs.ParamsSHA256(in.ParamsJson)
					adapterMust(t, err)
					in.SafetyProjection = &v1.SafetyProjection{Recipient: "user", PayloadSha256: hash, Texts: []string{"ok"}}
				}
				proposed, err := submitAdapter(ctx, k, st, in)
				if next == "blocked" {
					if !errors.Is(err, policy.ErrDenied) {
						t.Fatalf("未拒绝不接纳外部污点的目的端: %v", err)
					}
					return
				}
				adapterMust(t, err)
				want := effect.Ready
				if next == "gated" {
					want = effect.AwaitingApproval
				}
				if proposed.DispatchStage != want {
					t.Fatalf("后续派发阶段 = %v, want %v", proposed.DispatchStage, want)
				}
			})
		}
	}
}
