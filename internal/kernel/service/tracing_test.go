package service_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func TestBackgroundResultTracing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		adapter string
	}{
		{"node", effect.NodeAdapterID},
		{"delegation", effect.ChildExecutionAdapterID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Now().Add(-time.Hour))
			tracer, recorder := tracing.NewRecorder()
			reg, err := target.NewRegistry(&target.Target{
				BusinessLine: "bl", ID: "a", Version: "1", Default: true,
				Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
			})
			if err != nil {
				t.Fatal(err)
			}
			core := wiring.New(wiring.Memory(clk), wiring.Options{
				Clock:         clk,
				Targets:       reg,
				Blobs:         artifact.NewMemBlobs(),
				Observability: wiring.ObservabilityOptions{Tracer: tracer},
			})
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
			if err != nil {
				t.Fatal(err)
			}
			created, err := core.Service.Submit(ctx, sid, model.TextBlocks("private"))
			if err != nil {
				t.Fatal(err)
			}
			execID := created.ExecID
			key, err := effect.NewKey(core.Store.IDs, sid)
			if err != nil {
				t.Fatal(err)
			}
			effID := key.EffectID
			st, err := core.Service.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			hash, err := jcs.ParamsSHA256([]byte(`{}`))
			if err != nil {
				t.Fatal(err)
			}
			row, err := core.Stores.Effects.Create(ctx, effect.Effect{
				Key: key, ExecID: execID, AdapterID: tc.adapter,
				CapabilityID: "cap", CapabilityVersion: "1", Recipient: "device", Resource: "res",
				ParamsSHA256: hash, ProjectionSHA256: hash, DispatchStage: effect.Ready,
				ReconcileUntil: clk.Now().Add(2 * time.Hour),
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := core.Stores.Effects.MarkDispatchStarted(ctx, key, effect.Dispatch{
				ReconcileAt: clk.Now().Add(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}
			if err := core.Store.Commit(ctx, st,
				&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{
					ExecId: execID, ExecEpoch: 1, BizVersion: "v1",
				}}},
				&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
					EffectId: effID, AdapterId: tc.adapter, CapabilityVersion: "1",
					DeliveryNo: 1, DispatchEpoch: uint64(row.DispatchEpoch + 1), ParamsSha256: hash, Recipient: "device",
				}}},
			); err != nil {
				t.Fatal(err)
			}
			content := model.TextBlocks("private result")
			if tc.adapter == effect.ChildExecutionAdapterID {
				err = core.Service.DelegationResult(ctx, sid, execID, effID, content, false, nil)
			} else {
				err = core.Service.NodeResult(ctx, sid, execID, service.NodeEffectCallID(sid, effID), content, false)
			}
			if err != nil {
				t.Fatal(err)
			}
			var found map[string]slog.Value
			for _, rec := range recorder.Records() {
				attrs := make(map[string]slog.Value)
				rec.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value; return true })
				if attrs[tracing.FieldName].String() == "effect.reconcile" && attrs[tracing.FieldOutcome].String() == "ok" {
					found = attrs
					break
				}
			}
			if found == nil {
				t.Fatalf("missing effect.reconcile span in %v", recorder.Records())
			}
			if found[tracing.FieldTraceID].String() != tracing.TraceID(execID) ||
				found[tracing.FieldSession].String() != sid ||
				found[tracing.FieldExec].String() != execID ||
				found[tracing.FieldEffectID].String() != effID ||
				found[tracing.FieldExecEpoch].Uint64() != 1 ||
				found[tracing.FieldBizVersion].String() != "v1" {
				t.Fatalf("background reconcile span = %v", found)
			}
		})
	}
}
