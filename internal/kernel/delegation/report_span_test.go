package delegation

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func TestDelegatorWriteSpanOutcome(t *testing.T) {
	for _, tc := range []struct {
		name  string
		isErr bool
		want  string
	}{
		{name: "ok", isErr: false, want: "ok"},
		{name: "failed", isErr: true, want: "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			l := memlog.New()
			store := &session.Store{Log: l, Waking: l.Waking(memqueue.New(clk)), Clock: clk, IDs: ids.Sequential("sp")}
			ledger, proposals, memTx := effect.NewMemWithTx(clk, nil)
			arts := &artifact.Service{Meta: artifact.NewMemMeta(), Blobs: artifact.NewMemBlobs(), IDs: ids.Sequential("art"), Clock: clk}
			const sid, execID = "ses_v1_000_000_parent", "exec_1"
			key, err := effect.NewKey(store.IDs, sid)
			if err != nil {
				t.Fatal(err)
			}
			effID := key.EffectID
			hash, err := jcs.ParamsSHA256([]byte(`{}`))
			if err != nil {
				t.Fatal(err)
			}
			row, err := ledger.Create(ctx, effect.Effect{
				Key: key, ExecID: execID, AdapterID: effect.ChildExecutionAdapterID,
				CapabilityID: "cap", CapabilityVersion: "1", Recipient: "child", Resource: "res",
				ParamsSHA256: hash, ProjectionSHA256: hash, DispatchStage: effect.Ready,
				ReconcileUntil: clk.Now().Add(2 * time.Hour),
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ledger.MarkDispatchStarted(ctx, key, effect.Dispatch{
				ReconcileAt: clk.Now().Add(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}
			if err := store.Commit(ctx, &session.State{SessionID: sid},
				&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
					BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "a", Version: "1"},
				}}},
				&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
					ExecId: execID, BizVersion: "1", ExecEpoch: 1,
				}}},
				&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
					EffectId: effID, AdapterId: effect.ChildExecutionAdapterID, CapabilityVersion: "1",
					DeliveryNo: 1, DispatchEpoch: uint64(row.DispatchEpoch + 1), ParamsSha256: hash, Recipient: "child",
				}}},
			); err != nil {
				t.Fatal(err)
			}
			tracer, rec := tracing.NewRecorder()
			svc := &service.Service{
				Store:     store,
				Artifacts: arts,
				ExecutionDependencies: service.ExecutionDependencies{Effects: ledger, ExecutionTransaction: func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
					return memTx.Run(ctx, scope.SessionID, func(tx context.Context) error {
						return fn(tx, service.ExecutionStores{Store: store, Effects: ledger, Proposals: proposals})
					})
				}},
			}
			d := &Delegator{Service: svc, Tracer: tracer}
			if err := d.result(ctx, sid, execID, effID, "done", tc.isErr); err != nil {
				t.Fatal(err)
			}
			records := rec.Records()
			if len(records) != 1 {
				t.Fatalf("expected 1 span record, got %d", len(records))
			}
			fields := map[string]slog.Value{}
			records[0].Attrs(func(a slog.Attr) bool { fields[a.Key] = a.Value; return true })
			if got := fields[tracing.FieldOutcome].String(); got != tc.want {
				t.Fatalf("span outcome = %q, want %q", got, tc.want)
			}
		})
	}
}
