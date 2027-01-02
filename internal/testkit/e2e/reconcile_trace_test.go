package e2e

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type tracePoller struct {
	executionPoller
	err     error
	attempt bool
}

func (p *tracePoller) Reconcile(ctx context.Context, _ effect.Effect) (*effect.Evidence, error) {
	p.attempt = tracing.FromContext(ctx).Is(tracing.EffectReconcileAttempt)
	return nil, p.err
}

func TestReconcileAttemptTraceWithoutReceipt(t *testing.T) {
	for outcome, pollErr := range map[string]error{
		"no_evidence": nil,
		"timeout":     errors.Join(context.DeadlineExceeded, errors.New(privateMarker)),
		"canceled":    errors.Join(context.Canceled, errors.New(privateMarker)),
		"error":       errors.New(privateMarker),
	} {
		t.Run(outcome, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			tracer, recorder, logger := captureTelemetry(t, "effect.reconcile.attempt")
			core := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, Observability: wiring.ObservabilityOptions{Tracer: tracer, Logger: logger}})
			gen := ids.Sequential("trace")
			sid, err := gen.Session("user")
			executionMust(t, err)
			seedExecution(ctx, t, core.Store, sid)
			key, err := effect.NewKey(gen, sid)
			executionMust(t, err)
			const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
			ledger := effect.NewLedger(core.Stores.Effects, clk, core.Stores.Deletions)
			_, err = ledger.Create(ctx, effect.Effect{
				Key: key, ExecID: "exec", AdapterID: "adapter", CapabilityID: "tool", CapabilityVersion: "v1",
				Recipient: "recipient", Resource: "resource", DispatchStage: effect.Ready,
				ParamsSHA256: digest, ProjectionSHA256: digest, ReconcileUntil: clk.Now().Add(time.Hour),
				ReconcileMode: v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
			})
			executionMust(t, err)
			_, err = ledger.MarkDispatchStarted(ctx, key, effect.Dispatch{ReconcileAt: clk.Now()})
			executionMust(t, err)
			poller := &tracePoller{err: pollErr}
			r := effect.Reconciler{
				Clock: clk, Effects: ledger, Adapter: poller,
				SessionStatus: core.Service.EffectSessionStatus, Tracer: core.Service.Tracer,
				OnOutcome: func(context.Context, effect.Effect, bool) {},
			}
			if err := r.Step(ctx, 1); !errors.Is(err, pollErr) || !poller.attempt {
				t.Fatalf("adapter attempt = %v, error = %v", poller.attempt, err)
			}
			records := recorder.Records()
			if len(records) != 1 {
				t.Fatalf("expected one attempt span, got %d", len(records))
			}
			attrs := map[string]slog.Value{}
			records[0].Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value; return true })
			if attrs[tracing.FieldName].String() != "effect.reconcile.attempt" || attrs[tracing.FieldOutcome].String() != outcome ||
				attrs[tracing.FieldBizVersion].String() != "v1" || attrs[tracing.FieldExecEpoch].Kind() != slog.KindUint64 ||
				attrs[tracing.FieldExecEpoch].Uint64() != 1 || attrs[tracing.FieldEffectID].String() != key.EffectID {
				t.Fatalf("attempt causal fields = %v", attrs)
			}
		})
	}
}

// slowReconcileSnapshots 记录适配器调用前每次读取收到的上下文。
type slowReconcileSnapshots struct {
	session.Snapshots
	reads []context.Context
}

func (s *slowReconcileSnapshots) Get(ctx context.Context, sid string) (*v1.SessionSnapshot, error) {
	s.reads = append(s.reads, ctx)
	time.Sleep(30 * time.Millisecond)
	return s.Snapshots.Get(ctx, sid)
}

type budgetProbe struct {
	effect.AdapterClient
	check func(context.Context)
}

func (p budgetProbe) Reconcile(ctx context.Context, _ effect.Effect) (*effect.Evidence, error) {
	p.check(ctx)
	return nil, nil
}

func (p budgetProbe) Dispatch(ctx context.Context, _ effect.Effect) (*effect.Evidence, error) {
	p.check(ctx)
	return nil, nil
}

func TestTracingPreservesAdapterBudgetWithSlowSnapshots(t *testing.T) {
	for _, name := range []string{"poll", "dispatch", "poll_then_dispatch"} {
		dispatch := name != "poll"
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			wantDeadline, _ := ctx.Deadline()
			for _, enabled := range []bool{false, true} {
				clk := clock.NewFake(time.Unix(1700000000, 0))
				var tracer *tracing.Tracer
				if enabled {
					tracer, _ = tracing.NewRecorder()
				}
				stores := wiring.Memory(clk)
				core := wiring.New(stores, wiring.Options{Clock: clk, Observability: wiring.ObservabilityOptions{Tracer: tracer}})
				slow := &slowReconcileSnapshots{Snapshots: core.Store.Snapshots}
				gen := ids.Sequential("trace-budget")
				sid, err := gen.Session("user")
				executionMust(t, err)
				seedExecution(ctx, t, core.Store, sid)
				core.Store.Snapshots = slow
				key, err := effect.NewKey(gen, sid)
				executionMust(t, err)
				const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
				row := effect.Effect{
					Key: key, ExecID: "exec", AdapterID: "adapter", CapabilityID: "tool", CapabilityVersion: "v1",
					Recipient: "recipient", Resource: "resource", DispatchStage: effect.Ready,
					ParamsSHA256: digest, ProjectionSHA256: digest, ReconcileUntil: clk.Now().Add(time.Hour),
					ReconcileMode: v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
				}
				if dispatch {
					row.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
					row.IdempotencyWindowSeconds = 60
					if name == "dispatch" {
						row.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_NONE
					}
				}
				// 此用例只测调用预算，披露策略由独立用例覆盖。
				ledger := effect.NewLedger(stores.Effects, clk, stores.Deletions)
				_, err = ledger.Create(ctx, row)
				executionMust(t, err)
				_, err = ledger.MarkDispatchStarted(ctx, key, effect.Dispatch{ReconcileAt: clk.Now()})
				executionMust(t, err)
				var calls int
				r := effect.Reconciler{
					Clock: clk, Effects: ledger, StartRetry: ledger.MarkDispatchStarted, Tracer: tracer, SessionStatus: core.Service.EffectSessionStatus,
					OnOutcome: func(context.Context, effect.Effect, bool) {},
					Adapter: budgetProbe{check: func(callCtx context.Context) {
						calls++
						wantReads, spanName := 1, tracing.EffectReconcileAttempt
						switch name {
						case "dispatch":
							wantReads, spanName = 3, tracing.EffectDispatch
						case "poll_then_dispatch":
							if calls == 2 {
								wantReads, spanName = 3, tracing.EffectDispatch
							}
						}
						got, ok := callCtx.Deadline()
						if !ok || !got.Equal(wantDeadline) || callCtx.Err() != nil {
							t.Fatalf("tracing=%v: adapter deadline=%v, want %v, err=%v", enabled, got, wantDeadline, callCtx.Err())
						}
						if active := tracing.FromContext(callCtx).Is(spanName); active != enabled {
							t.Fatalf("tracing=%v: adapter received span=%v", enabled, active)
						}
						if len(slow.reads) != wantReads {
							t.Fatalf("tracing=%v: storage reads=%d, want %d", enabled, len(slow.reads), wantReads)
						}
						for _, readCtx := range slow.reads {
							if readCtx != ctx {
								t.Fatal("storage was read under the adapter budget")
							}
						}
					}},
				}
				executionMust(t, r.Step(ctx, 1))
				want := 1
				if name == "poll_then_dispatch" {
					want = 2
				}
				if calls != want {
					t.Fatalf("tracing=%v: got %d calls, want %d", enabled, calls, want)
				}
			}
		})
	}
}
