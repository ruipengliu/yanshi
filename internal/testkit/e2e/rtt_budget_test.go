package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

type rttTracer struct {
	mu  sync.Mutex
	ops []string
}

func (tr *rttTracer) reset() {
	tr.mu.Lock()
	tr.ops = tr.ops[:0]
	tr.mu.Unlock()
}

func (tr *rttTracer) snapshot() (int, []string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	cp := append([]string(nil), tr.ops...)
	return len(cp), cp
}

func (tr *rttTracer) record(op string) {
	op = strings.Join(strings.Fields(op), " ")
	if len(op) > 120 {
		op = op[:120] + "..."
	}
	tr.mu.Lock()
	tr.ops = append(tr.ops, op)
	tr.mu.Unlock()
}

func (tr *rttTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	tr.record("Q: " + data.SQL)
	return ctx
}

func (tr *rttTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (tr *rttTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	first := ""
	if data.Batch != nil && len(data.Batch.QueuedQueries) > 0 {
		first = data.Batch.QueuedQueries[0].SQL
	}
	tr.record(fmt.Sprintf("BATCH(%d): %s", data.Batch.Len(), first))
	return ctx
}

func (tr *rttTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (tr *rttTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func newTracedRTTCore(t *testing.T, decide orchestrator.DecideFunc) (*wiring.Kernel, *rttTracer, string, string) {
	t.Helper()
	pgtest.DSN(t)
	ctx := t.Context()
	origPool, notifier := pgtest.Fresh(t)
	deadline := time.Now().Add(5 * time.Second)
	for !notifier.Ready() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !notifier.Ready() {
		t.Fatal("pg notifier did not become ready in time")
	}
	tracer := &rttTracer{}
	cfg := origPool.Config()
	cfg.ConnConfig.Tracer = tracer
	tracedPool, err := pgxpool.NewWithConfig(ctx, cfg)
	executionMust(t, err)
	t.Cleanup(tracedPool.Close)
	// 预先借用连接完成建连与启动查询，避免连接池冷启动噪声混入热路径 RTT。
	executionMust(t, tracedPool.Ping(ctx))

	clk := clock.Real{}
	mux := v2DecideMux(decide)
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	targets, err := target.NewRegistry(&target.Target{
		BusinessLine: "biz",
		ID:           "companion",
		Version:      "1",
		Decider:      target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
	})
	executionMust(t, err)
	stores := pgwiring.Postgres(tracedPool, notifier, clk)
	core := wiring.New(stores, wiring.Options{
		Clock:      clk,
		IDs:        ids.Sequential,
		Targets:    targets,
		Blobs:      artifact.NewMemBlobs(),
		HTTPClient: hc,
	})
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("hello"))
	executionMust(t, err)
	// 等待 WarmTopic/WarmChannel(TopicEvents) 的 LISTEN 生效，确保后续 NoteCommitted 可消除异步 NOTIFY 竞态。
	evCh := notifier.Channel(pg.TopicEvents, sid)
	listenDeadline := time.Now().Add(5 * time.Second)
	for !notifier.Listening(evCh) && time.Now().Before(listenDeadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if !notifier.Listening(evCh) {
		t.Fatalf("pg notifier did not start listening on %q in time", evCh)
	}
	return core, tracer, sid, sub.ExecID
}

func formatOps(ops []string) string {
	var b strings.Builder
	for i, op := range ops {
		fmt.Fprintf(&b, "\n  %2d. %s", i+1, op)
	}
	return b.String()
}

func TestWorkerTurnPostgresRTTBudget(t *testing.T) {
	t.Run("pure_proposal", func(t *testing.T) {
		core, tracer, sid, execID := newTracedRTTCore(t, func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
			return &v2.Proposal{
				ProposalId:       "prop-" + req.GetExecId(),
				ExecId:           req.GetExecId(),
				ExecEpoch:        req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq:      req.GetFactsThrough(),
				Barrier:          v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}, nil
		})
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		tracer.reset()
		for i := range 3 {
			did, err := w.Step(t.Context())
			if err != nil {
				t.Fatalf("step %d failed: %v", i+1, err)
			}
			if !did {
				t.Fatalf("step %d did not run work", i+1)
			}
		}
		rtts, ops := tracer.snapshot()
		t.Logf("pure_proposal 3-step RTTs = %d%s", rtts, formatOps(ops))
		if rtts > 10 {
			t.Fatalf("pure_proposal Worker turn used %d Postgres RTTs, want <= 10:%s", rtts, formatOps(ops))
		}
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		exec := st.Executions.Get(execID)
		if exec == nil || exec.Status != session.ExecutionDone {
			t.Fatalf("unexpected execution state: %+v", exec)
		}
	})

	t.Run("output_proposal", func(t *testing.T) {
		core, tracer, sid, execID := newTracedRTTCore(t, func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
			return &v2.Proposal{
				ProposalId:       "prop-" + req.GetExecId(),
				ExecId:           req.GetExecId(),
				ExecEpoch:        req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq:      req.GetFactsThrough(),
				Barrier:          v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				Intents:          []*v2.EffectIntent{makeOutputIntent(t, "reply-1", "user", "hello from yanshi")},
			}, nil
		})
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		tracer.reset()
		for i := range 3 {
			did, err := w.Step(t.Context())
			if err != nil {
				t.Fatalf("step %d failed: %v", i+1, err)
			}
			if !did {
				t.Fatalf("step %d did not run work", i+1)
			}
		}
		rtts, ops := tracer.snapshot()
		t.Logf("output_proposal 3-step RTTs = %d%s", rtts, formatOps(ops))
		if rtts > 16 {
			t.Fatalf("output_proposal Worker turn used %d Postgres RTTs, want <= 16:%s", rtts, formatOps(ops))
		}
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		exec := st.Executions.Get(execID)
		if exec == nil || exec.Status != session.ExecutionDone || len(exec.PendingEffectIDs(st)) != 0 {
			t.Fatalf("unexpected execution state: %+v", exec)
		}
	})

	t.Run("submit_and_deliver_breakdown", func(t *testing.T) {
		core, tracer, sid, execID := newTracedRTTCore(t, func(_ context.Context, _ *v2.DecideRequest) (*v2.Proposal, error) {
			return nil, fmt.Errorf("unused")
		})
		// 仅执行 Step #1 完成 Claim + Load + ExecutionStarted。
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		did, err := w.Step(t.Context())
		executionMust(t, err)
		if !did {
			t.Fatal("step 1 did not run")
		}
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		exec := st.Executions.Get(execID)
		proposal := &v2.Proposal{
			ProposalId:       "prop-" + execID,
			ExecId:           execID,
			ExecEpoch:        exec.ExecEpoch,
			ExpectedStateRev: exec.StateRev,
			ConsumedSeq:      st.Seq,
			Barrier:          v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			Intents:          []*v2.EffectIntent{makeOutputIntent(t, "reply-1", "user", "hello breakdown")},
		}
		tracer.reset()
		_, write, err := core.Service.SubmitProposalWithState(t.Context(), st, proposal, nil)
		if err != nil {
			t.Fatalf("SubmitProposalWithState failed: %v", err)
		}
		subRTTs, subOps := tracer.snapshot()
		t.Logf("SubmitProposalWithState RTTs = %d%s", subRTTs, formatOps(subOps))
		if subRTTs > 6 {
			t.Fatalf("SubmitProposalWithState used %d RTTs, want <= 6:%s", subRTTs, formatOps(subOps))
		}

		tracer.reset()
		handled, _, err := core.DispatchPendingEffectWithEvents(t.Context(), st, execID, write)
		if err != nil || !handled {
			t.Fatalf("DispatchPendingEffectWithEvents handled=%v err=%v", handled, err)
		}
		delRTTs, delOps := tracer.snapshot()
		t.Logf("DispatchPendingEffectWithEvents RTTs = %d%s", delRTTs, formatOps(delOps))
		if delRTTs > 7 {
			t.Fatalf("DispatchPendingEffectWithEvents used %d RTTs, want <= 7:%s", delRTTs, formatOps(delOps))
		}
	})
}
