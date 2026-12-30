package e2e

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

// 子进程只查询首投回执。写入事务内的效果和回执后暂停，父进程在提交前终止它。
func TestReceiptWriterProcess(t *testing.T) {
	schema := os.Getenv("YANSHI_RECEIPT_TEST_SCHEMA")
	if schema == "" {
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	at, err := time.Parse(time.RFC3339Nano, os.Getenv("YANSHI_RECEIPT_TEST_TIME"))
	goldenMust(t, err)
	pool, err := pg.Open(ctx, pgtest.DSN(t), schema)
	goldenMust(t, err)
	defer pool.Close()
	clk := clock.NewFake(at)
	ledger, _ := pgeffect.New(pool, clk, nil)
	client, err := httpadapter.New(goldenAdapter, os.Getenv("YANSHI_RECEIPT_TEST_ENDPOINT"), "", nil)
	goldenMust(t, err)
	r := effect.Reconciler{
		Clock: clk, Effects: ledger, Adapter: client,
		SessionStatus: func(context.Context, effect.Effect) (effect.SessionStatus, error) {
			return effect.SessionStatus{Open: true}, nil
		},
		OnOutcome: func(context.Context, effect.Effect, bool) { t.Fatal("unexpected commit") },
		RecordEvidence: func(ctx context.Context, ev effect.Evidence) error {
			return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				row, inserted, err := ledger.RecordEvidence(pgeffect.WithTx(ctx, pool, tx), ev)
				if err != nil {
					return err
				}
				if !inserted || row.OutcomeKnowledge != effect.Succeeded {
					return effect.ErrTransition
				}
				fmt.Println("receipt-written")
				<-ctx.Done()
				return ctx.Err()
			})
		},
	}
	goldenMust(t, r.Step(ctx, 1))
	t.Fatal("did not reach the uncommitted receipt")
}

func TestReceiptCrashBeforeCommit(t *testing.T) {
	pool, notifier := pgtest.Fresh(t)
	g := newGoldenPathWithStores(t, v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID, func(clk clock.Clock) wiring.Stores {
		return pgwiring.Postgres(pool, notifier, clk)
	})
	p := g.approveTransfer(time.Minute)
	g.loseFirstReply(p, false)
	g.consumeWake()
	g.clk.Advance(5 * time.Second)
	sent := g.row(p)
	var polls atomic.Int32
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var lookup v2.ReconcileRequest
		body, err := io.ReadAll(io.LimitReader(req.Body, 4096))
		if err != nil || req.Method != "POST" || req.URL.Path != httpadapter.HTTPPrefix+"reconcile" || proto.Unmarshal(body, &lookup) != nil ||
			lookup.EffectId != sent.EffectID || lookup.DispatchEpoch != uint64(sent.DispatchEpoch) || lookup.CapabilityId != sent.CapabilityID || lookup.CapabilityVersion != sent.CapabilityVersion {
			t.Error("lookup changed dispatch identity")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		polls.Add(1)
		ev := g.receiver.receipt(lookup.EffectId)
		reply, err := proto.Marshal(&v2.ReconcileResponse{Evidence: &v2.AdapterEvidence{
			ReceiverReceiptId: ev.ReceiverReceiptID, OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}})
		if err != nil || ev.Outcome != effect.Succeeded {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(reply)
	}))
	defer peer.Close()
	var schema string
	goldenMust(t, pool.QueryRow(g.ctx, "SELECT current_schema()").Scan(&schema))
	child := exec.CommandContext(g.ctx, os.Args[0], "-test.run=^TestReceiptWriterProcess$")
	child.Env = append(os.Environ(), "YANSHI_RECEIPT_TEST_SCHEMA="+schema, "YANSHI_RECEIPT_TEST_ENDPOINT="+peer.URL,
		"YANSHI_RECEIPT_TEST_TIME="+g.clk.Now().Format(time.RFC3339Nano))
	stdout, err := child.StdoutPipe()
	goldenMust(t, err)
	child.Stderr = os.Stderr
	goldenMust(t, child.Start())
	defer func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	ready := bufio.NewScanner(stdout)
	if !ready.Scan() || ready.Text() != "receipt-written" {
		t.Fatal("receipt writer did not reach the commit boundary")
	}
	goldenMust(t, child.Process.Kill())
	if err := child.Wait(); err == nil || child.ProcessState.Success() {
		t.Fatal("writer exited normally")
	}
	receipts := func() int {
		t.Helper()
		var count int
		goldenMust(t, pool.QueryRow(g.ctx, "SELECT count(*) FROM effect_receipts WHERE session_id=$1 AND effect_id=$2", g.sid, sent.EffectID).Scan(&count))
		return count
	}
	pending := g.row(p)
	if pending.OutcomeKnowledge != effect.Pending || !pending.ReconcileLeaseUntil.After(g.clk.Now()) || receipts() != 0 || polls.Load() != 1 {
		t.Fatal("uncommitted receipt or missing lease")
	}
	g.assertQueueEmpty()

	reader, err := httpadapter.New(goldenAdapter, peer.URL, "", peer.Client())
	goldenMust(t, err)
	r := g.core.Reconciler(reader)
	goldenMust(t, r.Step(g.ctx, 1))
	if polls.Load() != 1 {
		t.Fatal("recovery overlapped the first lease")
	}
	g.clk.Advance(pending.ReconcileLeaseUntil.Sub(g.clk.Now()))
	goldenMust(t, r.Step(g.ctx, 1))
	g.assertOutcome(p, effect.Succeeded, effect.CancelNone, 1)
	g.assertEvidenceWithCancel(p, "settled", outbox.EffectReconciled, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED, v2.CancelDisposition_CANCEL_DISPOSITION_NONE)
	g.consumeWake()
	goldenMust(t, r.Step(g.ctx, 1))
	goldenMust(t, g.svc.RecordEffectEvidence(g.ctx, g.receiver.receipt(sent.EffectID)))
	g.assertQueueEmpty()
	final := g.row(p)
	if final.ReconcileClaim <= pending.ReconcileClaim || final.DispatchEpoch != sent.DispatchEpoch || receipts() != 1 || polls.Load() != 2 {
		t.Fatal("lost or duplicated recovery")
	}
	t.Logf("worker killed before commit, polls=%d deliveries=%d actions=%d receipts=%d", polls.Load(), final.DeliveryNo, g.receiver.actionCount(), receipts())
}

// 模拟抢到行锁前刚好越过截止点。账本和会话必须一起转为未知。
type delayedReconcileWrite struct {
	effect.Effects
	clk *clock.Fake
}

func (s delayedReconcileWrite) FinishReconcile(ctx context.Context, key effect.Key, claim int64, next time.Time) (effect.Effect, error) {
	if !next.IsZero() {
		s.clk.Advance(time.Second)
	}
	return s.Effects.FinishReconcile(ctx, key, claim, next)
}

func TestReceiptDeadlineCommit(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var holdHorizon func() pgx.Tx
			stores := wiring.Memory
			if backend == "postgres" {
				pool, n := pgtest.Fresh(t)
				holdHorizon = func() pgx.Tx {
					tx, err := pool.Begin(t.Context())
					goldenMust(t, err)
					t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
					_, err = tx.Exec(t.Context(), "SELECT pg_current_xact_id()")
					goldenMust(t, err)
					return tx
				}
				stores = func(clk clock.Clock) wiring.Stores { return pgwiring.Postgres(pool, n, clk) }
			}
			g := newGoldenPathWithStores(t, v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE, v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID, stores)
			p := g.approveTransfer(time.Minute)
			g.loseFirstReply(p, false)
			g.consumeWake()
			seq := g.state().Seq
			g.clk.Advance(g.row(p).ReconcileUntil.Sub(g.clk.Now()) - time.Second)
			r := g.core.Reconciler(&y5AdapterStub{})
			r.Effects = delayedReconcileWrite{r.Effects, g.clk}
			goldenMust(t, r.Step(g.ctx, 1))
			row := g.row(p)
			if row.OutcomeKnowledge != effect.Pending || row.NextReconcileAt.IsZero() || row.NextReconcileAt.After(g.clk.Now()) || !row.ReconcileLeaseUntil.IsZero() {
				t.Fatalf("deadline crossed outside session transaction: outcome=%s scheduled=%v", row.OutcomeKnowledge, !row.NextReconcileAt.IsZero())
			}
			// 在所有事务内写入之后、提交之前注入一次故障。
			rollback := errors.New("test: rollback before commit")
			original := g.svc.ExecutionTransaction
			g.svc.ExecutionTransaction = afterExecution(original, func(context.Context, service.ExecutionStores) error { return rollback })
			err := r.Step(g.ctx, 1)
			g.svc.ExecutionTransaction = original
			if !errors.Is(err, rollback) {
				t.Fatalf("expected rollback, got %v", err)
			}
			row = g.row(p)
			if row.OutcomeKnowledge != effect.Pending || row.NextReconcileAt.IsZero() || g.state().Seq != seq || !row.ReconcileLeaseUntil.After(g.clk.Now()) {
				t.Fatal("rollback lost schedule or exposed a partial commit")
			}
			g.assertQueueEmpty()
			g.clk.Advance(row.ReconcileLeaseUntil.Sub(g.clk.Now()))
			var earlier pgx.Tx
			if holdHorizon != nil {
				earlier = holdHorizon()
			}
			goldenMust(t, r.Step(g.ctx, 2))
			if earlier != nil {
				// 更早的未结束事务挡住流式读取，不能挡住已提交的物理行。
				rows, err := g.stores.Outbox.List(g.ctx, goldenLine)
				goldenMust(t, err)
				var count int
				for _, e := range rows {
					if e.SessionID == g.sid && e.Seq == seq+1 && e.Kind == outbox.EffectUnknown {
						count++
					}
				}
				page, err := g.stores.Outbox.Read(g.ctx, outbox.Request{BusinessLine: goldenLine, Kinds: []outbox.Kind{outbox.EffectUnknown}})
				goldenMust(t, err)
				if count != 1 || len(page.Events) != 0 {
					t.Fatalf("before horizon advanced: committed=%d published=%d", count, len(page.Events))
				}
				goldenMust(t, earlier.Rollback(g.ctx))
			}
			g.assertOutcome(p, effect.Unknown, effect.CancelNone, 1)
			g.assertEvidenceWithCancel(p, "reconcile:unknown", outbox.EffectUnknown, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN, v2.CancelDisposition_CANCEL_DISPOSITION_NONE)
			g.consumeWake()
			goldenMust(t, r.Step(g.ctx, 1))
			g.assertQueueEmpty()
			if g.state().Seq != seq+1 {
				t.Fatal("unknown outcome must publish exactly once")
			}
		})
	}
}
