package app_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/ids"
	"yanshi/internal/jcs"
	"yanshi/internal/lifecycle"
	"yanshi/internal/outbox"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

type executionConflict struct {
	eventlog.WakingLog
	active bool
}

func (w *executionConflict) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, class workqueue.Class, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if w.active {
		// 让底层日志自行裁决旧游标，PG 也会尝试搬移已停放的队列项。
		seq--
	}
	return w.WakingLog.AppendAndEnqueue(ctx, sid, seq, class, envelopes, events...)
}

func TestDefaultExecutionTransaction(t *testing.T) {
	for _, mode := range []string{"memory", "postgres", "sharded_memory", "sharded_postgres"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			gen := ids.Sequential("execution")
			sid, err := gen.Session("user")
			executionMust(t, err)

			var pool, wrongPool *pgxpool.Pool
			stores := app.Memory(clk)
			conflict := &executionConflict{active: true}
			switch mode {
			case "postgres":
				p, n := pgtest.Fresh(t)
				// 事务内读取不能从应用连接池再借一条连接；通知仍由独立连接池提供。
				config := p.Config()
				config.MaxConns = 1
				pool, err = pgxpool.NewWithConfig(ctx, config)
				executionMust(t, err)
				t.Cleanup(pool.Close)
				stores = app.Postgres(pool, n, clk)
			case "sharded_memory", "sharded_postgres":
				locator := splitLocator(t)
				sid = keysIn(t, locator, 1, "user")
				left, right := app.MemoryShard(clk, locator), app.MemoryShard(clk, locator)
				if mode == "sharded_postgres" {
					p0, n0 := pgtest.FreshDatabase(t)
					p1, n1 := pgtest.FreshDatabase(t)
					wrongPool, pool = p0, p1
					left = app.PostgresShard(p0, n0, clk, locator, 0)
					right = app.PostgresShard(p1, n1, clk, locator, 1)
				}
				conflict.WakingLog, right.Waking = right.Waking, conflict
				stores, err = app.Sharded(ctx, locator, map[int]app.Stores{0: left, 1: right},
					app.ShardOptions{DeterministicQueues: mode == "sharded_memory"})
				executionMust(t, err)
			}
			if conflict.WakingLog == nil {
				conflict.WakingLog, stores.Waking = stores.Waking, conflict
			}
			core, proposal, command := newExecutionCore(t, stores, clk, gen)
			s := core.Service
			seedExecution(t, ctx, core.Store, sid)
			snapshot, err := core.Artifacts.Put(ctx, sid, "snapshot.bin", "application/octet-stream", strings.NewReader("snapshot"))
			executionMust(t, err)
			attachment, err := core.Artifacts.Put(ctx, sid, "attachment.txt", "text/plain", strings.NewReader("attachment"))
			executionMust(t, err)
			proposal.NewExactSnapshotArtifactRef = artifact.URI(snapshot.ID)
			intent := proposal.Intents[0]
			intent.ArtifactRefs = []string{artifact.URI(attachment.ID)}
			intent.SafetyProjection.ArtifactRefs = []string{artifact.URI(attachment.ID)}
			class := workqueue.Class{BusinessLine: "biz"}
			executionMust(t, stores.Queue.Enqueue(ctx, sid, class))
			lease, err := stores.Queue.Claim(ctx, "test", time.Minute, workqueue.Pool{SessionID: sid})
			executionMust(t, err)
			executionMust(t, stores.Queue.Park(ctx, lease, clk.Now().Add(2*time.Hour)))

			if reply, err := s.SubmitProposal(ctx, sid, proposal, nil); !errors.Is(err, session.ErrTooManyConflicts) || reply != nil {
				t.Fatalf("conflicting submission = %v, %v", reply, err)
			}
			assertExecutionLog(t, ctx, stores, sid, 2, 0)
			assertExecutionRows(t, ctx, pool, sid, [7]int{0, 0, 0, 2, 0, 0, 1})
			if _, err := stores.Queue.Claim(ctx, "test", time.Minute, workqueue.Pool{SessionID: sid}); !errors.Is(err, workqueue.ErrEmpty) {
				t.Fatalf("failed submission woke the work item: %v", err)
			}
			conflict.active = false

			// 两个同键请求必须返回同一回执。上次冲突留下的孤立回执或效果会使本次验证失败。
			type result struct {
				reply *v1.SubmitProposalResponse
				err   error
			}
			results := make(chan result, 2)
			for range 2 {
				go func() {
					reply, err := s.SubmitProposal(ctx, sid, proposal, nil)
					results <- result{reply, err}
				}()
			}
			first, second := <-results, <-results
			executionMust(t, first.err)
			executionMust(t, second.err)
			if !proto.Equal(first.reply, second.reply) || first.reply.GetAcceptedSeq() != 3 {
				t.Fatalf("proposal receipts = %v, %v", first.reply, second.reply)
			}
			state, err := core.Store.Load(ctx, sid)
			executionMust(t, err)
			if execution := state.Executions[proposal.GetExecId()]; execution == nil || execution.ExactSnapshotRef != proposal.NewExactSnapshotArtifactRef {
				t.Fatal("committed execution is missing its snapshot artifact reference")
			}
			key := effect.Key{SessionID: sid, EffectID: first.reply.GetEffectIdsByIntent()["send"]}
			assertExecutionLog(t, ctx, stores, sid, 3, 0)
			assertExecutionRows(t, ctx, pool, sid, [7]int{1, 1, 0, 3, 0, 1, 0})
			lease, err = stores.Queue.Claim(ctx, "test", time.Minute, workqueue.Pool{SessionID: sid})
			executionMust(t, err)
			executionMust(t, stores.Queue.Release(ctx, lease, true))

			var evidence effect.Evidence
			calls := 0
			adapter := service.EffectDispatchAdapter{ID: "adapter", Command: command,
				Dispatch: func(ctx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
					calls++
					st, err := core.Store.Load(ctx, sid)
					executionMust(t, err)
					row, err := stores.Effects.Get(ctx, key)
					executionMust(t, err)
					if !st.DispatchedEffects[key.EffectID] || sent != row || sent.DeliveryNo != 1 {
						t.Fatalf("dispatch was not committed before adapter call: %+v", row)
					}
					evidence = effect.Evidence{Key: key, AdapterID: sent.AdapterID, Recipient: sent.Recipient,
						ParamsSHA256: sent.ParamsSHA256, DispatchEpoch: sent.DispatchEpoch, ReceiverReceiptID: "receipt", Outcome: effect.Succeeded}
					return nil, nil
				}}
			tx := s.ExecutionTransaction
			injected := errors.New("after execution callback")
			s.ExecutionTransaction = afterExecution(tx, func(context.Context, service.ExecutionStores) error { return injected })
			if err := s.DispatchEffect(ctx, sid, key.EffectID, adapter, effect.ApprovalProof{}); !errors.Is(err, injected) || calls != 0 {
				t.Fatalf("failed dispatch = %v, calls=%d", err, calls)
			}
			row, err := stores.Effects.Get(ctx, key)
			executionMust(t, err)
			if row.DispatchStage != effect.Ready || row.DeliveryNo != 0 {
				t.Fatalf("uncommitted dispatch leaked: %+v", row)
			}
			assertExecutionLog(t, ctx, stores, sid, 3, 0)
			s.ExecutionTransaction = tx
			executionMust(t, s.DispatchEffect(ctx, sid, key.EffectID, adapter, effect.ApprovalProof{}))
			st, err := core.Store.Load(ctx, sid)
			executionMust(t, err)
			executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}))

			s.ExecutionTransaction = afterExecution(tx, func(ctx context.Context, exec service.ExecutionStores) error {
				if pool != nil {
					events, err := exec.Store.Log.Read(ctx, sid, 5, 1)
					if err != nil || len(events) != 1 || events[0].GetEffectEvidenceRecorded() == nil {
						return errors.New("transaction could not read its evidence event")
					}
					head, err := exec.Store.Log.Wait(ctx, sid, 5)
					if err != nil || head != 6 {
						return errors.New("transaction could not observe its evidence event head")
					}
				}
				return injected
			})
			if err := s.RecordEffectEvidence(ctx, evidence); !errors.Is(err, injected) {
				t.Fatalf("failed evidence = %v", err)
			}
			row, err = stores.Effects.Get(ctx, key)
			executionMust(t, err)
			if row.OutcomeKnowledge != effect.Pending {
				t.Fatalf("uncommitted evidence leaked: %+v", row)
			}
			assertExecutionLog(t, ctx, stores, sid, 5, 1)
			assertExecutionRows(t, ctx, pool, sid, [7]int{1, 1, 0, 5, 1, 0, 0})

			s.ExecutionTransaction = tx
			clk.Advance(5 * time.Second)
			outcomes := 0
			reconciler := effect.Reconciler{
				Clock: clk, Effects: stores.Effects, Adapter: executionPoller{evidence},
				SessionOpen: func(ctx context.Context, sid string) (bool, error) {
					st, err := core.Store.Load(ctx, sid)
					return err == nil && st.Closed == nil, err
				},
				RecordEvidence: s.RecordEffectEvidence,
				OnOutcome: func(_ context.Context, row effect.Effect, closed bool) {
					outcomes++
					if !closed || row.OutcomeKnowledge != effect.Succeeded {
						t.Fatalf("reconcile outcome: closed=%v, effect=%+v", closed, row)
					}
				},
			}
			executionMust(t, reconciler.Step(ctx, 1))
			executionMust(t, s.RecordEffectEvidence(ctx, evidence))
			envelopes := assertExecutionLog(t, ctx, stores, sid, 6, 2)
			if outcomes != 1 || envelopes[1].Kind != outbox.EffectReconciledAfterClose || envelopes[1].CallID != key.EffectID {
				t.Fatalf("late evidence: outcomes=%d, outbox=%+v", outcomes, envelopes)
			}
			if _, err := stores.Queue.Claim(ctx, "test", time.Minute, workqueue.Pool{SessionID: sid}); !errors.Is(err, workqueue.ErrEmpty) {
				t.Fatalf("late evidence woke the session: %v", err)
			}
			assertExecutionRows(t, ctx, pool, sid, [7]int{1, 1, 1, 6, 2, 0, 0})
			assertExecutionRows(t, ctx, wrongPool, sid, [7]int{})
		})
	}
}

func TestExplicitExecutionOptions(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	approvalClock := clock.NewFake(clk.Now().Add(time.Second))
	approvalArtifacts := artifact.NewMemMeta()
	explicit := errors.New("explicit transaction")
	core := app.NewCore(app.Memory(clk), app.Options{
		Clock: clk,
		EffectApproval: effect.Approval{
			Clock:     approvalClock,
			IDs:       ids.Sequential("approval"),
			Artifacts: approvalArtifacts,
		},
		ExecutionTransaction: func(context.Context, string, func(context.Context, service.ExecutionStores) error) error {
			return explicit
		},
	})
	approval := core.Service.EffectApproval
	if approval.Clock != approvalClock || approval.IDs() != "approval-1" || approval.Artifacts != approvalArtifacts {
		t.Fatal("explicit approval configuration was replaced")
	}
	if err := core.Service.ExecutionTransaction(t.Context(), "session", nil); !errors.Is(err, explicit) {
		t.Fatalf("explicit transaction = %v", err)
	}
}

func TestMemoryExecutionTombstoneRollsBack(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("tombstone")
	sid, err := gen.Session("user")
	executionMust(t, err)
	stores := app.Memory(clk)
	core, proposal, _ := newExecutionCore(t, stores, clk, gen)
	seedExecution(t, ctx, core.Store, sid)
	tx := core.Service.ExecutionTransaction
	core.Service.ExecutionTransaction = afterExecution(tx, func(context.Context, service.ExecutionStores) error {
		_, err := stores.Deletions.Mark(ctx, &lifecycle.Tombstone{
			SessionID: sid, BusinessLine: "biz", Reason: "erasure", RequestedAt: clk.Now(),
		})
		return err
	})
	if reply, err := core.Service.SubmitProposal(ctx, sid, proposal, nil); reply != nil || !errors.Is(err, session.ErrGone) {
		t.Fatalf("deleted proposal = %v, %v", reply, err)
	}
	envelopes := assertExecutionLog(t, ctx, stores, sid, 2, 1)
	if envelopes[0].Kind != outbox.SessionDeleted {
		t.Fatalf("deletion outbox = %+v", envelopes)
	}
	has, err := stores.Queue.(workqueue.Inspector).Contains(ctx, sid)
	executionMust(t, err)
	if has {
		t.Fatal("deleted proposal woke the session")
	}
	if err := core.Service.RecordEffectEvidence(ctx, effect.Evidence{Key: effect.Key{SessionID: sid}}); !errors.Is(err, effect.ErrDeleted) || !errors.Is(err, session.ErrGone) {
		t.Fatalf("deleted session evidence = %v", err)
	}
}

type failOnceExecutionLogDelete struct {
	eventlog.Log
	err error
}

func (l *failOnceExecutionLogDelete) Delete(ctx context.Context, sid string) error {
	if err := l.err; err != nil {
		l.err = nil
		return err
	}
	return l.Log.Delete(ctx, sid)
}

func TestExecutionRecheckRequeuesCompletedDeletion(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("completed-deletion")
	sid, err := gen.Session("user")
	executionMust(t, err)
	stores := app.Memory(clk)
	core, proposal, _ := newExecutionCore(t, stores, clk, gen)
	seedExecution(t, ctx, core.Store, sid)

	injected := errors.New("temporary failure deleting execution log")
	core.Store.Log = &failOnceExecutionLogDelete{Log: stores.Log, err: injected}
	tx := core.Service.ExecutionTransaction
	core.Service.ExecutionTransaction = func(ctx context.Context, sid string, fn func(context.Context, service.ExecutionStores) error) error {
		if err := tx(ctx, sid, fn); err != nil {
			return err
		}
		// 复查前模拟已完成清扫的墓碑与迟到执行写入同时可见。
		if _, err := stores.Deletions.Mark(ctx, &lifecycle.Tombstone{
			SessionID: sid, BusinessLine: "biz", Reason: "erasure", RequestedAt: clk.Now(),
		}); err != nil {
			return err
		}
		return stores.Deletions.Complete(ctx, sid, clk.Now())
	}
	if reply, err := core.Service.SubmitProposal(ctx, sid, proposal, nil); reply != nil || !errors.Is(err, session.ErrGone) || !errors.Is(err, injected) {
		t.Fatalf("submission racing a completed deletion = %v, %v", reply, err)
	}
	assertExecutionLog(t, ctx, stores, sid, 3, 1)
	for _, queue := range []workqueue.Queue{stores.Queue, stores.JanitorQueue} {
		if has, err := queue.(workqueue.Inspector).Contains(ctx, sid); err != nil || !has {
			t.Fatalf("expected the late wake and the cleanup job: has=%v err=%v", has, err)
		}
	}

	worked, err := core.Janitor("test", nil, nil, 0).Step(ctx)
	executionMust(t, err)
	if !worked {
		t.Fatal("janitor did not retry the completed deletion")
	}
	envelopes := assertExecutionLog(t, ctx, stores, sid, 0, 1)
	if envelopes[0].Kind != outbox.SessionDeleted {
		t.Fatalf("outbox after cleanup = %+v", envelopes)
	}
	for _, queue := range []workqueue.Queue{stores.Queue, stores.JanitorQueue} {
		if has, err := queue.(workqueue.Inspector).Contains(ctx, sid); err != nil || has {
			t.Fatalf("queue still contains the deleted session: has=%v err=%v", has, err)
		}
	}
}

type executionPoller struct {
	evidence effect.Evidence
}

func (a executionPoller) Dispatch(context.Context, effect.Effect) (*effect.Evidence, error) {
	return nil, errors.New("unexpected retry")
}

func (a executionPoller) Cancel(context.Context, effect.Effect) (*effect.Evidence, error) {
	return nil, errors.New("unexpected cancellation")
}

func (a executionPoller) Reconcile(context.Context, effect.Effect) (*effect.Evidence, error) {
	return &a.evidence, nil
}

func afterExecution(tx service.ExecutionTransaction, after func(context.Context, service.ExecutionStores) error) service.ExecutionTransaction {
	return func(ctx context.Context, sid string, fn func(context.Context, service.ExecutionStores) error) error {
		return tx(ctx, sid, func(ctx context.Context, stores service.ExecutionStores) error {
			if err := fn(ctx, stores); err != nil {
				return err
			}
			return after(ctx, stores)
		})
	}
}

func newExecutionCore(t *testing.T, stores app.Stores, clk clock.Clock, gen ids.Generator) (*app.Core, *v1.Proposal, effect.ApprovalInput) {
	t.Helper()
	core := app.NewCore(stores, app.Options{Clock: clk, IDs: func(string) ids.Generator { return gen }, Blobs: artifact.NewMemBlobs(),
		ResolveEffect: func(context.Context, *session.State, *v1.EffectIntent) (service.EffectPolicy, error) {
			return service.EffectPolicy{
				AdapterID: "adapter", AllowWithoutApproval: true, ReconcileUntil: clk.Now().Add(time.Hour),
				Capability: &v1.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
					ReconcileMode: v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID},
			}, nil
		},
	})
	if core.Service.EffectApproval.Clock != clk || core.Service.EffectApproval.IDs == nil {
		t.Fatal("missing approval defaults")
	}
	params := []byte("{}")
	hash, err := jcs.ParamsSHA256(params)
	executionMust(t, err)
	projection := &v1.SafetyProjection{Recipient: "recipient", PayloadSha256: hash}
	proposal := &v1.Proposal{ProposalId: "p", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: 2,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE},
		Intents: []*v1.EffectIntent{{IntentId: "send", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY,
			CapabilityId: "send", CapabilityVersion: "v1",
			Resource: "resource", Recipient: "recipient", ParamsJson: params, SafetyProjection: projection}},
	}
	return core, proposal, effect.ApprovalInput{ParamsJSON: params, Projection: projection}
}

func seedExecution(t *testing.T, ctx context.Context, store *session.Store, sid string) {
	t.Helper()
	executionMust(t, store.Commit(ctx, &session.State{SessionID: sid},
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user"}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
	))
}

func assertExecutionLog(t *testing.T, ctx context.Context, stores app.Stores, sid string, events, out int) []outbox.Envelope {
	t.Helper()
	log, err := stores.Log.Read(ctx, sid, 0, 0)
	executionMust(t, err)
	envelopes, err := stores.Outbox.List(ctx, "biz")
	executionMust(t, err)
	if len(log) != events || len(envelopes) != out {
		t.Fatalf("events=%d outbox=%d, want %d / %d", len(log), len(envelopes), events, out)
	}
	return envelopes
}

func assertExecutionRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sid string, want [7]int) {
	t.Helper()
	if pool == nil {
		return
	}
	tables := [7]string{"proposal_receipts", "effects", "effect_receipts", "events", "outbox", "work_items", "work_dues"}
	for i, table := range tables {
		var count int
		executionMust(t, pool.QueryRow(ctx, "SELECT count(*) FROM "+table+" WHERE session_id=$1", sid).Scan(&count))
		if count != want[i] {
			t.Fatalf("%s count = %d, want %d", table, count, want[i])
		}
	}
}

func executionMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
