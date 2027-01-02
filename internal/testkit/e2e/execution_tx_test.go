package e2e

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type executionConflict struct {
	eventlog.WakingLog
	active bool
}

func (w *executionConflict) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, seq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if w.active {
		seq--
	}
	return w.WakingLog.AppendAndEnqueue(ctx, scope, seq, wake, envelopes, events...)
}

func TestDefaultExecutionTransaction(t *testing.T) {
	for _, mode := range []string{"memory", "postgres"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			gen := ids.Sequential("execution")
			sid, err := gen.Session("user")
			executionMust(t, err)

			var pool *pgxpool.Pool
			stores := wiring.Memory(clk)
			conflict := &executionConflict{active: true}
			if mode == "postgres" {
				p, n := pgtest.Fresh(t)
				config := p.Config()
				config.MaxConns = 1
				pool, err = pgxpool.NewWithConfig(ctx, config)
				executionMust(t, err)
				t.Cleanup(pool.Close)
				stores = pgwiring.Postgres(pool, n, clk)
			}
			conflict.WakingLog, stores.Waking = stores.Waking, conflict
			core, proposal, command := newExecutionCore(t, stores, clk, gen)
			s := core.Service
			seedExecution(ctx, t, core.Store, sid)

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
			assertExecutionLog(ctx, t, stores, sid, 2, 0)
			assertExecutionRows(ctx, t, pool, sid, [7]int{0, 0, 0, 2, 0, 0, 1})
			if _, err := stores.Queue.Claim(ctx, "test", time.Minute, workqueue.Pool{SessionID: sid}); !errors.Is(err, workqueue.ErrEmpty) {
				t.Fatalf("failed submission woke the work item: %v", err)
			}
			conflict.active = false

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
			if execution := state.Executions.Get(proposal.GetExecId()); execution == nil || execution.ExactSnapshotRef != proposal.NewExactSnapshotArtifactRef {
				t.Fatal("committed execution is missing its snapshot artifact reference")
			}
			key := effect.Key{SessionID: sid, EffectID: first.reply.GetEffectIdsByIntent()["send"]}
			assertExecutionLog(ctx, t, stores, sid, 3, 0)
			assertExecutionRows(ctx, t, pool, sid, [7]int{1, 1, 0, 3, 0, 1, 0})
			lease, err = stores.Queue.Claim(ctx, "test", time.Minute, workqueue.Pool{SessionID: sid})
			executionMust(t, err)
			executionMust(t, stores.Queue.Release(ctx, lease, true))

			var evidence effect.Evidence
			calls := 0
			adapter := service.EffectDispatchAdapter{ID: "adapter", Command: command,
				Dispatch: func(ctx context.Context, _ *session.State, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
					calls++
					st, err := core.Store.Load(ctx, sid)
					executionMust(t, err)
					row, err := stores.Effects.Get(ctx, key)
					executionMust(t, err)
					if !st.EffectStates.Get(key.EffectID).Dispatched || sent != row || sent.DeliveryNo != 1 {
						t.Fatalf("dispatch was not committed before adapter call: %+v", row)
					}
					evidence = effect.Evidence{Key: key, AdapterID: sent.AdapterID, Recipient: sent.Recipient,
						ParamsSHA256: sent.ParamsSHA256, DispatchEpoch: sent.DispatchEpoch, ReceiverReceiptID: "receipt", Outcome: effect.Succeeded}
					return nil, nil
				}}
			tx := s.SessionTx
			injected := errors.New("after execution callback")
			s.SessionTx = afterExecution(tx, stores, pool != nil, func(context.Context) error { return injected })
			if err := s.DispatchEffect(ctx, sid, key.EffectID, adapter, effect.ApprovalProof{}); !errors.Is(err, injected) || calls != 0 {
				t.Fatalf("failed dispatch = %v, calls=%d", err, calls)
			}
			row, err := stores.Effects.Get(ctx, key)
			executionMust(t, err)
			if row.DispatchStage != effect.Ready || row.DeliveryNo != 0 {
				t.Fatalf("uncommitted dispatch leaked: %+v", row)
			}
			assertExecutionLog(ctx, t, stores, sid, 3, 0)
			s.SessionTx = tx
			executionMust(t, s.DispatchEffect(ctx, sid, key.EffectID, adapter, effect.ApprovalProof{}))
			st, err := core.Store.Load(ctx, sid)
			executionMust(t, err)
			var closeEvs []*v1.Event
			for _, ex := range st.Executions.All {
				if ex != nil && ex.Active {
					closeEvs = append(closeEvs, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: ex.ExecID, By: "user"}}})
				}
			}
			closeEvs = append(closeEvs, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}})
			executionMust(t, core.Store.Commit(ctx, st, closeEvs...))

			s.SessionTx = afterExecution(tx, stores, pool != nil, func(ctx context.Context) error {
				if pool != nil {
					events, err := stores.Log.Read(ctx, sid, 6, 1)
					if err != nil || len(events) != 1 || events[0].GetEffectEvidenceRecorded() == nil {
						return errors.New("transaction could not read its evidence event")
					}
					head, err := stores.Log.Wait(ctx, sid, 6)
					if err != nil || head != 7 {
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
			assertExecutionLog(ctx, t, stores, sid, 6, 1)
			assertExecutionRows(ctx, t, pool, sid, [7]int{1, 1, 0, 6, 1, 0, 0})

			s.SessionTx = tx
			clk.Advance(5 * time.Second)
			outcomes := 0
			reconciler := effect.Reconciler{
				Clock: clk, Effects: stores.Effects, Adapter: executionPoller{evidence},
				SessionStatus: func(ctx context.Context, row effect.Effect) (effect.SessionStatus, error) {
					st, err := core.Store.Load(ctx, row.SessionID)
					return effect.SessionStatus{Open: err == nil && st.Closed == nil}, err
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
			envelopes := assertExecutionLog(ctx, t, stores, sid, 7, 2)
			if outcomes != 1 || envelopes[1].Kind != outbox.EffectReconciledAfterClose || envelopes[1].EffectID != key.EffectID {
				t.Fatalf("late evidence: outcomes=%d, outbox=%+v", outcomes, envelopes)
			}
			if _, err := stores.Queue.Claim(ctx, "test", time.Minute, workqueue.Pool{SessionID: sid}); !errors.Is(err, workqueue.ErrEmpty) {
				t.Fatalf("late evidence woke the session: %v", err)
			}
			assertExecutionRows(ctx, t, pool, sid, [7]int{1, 1, 1, 7, 2, 0, 0})
		})
	}
}

func TestExplicitExecutionOptions(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	approvalClock := clock.NewFake(clk.Now().Add(time.Second))
	approvalArtifacts := memstore.New(memstore.Options{}).CoreStores().ArtifactMeta
	explicit := errors.New("explicit transaction")
	core := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock: clk,
		Security: wiring.SecurityOptions{
			EffectApproval: effect.Approval{
				Clock:     approvalClock,
				IDs:       ids.Sequential("approval"),
				Artifacts: approvalArtifacts,
			},
		},
	})
	core.Service.SessionTx = storage.SessionTxFunc(func(context.Context, lifecycle.Scope, func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		return storage.SessionCommitResult{}, explicit
	})
	approval := core.Service.EffectApproval
	if approval.Clock != approvalClock || approval.IDs() != "approval-1" || approval.Artifacts != approvalArtifacts {
		t.Fatal("explicit approval configuration was replaced")
	}
	if _, err := core.Service.SessionTx.Transact(t.Context(), lifecycle.Scope{SessionID: "session"}, nil); !errors.Is(err, explicit) {
		t.Fatalf("explicit transaction = %v", err)
	}
}

func TestMemoryExecutionTombstoneRollsBack(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("tombstone")
	sid, err := gen.Session("user")
	executionMust(t, err)
	stores := wiring.Memory(clk)
	core, proposal, _ := newExecutionCore(t, stores, clk, gen)
	seedExecution(ctx, t, core.Store, sid)
	tx := core.Service.SessionTx
	core.Service.SessionTx = afterExecution(tx, stores, false, func(context.Context) error {
		_, err := stores.Deletions.Mark(ctx, &lifecycle.Tombstone{
			SessionID: sid, BusinessLine: "biz", Reason: "erasure", RequestedAt: clk.Now(),
		})
		return err
	})
	if reply, err := core.Service.SubmitProposal(ctx, sid, proposal, nil); reply != nil || !errors.Is(err, session.ErrGone) {
		t.Fatalf("deleted proposal = %v, %v", reply, err)
	}
	envelopes := assertExecutionLog(ctx, t, stores, sid, 2, 1)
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

func TestExecutionTombstoneSerializesBeforeAndAfterCleanup(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("completed-deletion")
	sid, err := gen.Session("user")
	executionMust(t, err)
	stores := wiring.Memory(clk)
	core, proposal, _ := newExecutionCore(t, stores, clk, gen)
	seedExecution(ctx, t, core.Store, sid)

	injected := errors.New("temporary failure deleting execution log")
	core.Store.Log = &failOnceExecutionLogDelete{Log: stores.Log, err: injected}
	// Mark tombstone before SessionTx commits to verify mandatory atomic serialization:
	// SubmitProposal fails closed with ErrGone and writes zero dirty events/effects/wakes.
	tx := core.Service.SessionTx
	core.Service.SessionTx = afterExecution(tx, stores, false, func(context.Context) error {
		if _, err := stores.Deletions.Mark(ctx, &lifecycle.Tombstone{
			SessionID: sid, BusinessLine: "biz", Reason: "erasure", RequestedAt: clk.Now(),
		}); err != nil {
			return err
		}
		return nil
	})
	if reply, err := core.Service.SubmitProposal(ctx, sid, proposal, nil); reply != nil || !errors.Is(err, session.ErrGone) {
		t.Fatalf("submission racing deletion = %v, %v", reply, err)
	}
	envelopes := assertExecutionLog(ctx, t, stores, sid, 2, 1)
	if envelopes[0].Kind != outbox.SessionDeleted {
		t.Fatalf("outbox after tombstone = %+v", envelopes)
	}
	if has, err := stores.Queue.(workqueue.Inspector).Contains(ctx, sid); err != nil || has {
		t.Fatalf("tombstoned submission enqueued wake: has=%v err=%v", has, err)
	}
	if err := stores.JanitorQueue.Enqueue(ctx, sid, workqueue.Class{BusinessLine: "biz"}); err != nil {
		t.Fatal(err)
	}

	// First janitor attempt hits the injected log delete error and keeps the cleanup job.
	if _, err := core.Janitor("test", nil).Step(ctx); !errors.Is(err, injected) {
		t.Fatalf("first janitor step err = %v, want %v", err, injected)
	}
	if has, err := stores.JanitorQueue.(workqueue.Inspector).Contains(ctx, sid); err != nil || !has {
		t.Fatalf("expected cleanup job to remain queued after failure: has=%v err=%v", has, err)
	}

	// Retry succeeds and clears log + queues while keeping the deletion outbox envelope.
	clk.Advance(time.Minute)
	worked, err := core.Janitor("test", nil).Step(ctx)
	executionMust(t, err)
	if !worked {
		t.Fatal("janitor did not retry the deletion")
	}
	envelopes = assertExecutionLog(ctx, t, stores, sid, 0, 1)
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

type afterExecLog struct {
	eventlog.Log
	pgMode bool
	after  func(context.Context) error
}

func (l afterExecLog) Append(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if !l.pgMode {
		if err := l.after(ctx); err != nil {
			return 0, err
		}
	}
	head, err := l.Log.Append(ctx, scope, expectedSeq, envelopes, events...)
	if err != nil {
		return 0, err
	}
	if l.pgMode {
		if err := l.after(ctx); err != nil {
			return 0, err
		}
	}
	return head, nil
}

type afterExecWake struct {
	eventlog.WakingLog
	pgMode bool
	after  func(context.Context) error
}

func (w afterExecWake) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if !w.pgMode {
		if err := w.after(ctx); err != nil {
			return 0, err
		}
	}
	head, err := w.WakingLog.AppendAndEnqueue(ctx, scope, expectedSeq, wake, envelopes, events...)
	if err != nil {
		return 0, err
	}
	if w.pgMode {
		if err := w.after(ctx); err != nil {
			return 0, err
		}
	}
	return head, nil
}

func overrideSessionTxLog(tx storage.SessionTx, log eventlog.Log, waking eventlog.WakingLog) storage.SessionTx {
	return tx.(interface {
		WithLogOverride(storage.EventLog, storage.WakingLog) storage.SessionTx
	}).WithLogOverride(log, waking)
}

func afterExecution(tx storage.SessionTx, stores wiring.Stores, pgMode bool, after func(context.Context) error) storage.SessionTx {
	overridden := overrideSessionTxLog(
		tx,
		afterExecLog{Log: stores.Log, pgMode: pgMode, after: after},
		afterExecWake{WakingLog: stores.Waking, pgMode: pgMode, after: after},
	)
	return storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		return overridden.Transact(ctx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
			commit, err := fn(txCtx, view)
			if err != nil {
				return storage.SessionCommit{}, err
			}
			if len(commit.Events) == 0 {
				if err := after(txCtx); err != nil {
					return storage.SessionCommit{}, err
				}
			}
			return commit, nil
		})
	})
}

func newExecutionCore(t *testing.T, stores wiring.Stores, clk clock.Clock, gen ids.Generator) (*wiring.Kernel, *v1.Proposal, effect.ApprovalInput) {
	t.Helper()
	core := wiring.New(stores, wiring.Options{Clock: clk, IDs: func(string) ids.Generator { return gen }, Blobs: artifact.NewMemBlobs(),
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
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		Intents: []*v1.EffectIntent{{IntentId: "send", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY,
			CapabilityId: "send", CapabilityVersion: "v1",
			Resource: "resource", Recipient: "recipient", ParamsJson: params, SafetyProjection: projection}},
	}
	return core, proposal, effect.ApprovalInput{ParamsJSON: params, Projection: projection}
}

func seedExecution(ctx context.Context, t *testing.T, store *session.Store, sid string) {
	t.Helper()
	executionMust(t, store.Commit(ctx, &session.State{SessionID: sid},
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v1.TargetRef{TargetId: "companion", Version: "1"}}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
	))
}

func assertExecutionLog(ctx context.Context, t *testing.T, stores wiring.Stores, sid string, events, out int) []outbox.Envelope {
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

func assertExecutionRows(ctx context.Context, t *testing.T, pool *pgxpool.Pool, sid string, want [7]int) {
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

func TestExecutionAuthoritativeSources(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("sources")
	sid, err := gen.Session("user")
	executionMust(t, err)
	stores := wiring.Memory(clk)
	core, p, _ := newExecutionCore(t, stores, clk, gen)
	s := core.Service
	seedExecution(ctx, t, core.Store, sid)
	meta, err := core.Artifacts.Put(ctx, sid, "state.bin", "application/octet-stream", strings.NewReader("精确状态"))
	executionMust(t, err)
	p.Intents = nil
	p.NewExactSnapshotArtifactRef = artifact.URI(meta.ID)
	_, err = s.SubmitProposal(ctx, sid, p, nil)
	executionMust(t, err)
	st, err := s.Load(ctx, sid)
	executionMust(t, err)
	req, err := s.BuildDecideRequest(ctx, st, p.ExecId)
	if err != nil || req.GetExactSnapshotArtifactRef() != p.NewExactSnapshotArtifactRef {
		t.Fatalf("before block: %v, %v", req, err)
	}
	executionMust(t, core.Artifacts.BlockSession(ctx, sid))
	if _, err := s.BuildDecideRequest(ctx, st, p.ExecId); !errors.Is(err, service.ErrSourceErased) {
		t.Fatalf("blocked exact snapshot = %v", err)
	}
	executionMust(t, stores.ArtifactMeta.Delete(ctx, sid, meta.ID))
	if _, err := s.BuildDecideRequest(ctx, st, p.ExecId); !errors.Is(err, service.ErrSourceErased) {
		t.Fatalf("missing exact snapshot = %v", err)
	}
}

func TestReconcilerPollsFirstDeliveryWhenDisclosureRejectsRetry(t *testing.T) {
	for _, transient := range []error{nil, spipolicy.ErrUnavailable, context.Canceled, context.DeadlineExceeded} {
		name := "denied"
		if transient != nil {
			name = transient.Error()
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			stores := wiring.Memory(clk)
			gen := ids.Sequential("retry")
			core, p, command := newExecutionCore(t, stores, clk, gen)
			svc := core.Service
			resolve := svc.ResolveEffect
			svc.ResolveEffect = func(ctx context.Context, st *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
				rules, err := resolve(ctx, st, intent)
				rules.Capability.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
				rules.Capability.IdempotencyWindowSeconds = 60
				return rules, err
			}
			sid, err := gen.Session("user")
			executionMust(t, err)
			seedExecution(ctx, t, core.Store, sid)
			submitted, err := svc.SubmitProposal(ctx, sid, p, nil)
			executionMust(t, err)
			key := effect.Key{SessionID: sid, EffectID: submitted.GetEffectIdsByIntent()["send"]}
			var first effect.Effect
			executionMust(t, svc.DispatchEffect(ctx, sid, key.EffectID, service.EffectDispatchAdapter{
				ID: "adapter", Command: command,
				Dispatch: func(_ context.Context, _ *session.State, row effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
					first = row
					return nil, nil
				},
			}, effect.ApprovalProof{}))
			if first.DeliveryNo != 1 {
				t.Fatalf("first delivery: %+v", first)
			}
			if transient == nil {
				svc.Policy.External = extPolicyFunc(func(context.Context, spipolicy.Request, spipolicy.Decision) (spipolicy.Decision, error) {
					return spipolicy.Decision{Allow: false, Reason: "revoked"}, nil
				})
			} else {
				svc.Policy.External = extPolicyFunc(func(context.Context, spipolicy.Request, spipolicy.Decision) (spipolicy.Decision, error) {
					return spipolicy.Decision{}, transient
				})
			}
			clk.Advance(6 * time.Second)
			reconciler := core.Reconciler(executionPoller{effect.Evidence{Key: key, ReceiverReceiptID: "first-receipt", AdapterID: first.AdapterID,
				Recipient: first.Recipient, DispatchEpoch: first.DispatchEpoch, ParamsSHA256: first.ParamsSHA256, Outcome: effect.Succeeded}})
			err = reconciler.Step(ctx, 1)
			row, getErr := svc.Effects.Get(ctx, key)
			executionMust(t, getErr)
			if row.DeliveryNo != 1 || row.ReconcileClaim != 1 || row.ReconcileLeaseUntil.After(clk.Now()) != (transient != nil) {
				t.Fatalf("deliveries=%d claim=%d lease=%v", row.DeliveryNo, row.ReconcileClaim, row.ReconcileLeaseUntil)
			}
			if transient != nil {
				want := transient
				if errors.Is(transient, spipolicy.ErrUnavailable) {
					want = policy.ErrCheckUnavailable
				}
				if !errors.Is(err, want) || errors.Is(err, effect.ErrInvalid) || row.OutcomeKnowledge != effect.Pending {
					t.Fatalf("transient rejection = %v, effect = %+v", err, row)
				}
			} else if !errors.Is(err, effect.ErrInvalid) || row.OutcomeKnowledge != effect.Succeeded {
				t.Fatalf("rejection did not poll first delivery: %v, effect = %+v", err, row)
			}
		})
	}
}
