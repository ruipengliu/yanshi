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
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type executionConflict struct {
	eventlog.WakingLog
	active bool
}

func (w *executionConflict) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, seq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	if w.active {
		// 让底层日志自行裁决旧游标，PG 也会尝试搬移已停放的队列项。
		seq--
	}
	return w.WakingLog.AppendAndEnqueue(ctx, scope, seq, wake, envelopes, events...)
}

func TestSummaryExecutionTransaction(t *testing.T) {
	for _, mode := range []string{"memory", "sharded_postgres"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			gen := ids.Sequential("summary-execution")
			sid, err := gen.Session("user")
			executionMust(t, err)
			stores := wiring.Memory(clk)
			if mode == "sharded_postgres" {
				locator := splitLocator(t)
				sid = keysIn(t, locator, 1, "user")
				parts := make(map[int]wiring.Stores)
				for id := range 2 {
					original, notifier := pgtest.FreshDatabase(t)
					config := original.Config()
					config.MaxConns = 1
					pool, err := pgxpool.NewWithConfig(ctx, config)
					executionMust(t, err)
					t.Cleanup(pool.Close)
					parts[id] = pgwiring.PostgresShard(pool, notifier, clk, locator, id)
				}
				routeCtx, stopRouting := context.WithCancel(t.Context())
				t.Cleanup(stopRouting)
				stores, err = wiring.Sharded(routeCtx, locator, parts, wiring.ShardOptions{})
				executionMust(t, err)
			}
			core, proposal, _ := newExecutionCore(t, stores, clk, gen)
			seedExecution(ctx, t, core.Store, sid)
			st, err := core.Store.Load(ctx, sid)
			executionMust(t, err)
			meta, err := core.Artifacts.Put(ctx, sid, "summary.txt", "text/plain", strings.NewReader("摘要"))
			executionMust(t, err)
			ref := artifact.URI(meta.ID)
			proposal.Intents = nil
			proposal.Summaries = []*v2.SummaryProposal{
				{SummaryId: "child", FromSeq: 1, ThroughSeq: 2, SummaryRef: ref, ParentSummaryIds: []string{"parent"}},
				{SummaryId: "parent", FromSeq: 1, ThroughSeq: 1, SummaryRef: ref,
					SourceDependencies: []*v2.SourceVersion{{SourceKind: "input", SourceId: "source", SourceEpoch: 1}}},
			}
			s := core.Service
			for _, invalid := range []struct {
				name   string
				want   error
				mutate func([]*v2.SummaryProposal)
			}{
				{"future coverage", service.ErrInvalid, func(ps []*v2.SummaryProposal) { ps[0].ThroughSeq = 3 }},
				{"cycle", service.ErrInvalid, func(ps []*v2.SummaryProposal) { ps[1].ParentSummaryIds = []string{"child"} }},
				{"missing artifact", artifact.ErrNotFound, func(ps []*v2.SummaryProposal) { ps[0].SummaryRef = ref + "-missing" }},
			} {
				candidate := proto.CloneOf(proposal)
				invalid.mutate(candidate.Summaries)
				if reply, err := s.SubmitProposal(ctx, sid, candidate, nil); reply != nil || !errors.Is(err, invalid.want) {
					t.Fatalf("%s summary = %v, %v", invalid.name, reply, err)
				}
			}
			tx := s.ExecutionTransaction
			fail := errors.New("rollback after summary and event writes")
			s.ExecutionTransaction = afterExecution(tx, func(ctx context.Context, stores service.ExecutionStores) error {
				rows, err := stores.Summaries.ListValid(ctx, sid, st.Seq)
				if err != nil || len(rows) != 2 {
					t.Fatalf("transactional summaries = %v, %v", rows, err)
				}
				if mode == "sharded_postgres" {
					events, err := stores.Store.Log.Read(ctx, sid, 2, 3)
					if err != nil || len(events) != 3 || events[2].GetSummaryCheckpointRecorded().GetSummary().GetSummaryId() != "child" {
						t.Fatalf("transactional summary event = %v, %v", events, err)
					}
				}
				return fail
			})
			if reply, err := s.SubmitProposal(ctx, sid, proposal, nil); reply != nil || !errors.Is(err, fail) {
				t.Fatalf("failed summary submission = %v, %v", reply, err)
			}
			assertExecutionLog(ctx, t, stores, sid, 2, 0)
			if has, err := stores.Summaries.HasSession(ctx, sid); has || err != nil {
				t.Fatalf("rollback left summary rows or dependency edges: %v, %v", has, err)
			}
			if head, err := stores.InputAcceptances.State(ctx, sid); err != nil || head.IndexedThroughSeq != 2 {
				t.Fatalf("rollback changed input index: %+v, %v", head, err)
			}
			s.ExecutionTransaction = tx
			reply, err := s.SubmitProposal(ctx, sid, proposal, nil)
			executionMust(t, err)
			if reply.GetAcceptedSeq() != 3 {
				t.Fatalf("accepted sequence = %d", reply.GetAcceptedSeq())
			}
			state, err := core.Store.Load(ctx, sid)
			executionMust(t, err)
			req, err := s.BuildDecideRequest(ctx, state, proposal.GetExecId())
			executionMust(t, err)
			if state.Seq != 5 || len(req.GetValidSummaries()) != 2 || req.GetValidSummaries()[1].GetSummaryRef() != ref {
				t.Fatalf("committed summaries = %v at %d", req.GetValidSummaries(), state.Seq)
			}
			if head, err := stores.InputAcceptances.State(ctx, sid); err != nil || head.IndexedThroughSeq != state.Seq {
				t.Fatalf("commit did not advance input index: %+v, %v", head, err)
			}

			executionMust(t, s.Delete(ctx, sid, "erasure", ""))
			if _, err := core.Artifacts.Lookup(ctx, meta.ID); !errors.Is(err, artifact.ErrNotFound) {
				t.Fatalf("artifact readable after deletion request: %v", err)
			}
			raw, err := stores.ArtifactMeta.Get(ctx, sid, meta.ID)
			executionMust(t, err)
			if raw.PurgeState != artifact.PurgeBlocked || raw.BlockedAt.IsZero() {
				t.Fatalf("artifact not marked for purge: %+v", raw)
			}
			worked, err := core.Janitor("test", nil, nil, 0).Step(ctx)
			executionMust(t, err)
			if !worked {
				t.Fatal("missing cleanup job")
			}
			for name, store := range map[string]interface {
				HasSession(context.Context, string) (bool, error)
			}{"input index": stores.InputAcceptances, "summaries": stores.Summaries} {
				if has, err := store.HasSession(ctx, sid); has || err != nil {
					t.Fatalf("deletion left %s: %v, %v", name, has, err)
				}
			}
			if _, err := stores.ArtifactMeta.Get(ctx, sid, meta.ID); !errors.Is(err, artifact.ErrNotFound) {
				t.Fatalf("janitor left artifact metadata: %v", err)
			}
			if blob, err := core.Artifacts.Blobs.Get(ctx, meta.ID); !errors.Is(err, artifact.ErrNotFound) {
				if blob != nil {
					_ = blob.Close()
				}
				t.Fatalf("janitor left artifact blob: %v", err)
			}
		})
	}
}

type summaryRevocation func(context.Context, string, string, []summary.SourceVersion) (bool, string, error)

func (f summaryRevocation) IsRevoked(ctx context.Context, bl, eu string, deps []summary.SourceVersion) (bool, string, error) {
	return f(ctx, bl, eu, deps)
}

func TestSummaryProposalRevocationAfterCommit(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("summary-revocation")
	sid, err := gen.Session("user")
	executionMust(t, err)
	stores := wiring.Memory(clk)
	core, proposal, _ := newExecutionCore(t, stores, clk, gen)
	seedExecution(ctx, t, core.Store, sid)
	meta, err := core.Artifacts.Put(ctx, sid, "summary.txt", "text/plain", strings.NewReader("摘要"))
	executionMust(t, err)
	ref := artifact.URI(meta.ID)
	parent := summary.Checkpoint{SessionID: sid, SummaryID: "parent", FromSeq: 1, ThroughSeq: 1, SummaryRef: ref,
		SourceDependencies: []summary.SourceVersion{{Kind: "input", ID: "source", Epoch: 1}}}
	executionMust(t, stores.Summaries.Record(ctx, parent))
	proposal.Intents = nil
	proposal.Summaries = []*v2.SummaryProposal{
		{SummaryId: "child", FromSeq: 1, ThroughSeq: 2, SummaryRef: ref, ParentSummaryIds: []string{"parent"}},
	}
	s := core.Service
	type transactionKey struct{}
	revoked, checks, transactions := true, 0, 0
	s.RevocationChecker = summaryRevocation(func(ctx context.Context, bl, eu string, deps []summary.SourceVersion) (bool, string, error) {
		checks++
		if ctx.Value(transactionKey{}) != nil {
			t.Fatal("source revocation check ran inside a Session transaction")
		}
		if ctx.Err() != nil || bl != "biz" || eu != "user" || len(deps) != 1 || deps[0] != parent.SourceDependencies[0] {
			t.Fatalf("unexpected check: %v %s/%s %v", ctx.Err(), bl, eu, deps)
		}
		return revoked, "erasure", nil
	})
	tx := s.ExecutionTransaction
	s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, f func(context.Context, service.ExecutionStores) error) error {
		transactions++
		err := tx(ctx, scope, func(txCtx context.Context, stores service.ExecutionStores) error {
			return f(context.WithValue(txCtx, transactionKey{}, true), stores)
		})
		revoked = true
		return err
	}
	reply, err := s.SubmitProposal(ctx, sid, proposal, nil)
	if !errors.Is(err, summary.ErrRevoked) || reply != nil || checks != 1 || transactions != 0 {
		t.Fatalf("already revoked proposal = %v, %v, %d checks, %d transactions", reply, err, checks, transactions)
	}
	revoked, checks = false, 0
	reply, err = s.SubmitProposal(ctx, sid, proposal, nil)
	if !errors.Is(err, summary.ErrRevoked) || !errors.Is(err, service.ErrConflict) || reply != nil || checks != 2 || transactions != 1 {
		t.Fatalf("revocation-raced proposal = %v, %v, %d checks, %d transactions", reply, err, checks, transactions)
	}
	rows, err := stores.Summaries.ListValid(ctx, sid, 4)
	if err != nil || len(rows) != 1 || rows[0].SummaryID != "parent" {
		t.Fatalf("physical invalidation = %v, %v", rows, err)
	}
	executionMust(t, stores.Summaries.Record(ctx, summary.Checkpoint{
		SessionID: sid, SummaryID: "other-child", FromSeq: 1, ThroughSeq: 2, SummaryRef: ref, ParentSummaryIDs: []string{"parent"},
	}))
	st, err := core.Store.Load(ctx, sid)
	executionMust(t, err)
	checksBeforeBuild := checks
	txCtx := pg.WithTx(ctx, &pgxpool.Pool{}, nil)
	if _, err := s.BuildDecideRequest(txCtx, st, proposal.GetExecId()); !errors.Is(err, service.ErrExecutionConfiguration) || checks != checksBeforeBuild {
		t.Fatalf("transactional recall consulted the revocation checker: %v, %d checks", err, checks-checksBeforeBuild)
	}
	req, err := s.BuildDecideRequest(ctx, st, proposal.GetExecId())
	executionMust(t, err)
	if len(req.GetValidSummaries()) != 0 || len(req.GetNewFacts()) != 2 ||
		req.GetNewFacts()[1].GetSummaryCheckpointRecorded().GetSummary().GetSummaryRef() != "" {
		t.Fatalf("revoked source visible in decide request: %v", req)
	}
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
			stores := wiring.Memory(clk)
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
				stores = pgwiring.Postgres(pool, n, clk)
			case "sharded_memory", "sharded_postgres":
				locator := splitLocator(t)
				sid = keysIn(t, locator, 0, "user")
				left, right := wiring.MemoryShard(clk, locator), wiring.MemoryShard(clk, locator)
				if mode == "sharded_postgres" {
					p0, n0 := pgtest.FreshDatabase(t)
					p1, n1 := pgtest.FreshDatabase(t)
					singleConn := func(p *pgxpool.Pool) *pgxpool.Pool {
						cfg := p.Config()
						cfg.MaxConns = 1
						single, err := pgxpool.NewWithConfig(ctx, cfg)
						executionMust(t, err)
						t.Cleanup(single.Close)
						return single
					}
					pool, wrongPool = singleConn(p0), singleConn(p1)
					left = pgwiring.PostgresShard(pool, n0, clk, locator, 0)
					right = pgwiring.PostgresShard(wrongPool, n1, clk, locator, 1)
				}
				conflict.WakingLog, left.Waking = left.Waking, conflict
				stores, err = wiring.Sharded(ctx, locator, map[int]wiring.Stores{0: left, 1: right},
					wiring.ShardOptions{DeterministicQueues: mode == "sharded_memory"})
				executionMust(t, err)
			}
			if conflict.WakingLog == nil {
				conflict.WakingLog, stores.Waking = stores.Waking, conflict
			}
			core, proposal, command := newExecutionCore(t, stores, clk, gen)
			s := core.Service
			seedExecution(ctx, t, core.Store, sid)
			executionMust(t, stores.Budgets.InitBudget(ctx, "biz", "user", proposal.ExecId, sid, map[string]int64{"calls": 3}, clk.Now()))
			resolve := s.ResolveEffect
			s.ResolveEffect = func(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
				p, err := resolve(ctx, st, intent)
				p.BudgetCharges = map[string]int64{"calls": 3}
				return p, err
			}
			assertBudget := func(reserved, consumed int64) {
				t.Helper()
				b, err := stores.Budgets.GetBudget(ctx, "biz", "user", proposal.ExecId)
				if err != nil || b.Reserved["calls"] != reserved || b.Consumed["calls"] != consumed {
					t.Fatalf("execution budget = %+v, %v; want %d reserved and %d consumed", b, err, reserved, consumed)
				}
			}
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
			assertBudget(3, 0)

			// 两个同键请求必须返回同一回执。上次冲突留下的孤立回执或效果会使本次验证失败。
			type result struct {
				reply *v2.SubmitProposalResponse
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
				Dispatch: func(ctx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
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
			assertExecutionLog(ctx, t, stores, sid, 3, 0)
			s.ExecutionTransaction = tx
			executionMust(t, s.DispatchEffect(ctx, sid, key.EffectID, adapter, effect.ApprovalProof{}))
			st, err := core.Store.Load(ctx, sid)
			executionMust(t, err)
			var closeEvs []*v2.Event
			for _, ex := range st.Executions.All {
				if ex != nil && ex.Active {
					closeEvs = append(closeEvs, &v2.Event{Payload: &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: ex.ExecID, By: "user"}}})
				}
			}
			closeEvs = append(closeEvs, &v2.Event{Payload: &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{By: "user"}}})
			executionMust(t, core.Store.Commit(ctx, st, closeEvs...))

			s.ExecutionTransaction = afterExecution(tx, func(ctx context.Context, exec service.ExecutionStores) error {
				if pool != nil {
					events, err := exec.Store.Log.Read(ctx, sid, 6, 1)
					if err != nil || len(events) != 1 || events[0].GetEffectEvidenceRecorded() == nil {
						return errors.New("transaction could not read its evidence event")
					}
					head, err := exec.Store.Log.Wait(ctx, sid, 6)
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
			assertBudget(3, 0)
			assertExecutionLog(ctx, t, stores, sid, 6, 1)
			assertExecutionRows(ctx, t, pool, sid, [7]int{1, 1, 0, 6, 1, 0, 0})

			s.ExecutionTransaction = tx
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
			assertBudget(0, 3)
			envelopes := assertExecutionLog(ctx, t, stores, sid, 7, 2)
			if outcomes != 1 || envelopes[1].Kind != outbox.EffectReconciledAfterClose || envelopes[1].CallID != key.EffectID {
				t.Fatalf("late evidence: outcomes=%d, outbox=%+v", outcomes, envelopes)
			}
			if _, err := stores.Queue.Claim(ctx, "test", time.Minute, workqueue.Pool{SessionID: sid}); !errors.Is(err, workqueue.ErrEmpty) {
				t.Fatalf("late evidence woke the session: %v", err)
			}
			assertExecutionRows(ctx, t, pool, sid, [7]int{1, 1, 1, 7, 2, 0, 0})
			assertExecutionRows(ctx, t, wrongPool, sid, [7]int{})
			if wrongPool != nil {
				for _, c := range []struct {
					p    *pgxpool.Pool
					want int
				}{{pool, 0}, {wrongPool, 1}} {
					var n int
					executionMust(t, c.p.QueryRow(ctx, `SELECT count(*) FROM budget_reservations WHERE end_user=$1 AND effect_id=$2`,
						"user", key.EffectID).Scan(&n))
					if n != c.want {
						t.Fatalf("budget placement = %d, want %d", n, c.want)
					}
				}
			}
		})
	}
}

func TestExplicitExecutionOptions(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	approvalClock := clock.NewFake(clk.Now().Add(time.Second))
	approvalArtifacts := artifact.NewMemMeta()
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
	core.Service.ExecutionTransaction = func(context.Context, lifecycle.Scope, func(context.Context, service.ExecutionStores) error) error {
		return explicit
	}
	approval := core.Service.EffectApproval
	if approval.Clock != approvalClock || approval.IDs() != "approval-1" || approval.Artifacts != approvalArtifacts {
		t.Fatal("explicit approval configuration was replaced")
	}
	if err := core.Service.ExecutionTransaction(t.Context(), lifecycle.Scope{SessionID: "session"}, nil); !errors.Is(err, explicit) {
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

func TestExecutionRecheckRequeuesCompletedDeletion(t *testing.T) {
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
	tx := core.Service.ExecutionTransaction
	core.Service.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
		if err := tx(ctx, scope, fn); err != nil {
			return err
		}
		// 复查前模拟已完成清扫的墓碑与迟到执行写入同时可见。
		if _, err := stores.Deletions.Mark(ctx, &lifecycle.Tombstone{
			SessionID: scope.SessionID, BusinessLine: "biz", Reason: "erasure", RequestedAt: clk.Now(),
		}); err != nil {
			return err
		}
		return stores.Deletions.Complete(ctx, scope.SessionID, clk.Now())
	}
	if reply, err := core.Service.SubmitProposal(ctx, sid, proposal, nil); reply != nil || !errors.Is(err, session.ErrGone) || !errors.Is(err, injected) {
		t.Fatalf("submission racing a completed deletion = %v, %v", reply, err)
	}
	assertExecutionLog(ctx, t, stores, sid, 3, 1)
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
	envelopes := assertExecutionLog(ctx, t, stores, sid, 0, 1)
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
	return func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
		return tx(ctx, scope, func(ctx context.Context, stores service.ExecutionStores) error {
			if err := fn(ctx, stores); err != nil {
				return err
			}
			return after(ctx, stores)
		})
	}
}

func newExecutionCore(t *testing.T, stores wiring.Stores, clk clock.Clock, gen ids.Generator) (*wiring.Kernel, *v2.Proposal, effect.ApprovalInput) {
	t.Helper()
	core := wiring.New(stores, wiring.Options{Clock: clk, IDs: func(string) ids.Generator { return gen }, Blobs: artifact.NewMemBlobs(),
		Security: wiring.SecurityOptions{ConsentEnabled: func(string, consent.Kind) bool { return true }},
		ResolveEffect: func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
			return service.EffectPolicy{
				AdapterID: "adapter", AllowWithoutApproval: true, ReconcileUntil: clk.Now().Add(time.Hour),
				Capability: &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
					ReconcileMode: v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID},
			}, nil
		},
	})
	if core.Service.EffectApproval.Clock != clk || core.Service.EffectApproval.IDs == nil {
		t.Fatal("missing approval defaults")
	}
	params := []byte("{}")
	hash, err := jcs.ParamsSHA256(params)
	executionMust(t, err)
	projection := &v2.SafetyProjection{Recipient: "recipient", PayloadSha256: hash}
	proposal := &v2.Proposal{ProposalId: "p", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: 2,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		Intents: []*v2.EffectIntent{{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY,
			CapabilityId: "send", CapabilityVersion: "v1",
			Resource: "resource", Recipient: "recipient", ParamsJson: params, SafetyProjection: projection}},
	}
	return core, proposal, effect.ApprovalInput{ParamsJSON: params, Projection: projection}
}

func seedExecution(ctx context.Context, t *testing.T, store *session.Store, sid string) {
	t.Helper()
	executionMust(t, store.Commit(ctx, &session.State{SessionID: sid},
		&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v2.TargetRef{TargetId: "companion", Version: "1"}}}},
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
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
	sourceSession, err := gen.Session("user")
	executionMust(t, err)
	seedExecution(ctx, t, core.Store, sourceSession)
	source, err := core.Artifacts.Put(ctx, sourceSession, "source.txt", "text/plain", strings.NewReader("受管正文"))
	executionMust(t, err)
	_, err = s.PutConsent(ctx, "biz", "user", consent.Kind("finance"))
	executionMust(t, err)
	meta, err := core.Artifacts.Put(ctx, sid, "state.bin", "application/octet-stream", strings.NewReader("精确状态"))
	executionMust(t, err)
	p.Intents = nil
	p.NewExactSnapshotArtifactRef = artifact.URI(meta.ID)
	p.Summaries = []*v2.SummaryProposal{
		{SummaryId: "parent", FromSeq: 1, ThroughSeq: 1, SummaryRef: artifact.URI(meta.ID), SourceDependencies: []*v2.SourceVersion{
			{SourceKind: "consent", SourceId: "finance", SourceEpoch: uint64(clk.Now().UnixMicro())},
		}},
		{SummaryId: "child", FromSeq: 1, ThroughSeq: 2, SummaryRef: artifact.URI(meta.ID), ParentSummaryIds: []string{"parent"}},
		{SummaryId: "managed", FromSeq: 1, ThroughSeq: 1, SummaryRef: artifact.URI(meta.ID), SourceDependencies: []*v2.SourceVersion{
			{SourceKind: "artifact", SourceId: source.ID, SourceEpoch: 1},
		}},
	}
	_, err = s.SubmitProposal(ctx, sid, p, nil)
	executionMust(t, err)
	st, err := s.Load(ctx, sid)
	executionMust(t, err)
	req, err := s.BuildDecideRequest(ctx, st, p.ExecId)
	if err != nil || len(req.GetValidSummaries()) != 3 {
		t.Fatalf("before withdrawal: %v, %v", req, err)
	}
	_, err = s.DeleteConsent(ctx, "biz", "user", consent.Kind("finance"))
	executionMust(t, err)
	req, err = s.BuildDecideRequest(ctx, st, p.ExecId)
	if err != nil || len(req.GetValidSummaries()) != 1 || req.GetValidSummaries()[0].GetSummaryId() != "managed" ||
		req.GetExactSnapshotArtifactRef() != p.NewExactSnapshotArtifactRef {
		t.Fatalf("after withdrawal: %v, %v", req, err)
	}
	_, err = stores.Revocations.Revoke(ctx, revocation.Record{
		Key:           revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "artifact", ID: source.ID},
		MinValidEpoch: 2, RevokedAt: clk.Now(), UpdatedAt: clk.Now(), Reason: "erasure", SessionID: sourceSession,
	})
	executionMust(t, err)
	executionMust(t, s.Delete(ctx, sourceSession, lifecycle.ReasonErasure, ""))
	worked, err := core.Janitor("test", nil, nil, 0).Step(ctx)
	executionMust(t, err)
	if !worked {
		t.Fatal("erasure cleanup did not run")
	}
	if exists, err := stores.Revocations.HasSessionForEndUser(ctx, "user", sourceSession); err != nil || exists {
		t.Fatalf("erasure left session revocations: %v, %v", exists, err)
	}
	req, err = s.BuildDecideRequest(ctx, st, p.ExecId)
	if err != nil || len(req.GetValidSummaries()) != 0 {
		t.Fatalf("erased source survived as a cross-session summary: %v, %v", req, err)
	}
	_, err = stores.Revocations.Revoke(ctx, revocation.Record{
		Key:           revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "artifact", ID: meta.ID},
		MinValidEpoch: 1, RevokedAt: clk.Now(), UpdatedAt: clk.Now(), Reason: "erasure", SessionID: sid,
	})
	executionMust(t, err)
	if _, err := s.BuildDecideRequest(ctx, st, p.ExecId); !errors.Is(err, service.ErrSourceErased) {
		t.Fatalf("revoked exact snapshot = %v", err)
	}
	executionMust(t, stores.Revocations.DeleteSessionForEndUser(ctx, "user", sid))
	executionMust(t, core.Artifacts.BlockSession(ctx, sid))
	if _, err := s.BuildDecideRequest(ctx, st, p.ExecId); !errors.Is(err, service.ErrSourceErased) {
		t.Fatalf("blocked exact snapshot = %v", err)
	}
	executionMust(t, stores.ArtifactMeta.Delete(ctx, sid, meta.ID))
	if _, err := s.BuildDecideRequest(ctx, st, p.ExecId); !errors.Is(err, service.ErrSourceErased) {
		t.Fatalf("missing exact snapshot = %v", err)
	}
}

type conflictOnEffectCreate struct{ effect.Effects }

func (conflictOnEffectCreate) Create(context.Context, effect.Effect) (effect.Effect, error) {
	return effect.Effect{}, effect.ErrConflict
}

func TestRejectedProposalReleasesBudget(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	stores := wiring.Memory(clk)
	gen := ids.Sequential("rejected")
	sid, err := gen.Session("user")
	executionMust(t, err)
	core, p, _ := newExecutionCore(t, stores, clk, gen)
	seedExecution(ctx, t, core.Store, sid)
	s := core.Service
	resolve := s.ResolveEffect
	s.ResolveEffect = func(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
		policy, err := resolve(ctx, st, intent)
		policy.BudgetCharges = map[string]int64{"calls": 5}
		return policy, err
	}
	executionMust(t, stores.Budgets.InitBudget(ctx, "biz", "user", p.ExecId, sid, map[string]int64{"calls": 5}, clk.Now()))
	p.NewExactSnapshotArtifactRef = "artifact://missing"
	for range 2 {
		if _, err := s.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, artifact.ErrNotFound) && !errors.Is(err, service.ErrConflict) {
			t.Fatalf("invalid proposal = %v", err)
		}
		b, err := stores.Budgets.GetBudget(ctx, "biz", "user", p.ExecId)
		if err != nil || b.Reserved["calls"] != 0 || b.Consumed["calls"] != 0 {
			t.Fatalf("rejected budget = %+v, %v", b, err)
		}
	}
	p.NewExactSnapshotArtifactRef = ""
	p.ProposalId = "effect-conflict"
	tx := s.ExecutionTransaction
	s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, f func(context.Context, service.ExecutionStores) error) error {
		return tx(ctx, scope, func(ctx context.Context, stores service.ExecutionStores) error {
			stores.Effects = conflictOnEffectCreate{stores.Effects}
			return f(ctx, stores)
		})
	}
	if _, err := s.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, effect.ErrConflict) {
		t.Fatalf("effect conflict = %v", err)
	}
	s.ExecutionTransaction = tx
	// 预算上限只容纳一个效果，后续提案能接受就证明冲突提案已释放预留。
	p.ProposalId = "valid"
	reply, err := s.SubmitProposal(ctx, sid, p, nil)
	executionMust(t, err)
	k := usage.BudgetReservationKey{BudgetKey: usage.BudgetKey{BusinessLine: "biz", EndUser: "user", RootExecID: p.ExecId},
		EffectID: reply.EffectIdsByIntent["send"], Dimension: "calls"}
	executionMust(t, s.CancelEffect(ctx, sid, k.EffectID))
	row, err := stores.Budgets.GetReservation(ctx, k)
	if err != nil || row.State != usage.BudgetReleasedUnstarted {
		t.Fatalf("cancelled reservation = %+v, %v", row, err)
	}
	b, err := stores.Budgets.GetBudget(ctx, "biz", "user", p.ExecId)
	if err != nil || b.Reserved["calls"] != 0 || b.Consumed["calls"] != 0 {
		t.Fatalf("cancelled budget = %+v, %v", b, err)
	}
}

func TestTwoChildExecutionsShareRootBudget(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("tree")
	rootSession, err := gen.Session("user")
	executionMust(t, err)
	rootExec, err := gen.ForSession("exec", rootSession)
	executionMust(t, err)
	childOne, err := gen.Session("user")
	executionMust(t, err)
	childTwo, err := gen.Session("user")
	executionMust(t, err)
	stores := wiring.Memory(clk)
	core, p, command := newExecutionCore(t, stores, clk, gen)
	s := core.Service
	resolve := s.ResolveEffect
	s.ResolveEffect = func(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
		policy, err := resolve(ctx, st, intent)
		policy.BudgetCharges = map[string]int64{"calls": 1}
		return policy, err
	}
	for _, sid := range []string{childOne, childTwo} {
		executionMust(t, core.Store.Commit(ctx, &session.State{SessionID: sid},
			&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v2.TargetRef{TargetId: "companion", Version: "1"}}}},
			&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{
				ExecId: p.ExecId, RootExecId: rootExec, BizVersion: "v1", ExecEpoch: 1,
			}}},
		))
	}
	executionMust(t, stores.Budgets.InitBudget(ctx, "biz", "user", rootExec, rootSession, map[string]int64{"calls": 1}, clk.Now()))
	first, err := s.SubmitProposal(ctx, childOne, p, nil)
	executionMust(t, err)
	if _, err := s.SubmitProposal(ctx, childTwo, p, nil); !errors.Is(err, usage.ErrBudgetExceeded) {
		t.Fatalf("second child exceeded the shared root budget: %v", err)
	}
	executionMust(t, s.CancelEffect(ctx, childOne, first.GetEffectIdsByIntent()["send"]))
	second, err := s.SubmitProposal(ctx, childTwo, p, nil)
	executionMust(t, err)
	var ev effect.Evidence
	executionMust(t, s.DispatchEffect(ctx, childTwo, second.GetEffectIdsByIntent()["send"], service.EffectDispatchAdapter{ID: "adapter",
		Command: command, Dispatch: func(_ context.Context, row effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			ev = effect.Evidence{Key: row.Key, AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256,
				DispatchEpoch: row.DispatchEpoch, ReceiverReceiptID: "receipt", Outcome: effect.Succeeded}
			return nil, nil
		},
	}, effect.ApprovalProof{}))
	tx := s.ExecutionTransaction
	lost := errors.New("lost Session commit reply")
	s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, f func(context.Context, service.ExecutionStores) error) error {
		if err := tx(ctx, scope, f); err != nil {
			return err
		}
		return lost
	}
	if err := s.RecordEffectEvidence(ctx, ev); !errors.Is(err, lost) {
		t.Fatalf("lost commit = %v", err)
	}
	s.ExecutionTransaction = tx
	executionMust(t, s.RecordEffectEvidence(ctx, ev))
	budget, err := stores.Budgets.GetBudget(ctx, "biz", "user", rootExec)
	if err != nil || budget.Reserved["calls"] != 0 || budget.Consumed["calls"] != 1 {
		t.Fatalf("shared budget after settlement replay: %+v, %v", budget, err)
	}
}

func TestReconcilerPollsFirstDeliveryWhenDisclosureRejectsRetry(t *testing.T) {
	for _, transient := range []error{nil, shard.ErrUnavailable, context.Canceled, context.DeadlineExceeded, errors.Join(policy.ErrWithdrawn, shard.ErrUnavailable)} {
		name := "withdrawn"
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
			svc.ResolveEffect = func(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
				rules, err := resolve(ctx, st, intent)
				rules.Capability.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
				rules.Capability.IdempotencyWindowSeconds = 60
				rules.Capability.AllowedDataLabels = []string{"consent:export"}
				return rules, err
			}
			sid, err := gen.Session("user")
			executionMust(t, err)
			seedExecution(ctx, t, core.Store, sid)
			executionMust(t, stores.Consents.Put(ctx, "biz", "user", "export", clk.Now()))
			p.Intents[0].DataLabels = []string{"consent:export"}
			submitted, err := svc.SubmitProposal(ctx, sid, p, nil)
			executionMust(t, err)
			key := effect.Key{SessionID: sid, EffectID: submitted.GetEffectIdsByIntent()["send"]}
			var first effect.Effect
			executionMust(t, svc.DispatchEffect(ctx, sid, key.EffectID, service.EffectDispatchAdapter{
				ID: "adapter", Command: command,
				Dispatch: func(_ context.Context, row effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
					first = row
					return nil, nil
				},
			}, effect.ApprovalProof{}))
			if first.DeliveryNo != 1 {
				t.Fatalf("first delivery: %+v", first)
			}
			if transient == nil {
				executionMust(t, stores.Consents.Delete(ctx, "biz", "user", "export"))
			} else {
				svc.Policy.Hooks = append(svc.Policy.Hooks, failingRiskHook(transient))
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
				if !errors.Is(err, transient) || errors.Is(err, effect.ErrInvalid) || row.OutcomeKnowledge != effect.Pending {
					t.Fatalf("transient rejection = %v, effect = %+v", err, row)
				}
			} else if !errors.Is(err, effect.ErrInvalid) || row.OutcomeKnowledge != effect.Succeeded {
				t.Fatalf("rejection did not poll first delivery: %v, effect = %+v", err, row)
			}
		})
	}
}
