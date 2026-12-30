package wiring_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func activeProjection(t *testing.T, stores wiring.Stores) (*wiring.Kernel, *session.State) {
	t.Helper()
	sid, err := ids.Sequential("projection").Session("u")
	if err != nil {
		t.Fatal(err)
	}
	return activeProjectionFor(t, stores, sid, "u")
}

func activeProjectionFor(t *testing.T, stores wiring.Stores, sid, user string) (*wiring.Kernel, *session.State) {
	t.Helper()
	k := wiring.New(stores, wiring.Options{Clock: clock.Real{}, IDs: ids.Sequential})
	st := &session.State{SessionID: sid}
	if err := k.Store.Commit(t.Context(), st,
		&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
			BusinessLine: "biz", EndUser: user, Target: &v2.TargetRef{TargetId: "t", Version: "1"},
		}}},
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{
			ExecId: "exec", ExecEpoch: 1, BizVersion: "v1",
		}}}); err != nil {
		t.Fatal(err)
	}
	st, err := k.Service.Load(t.Context(), sid)
	if err != nil {
		t.Fatal(err)
	}
	return k, st
}

func TestDecisionRechecksAuthorityAfterProjectionLoad(t *testing.T) {
	for _, change := range []string{"external_tombstone", "separate_authority", "end_user", "user_fenced", "fenced", "missing_slot"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			pool, n := pgtest.Fresh(t)
			k, st := activeProjection(t, pgwiring.Postgres(pool, n, clock.Real{}))
			if _, err := k.Service.BuildDecideRequest(ctx, st, "exec"); err != nil {
				t.Fatal(err)
			}
			sid := st.SessionID
			want := session.ErrGone
			var err error
			switch change {
			case "end_user":
				_, err = k.Service.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "remove", RequestedAt: time.Now()})
			case "user_fenced":
				err = pg.SetSlotFences(ctx, pool, []int{shard.Hash("u")}, shard.SlotFenced, 1)
				want = shard.ErrSlotFenced
			case "external_tombstone":
				// 模拟另一进程已提交删除，不依赖本进程计数器或异步通知的到达顺序。
				_, err = pool.Exec(ctx, `INSERT INTO session_tombstones
					(session_id, business_line, reason, requested_at) VALUES ($1,'biz','erasure',now())`, sid)
			case "separate_authority":
				other, notifier := pgtest.Fresh(t)
				k.Service.Deletions = pgwiring.Postgres(other, notifier, clock.Real{}).Deletions
				_, err = k.Service.Deletions.Mark(ctx, &lifecycle.Tombstone{
					SessionID: sid, BusinessLine: "biz", Reason: "erasure", RequestedAt: time.Now(),
				})
			case "fenced":
				err = pg.SetSlotFences(ctx, pool, []int{pg.SessionSlotArg(sid)}, shard.SlotFenced, 1)
				want = shard.ErrSlotFenced
			case "missing_slot":
				_, err = pool.Exec(ctx, "DELETE FROM slot_fences WHERE slot=$1", pg.SessionSlotArg(sid))
				want = shard.ErrSlotFenced
			}
			if err != nil {
				t.Fatal(err)
			}
			if req, err := k.Service.BuildDecideRequest(ctx, st, "exec"); req != nil || !errors.Is(err, want) {
				t.Fatalf("request built=%t, err=%v, want no request and %v", req != nil, err, want)
			}
		})
	}
}

func TestLoadChecksMatchingAuthority(t *testing.T) {
	ctx := t.Context()
	pool, n := pgtest.Fresh(t)
	k, st := activeProjection(t, pgwiring.Postgres(pool, n, clock.Real{}))
	sid := st.SessionID
	other, notifier := pgtest.Fresh(t)
	external := pgwiring.Postgres(other, notifier, clock.Real{})
	t.Run("separate_tombstones", func(t *testing.T) {
		svc := *k.Service
		svc.Deletions = external.Deletions
		if _, err := svc.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "biz", Reason: "erase", RequestedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
		if got, err := svc.Load(ctx, sid); got != nil || !errors.Is(err, service.ErrNotFound) {
			t.Fatalf("loaded=%t error=%v, want hidden", got != nil, err)
		}
	})
	t.Run("separate_snapshots", func(t *testing.T) {
		if err := k.Store.Snapshots.Put(ctx, st.Snapshot()); err != nil {
			t.Fatal(err)
		}
		store := *k.Store
		store.Snapshots = external.Snapshots
		cold, base, err := store.LoadReadOnly(ctx, sid)
		if err != nil || cold.Seq != st.Seq || base != 0 {
			t.Fatalf("base %d err %v, expected full replay", base, err)
		}
	})
	t.Run("missing_slot_with_snapshot", func(t *testing.T) {
		if _, err := pool.Exec(ctx, "DELETE FROM slot_fences WHERE slot=$1", pg.SessionSlotArg(sid)); err != nil {
			t.Fatal(err)
		}
		if got, err := k.Service.Load(ctx, sid); got != nil || !errors.Is(err, shard.ErrSlotFenced) {
			t.Fatalf("loaded=%t error=%v, want fenced", got != nil, err)
		}
	})
}

func TestLoadHidesSessionsDuringEndUserDeletion(t *testing.T) {
	ctx := t.Context()
	k, st := activeProjection(t, wiring.Memory(clock.Real{}))
	// 只提交注销屏障。逐个登记会话墓碑以及清理后台数据尚未开始。
	if _, err := k.Service.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "remove", RequestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if got, err := k.Service.Load(ctx, st.SessionID); got != nil || !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("load returned state=%t err=%v", got != nil, err)
	}
	if req, err := k.Service.BuildDecideRequest(ctx, st, "exec"); req != nil || !errors.Is(err, session.ErrGone) {
		t.Fatalf("decision returned request=%t err=%v", req != nil, err)
	}
	if got, err := k.Store.Load(ctx, st.SessionID); err != nil || got.Created == nil {
		t.Fatalf("cleanup projection unavailable: %v", err)
	}
}

func TestVisibilityChecksOwnerAcrossShards(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	loc := splitLocator(t)
	parts := map[int]wiring.Stores{}
	for id := range 2 {
		pool, n := pgtest.FreshDatabase(t)
		// 非归属槽位明确封写，去错库读不到记录不能被解释为允许交付。
		if err := pg.BindShardSlots(ctx, pool, loc, id); err != nil {
			cancel()
			t.Fatal(err)
		}
		parts[id] = pgwiring.PostgresShard(pool, n, clock.Real{}, loc, id)
	}
	t.Cleanup(cancel)
	var offline atomic.Bool
	stores, err := wiring.Sharded(ctx, loc, parts, wiring.ShardOptions{Available: func(_ context.Context, id int) error {
		if id == 1 && offline.Load() {
			return shard.ErrUnavailable
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	user := userIn(loc, 1)
	scope := lifecycle.Scope{SessionID: keysIn(t, loc, 0, user), BusinessLine: "biz", EndUser: user}
	var head uint64
	check := func(gone bool, want error) {
		t.Helper()
		blocked, err := lifecycle.Blocked(ctx, stores.Deletions, scope)
		if blocked != gone || !errors.Is(err, want) {
			t.Fatalf("feed blocked=%v err=%v want %v %v", blocked, err, gone, want)
		}
		rows, blocked, err := summary.ListLive(ctx, stores.Summaries, stores.Deletions, stores.Log, scope, head)
		if len(rows) > 0 || blocked != gone || !errors.Is(err, want) {
			t.Fatalf("summary blocked=%v err=%v want %v %v", blocked, err, gone, want)
		}
	}
	check(false, nil)
	k, st := activeProjectionFor(t, stores, scope.SessionID, user)
	// 当前用户在另一库，正常时不能让会话库对非归属槽位进行本地校验。
	first := projectionProposal(st)
	if _, _, err := k.Service.SubmitProposalWithState(ctx, st, first, nil); err != nil {
		t.Fatal(err)
	}
	head = st.Seq
	second := projectionProposal(st)
	second.ExpectedStateRev = 1
	second.ProposalId = "second"
	expectReject := func(want error) {
		t.Helper()
		seq := st.Seq
		for _, p := range []*v2.Proposal{first, second} {
			result, write, err := k.Service.SubmitProposalWithState(ctx, st, p, nil)
			if result != nil || write != nil || !errors.Is(err, want) || seq != st.Seq {
				t.Fatalf("proposal=%s result=%v events=%d err=%v want=%v", p.ProposalId, result != nil, len(write.Events()), err, want)
			}
		}
	}
	offline.Store(true)
	expectReject(shard.ErrUnavailable)
	check(false, shard.ErrUnavailable)
	offline.Store(false)
	if _, err := parts[1].Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: user, RequestID: "remove", RequestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	check(true, nil)
	expectReject(session.ErrGone)
	scope.BusinessLine = "other"
	check(false, nil)
	if _, err := parts[0].Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: scope.SessionID, BusinessLine: "other", Reason: "user", RequestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	check(true, nil)
}

// 工作者可能尚未收到其他进程提交的中断或接管。旧快照不足以签发决策请求。
func TestDecisionRejectsSupersededProjection(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		for _, change := range []string{"new_epoch", "interrupted", "closed"} {
			t.Run(backend+"/"+change, func(t *testing.T) {
				ctx := t.Context()
				stores := wiring.Memory(clock.Real{})
				if backend == "postgres" {
					pool, n := pgtest.Fresh(t)
					stores = pgwiring.Postgres(pool, n, clock.Real{})
				}
				k, st := activeProjection(t, stores)
				e := &v2.Event{Id: "newer"}
				switch change {
				case "new_epoch":
					e.Payload = &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec", ExecEpoch: 2, BizVersion: "v1"}}
				case "interrupted":
					e.Payload = &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: "exec"}}
				case "closed":
					e.Payload = &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{}}
				}
				if _, err := stores.Log.Append(ctx, lifecycle.SessionOnly(st.SessionID), st.Seq, nil, e); err != nil {
					t.Fatal(err)
				}
				if req, err := k.Service.BuildDecideRequest(ctx, st, "exec"); req != nil || !errors.Is(err, service.ErrConflict) {
					t.Fatalf("stale request built=%t, err=%v", req != nil, err)
				}
			})
		}
	}
}

// 构造工件视图或执行策略钩子时，删除或新事实可能已在其他进程提交。
func TestDecisionRechecksAfterDisclosure(t *testing.T) {
	for _, change := range []string{"input", "session", "owner"} {
		t.Run(change, func(t *testing.T) {
			pool, n := pgtest.Fresh(t)
			k, st := activeProjection(t, pgwiring.Postgres(pool, n, clock.Real{}))
			ctx := t.Context()
			calls := 0
			want := session.ErrGone
			if change == "input" {
				want = service.ErrConflict
			}
			opts := service.DecideOptions{CheckDisclosure: func(r *v2.DecideRequest) error {
				calls++
				if r.GetStepToken() != "" || r.GetFactsThrough() != st.Seq {
					t.Fatal("authorization occurred after token issuance or at wrong version")
				}
				var err error
				switch change {
				case "input":
					_, err = k.Store.Log.Append(ctx, lifecycle.SessionOnly(st.SessionID), st.Seq, nil, &v2.Event{Id: "new", Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec", InputId: "new"}}})
				case "session":
					_, err = k.Service.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: st.SessionID, BusinessLine: "biz", Reason: "erase", RequestedAt: time.Now()})
				case "owner":
					_, err = k.Service.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "erase", RequestedAt: time.Now()})
				}
				return err
			}}
			req, err := k.Service.BuildDecideRequest(ctx, st, "exec", opts)
			if calls != 1 || req != nil || !errors.Is(err, want) {
				t.Fatalf("calls=%d built=%t error=%v want %v", calls, req != nil, err, want)
			}
		})
	}
}

func projectionProposal(st *session.State) *v2.Proposal {
	return &v2.Proposal{
		ProposalId: "test", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: st.Seq,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, NewExactSnapshot: []byte("fixture"),
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}
}

func TestProposalChecksOwnerInTransaction(t *testing.T) {
	for _, backend := range []string{"memory", "postgres", "postgres_no_cache"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			stores := wiring.Memory(clock.Real{})
			if backend != "memory" {
				pool, n := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, n, clock.Real{})
			}
			k, st := activeProjection(t, stores)
			before := st.Seq
			start := k.Service.ExecutionTransaction
			k.Service.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
				if _, err := stores.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "remove", RequestedAt: time.Now()}); err != nil {
					t.Fatal(err)
				}
				return start(ctx, scope, func(ctx context.Context, s service.ExecutionStores) error {
					if backend == "postgres_no_cache" {
						s.Store.Snapshots = session.NewMemSnapshots()
					}
					return fn(ctx, s)
				})
			}
			resp, write, err := k.Service.SubmitProposalWithState(ctx, st, projectionProposal(st), nil)
			if !errors.Is(err, session.ErrGone) || resp != nil || write != nil {
				t.Errorf("response=%v events=%d err=%v", resp != nil, len(write.Events()), err)
			}
			persisted, err := k.Store.Load(ctx, st.SessionID)
			if err != nil || persisted.Seq != before || st.Seq != before {
				t.Fatalf("unexpected write after user removal, err=%v", err)
			}
		})
	}
}

func TestProposalRechecksAccessInsideTransaction(t *testing.T) {
	k, st := activeProjection(t, wiring.Memory(clock.Real{}))
	allowed := true
	start := k.Service.ExecutionTransaction
	k.Service.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
		allowed = false
		return start(ctx, scope, fn)
	}
	ctx := service.WithAccess(t.Context(), func(string, string) bool { return allowed })
	before := st.Seq
	resp, write, err := k.Service.SubmitProposalWithState(ctx, st, projectionProposal(st), nil)
	if !errors.Is(err, service.ErrNotFound) || resp != nil || write != nil || st.Seq != before {
		t.Fatalf("response=%v events=%d err=%v", resp != nil, len(write.Events()), err)
	}
}

func foreignOwnerProjection(t *testing.T, backend string) (*wiring.Kernel, *session.State, *atomic.Bool, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	loc := splitLocator(t)
	parts := map[int]wiring.Stores{}
	for id := range 2 {
		if backend == "memory" {
			parts[id] = wiring.Memory(clock.Real{})
			continue
		}
		pool, n := pgtest.FreshDatabase(t)
		if err := pg.BindShardSlots(ctx, pool, loc, id); err != nil {
			t.Fatal(err)
		}
		parts[id] = pgwiring.PostgresShard(pool, n, clock.Real{}, loc, id)
	}
	var offline atomic.Bool
	stores, err := wiring.Sharded(ctx, loc, parts, wiring.ShardOptions{Available: func(_ context.Context, id int) error {
		if id == 1 && offline.Load() {
			return shard.ErrUnavailable
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	user := userIn(loc, 1)
	k, st := activeProjectionFor(t, stores, keysIn(t, loc, 0, user), user)
	remove := func() {
		if _, err := parts[1].Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
			BusinessLine: "biz", EndUser: user, RequestID: "remove", RequestedAt: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	return k, st, &offline, remove
}

// 分片事务只能保证本地原子性。用户注销若发生在本地提交后，不能把成功回执或新投影交给调用者。
func TestProposalBracketsForeignOwner(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		for _, phase := range []string{"before", "after", "offline"} {
			t.Run(backend+"/"+phase, func(t *testing.T) {
				ctx := t.Context()
				k, st, offline, remove := foreignOwnerProjection(t, backend)
				before := st.Seq
				start := k.Service.ExecutionTransaction
				k.Service.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
					if phase == "before" {
						remove()
					}
					err := start(ctx, scope, fn)
					if phase == "after" {
						remove()
					}
					if phase == "offline" {
						offline.Store(true)
					}
					return err
				}
				p := projectionProposal(st)
				resp, write, err := k.Service.SubmitProposalWithState(ctx, st, p, nil)
				want := session.ErrGone
				if phase == "offline" {
					want = shard.ErrUnavailable
				}
				if !errors.Is(err, want) || resp != nil || write != nil || st.Seq != before {
					t.Errorf("response=%t events=%d changed=%t err=%v want=%v", resp != nil, len(write.Events()), st.Seq != before, err, want)
				}
				offline.Store(false)
				stored, err := k.Store.Load(ctx, st.SessionID)
				if err != nil || (stored.Seq > before) != (phase != "before") {
					t.Fatalf("unexpected local commit, err=%v", err)
				}
				if phase != "offline" {
					k.Service.ExecutionTransaction = start
					if resp, write, err := k.Service.SubmitProposalWithState(ctx, st, p, nil); !errors.Is(err, session.ErrGone) || resp != nil || write != nil {
						t.Fatalf("exposed receipt on replay, err=%v", err)
					}
				}
			})
		}
	}
}

func TestWorkerChecksForeignOwnerBeforeTakeover(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		for _, phase := range []string{"offline", "deleted", "live"} {
			t.Run(backend+"/"+phase, func(t *testing.T) {
				ctx := t.Context()
				k, st, offline, remove := foreignOwnerProjection(t, backend)
				k.Store.SnapshotEvery = 1
				q := k.Stores.Queue
				if err := q.Enqueue(ctx, st.SessionID, st.WorkClass()); err != nil {
					t.Fatal(err)
				}
				if phase == "deleted" {
					remove()
				}
				offline.Store(phase == "offline")
				w := runtime.New(k.WorkerConfig("claim", workqueue.Pool{}, nil))
				_, err := w.Step(ctx)
				if phase == "offline" {
					if !errors.Is(err, shard.ErrUnavailable) {
						t.Errorf("owner inaccessible: %v", err)
					}
					if err := w.Stop(ctx); err != nil {
						t.Fatal(err)
					}
					offline.Store(false)
					if lease, err := q.Claim(ctx, "retry", time.Minute, workqueue.Pool{}); err != nil || lease.SessionID != st.SessionID {
						t.Fatalf("not reclaimable: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				if phase == "deleted" {
					if has, err := q.(workqueue.Inspector).Contains(ctx, st.SessionID); err != nil || has {
						t.Errorf("deleted work remains=%t err=%v", has, err)
					}
				}
				events, err := k.Store.Log.Read(ctx, st.SessionID, st.Seq, 0)
				if err != nil {
					t.Fatal(err)
				}
				snap, err := k.Store.Snapshots.Get(ctx, st.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				if phase == "live" {
					if len(events) != 1 || events[0].GetExecutionStarted().GetExecEpoch() != 2 || snap == nil {
						t.Errorf("takeover events=%d snapshot=%v", len(events), snap != nil)
					}
				} else if len(events) != 0 || snap != nil {
					t.Errorf("forbidden takeover events=%d snapshot=%v", len(events), snap != nil)
				}
			})
		}
	}
}

func TestProjectionDoesNotTrustIndexOwner(t *testing.T) {
	for _, mode := range []string{"different_user", "different_line", "different_pool", "fenced", "deleted"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			pool, n := pgtest.Fresh(t)
			k, st := activeProjection(t, pgwiring.Postgres(pool, n, clock.Real{}))
			if err := k.Store.Snapshots.Put(ctx, st.Snapshot()); err != nil {
				t.Fatal(err)
			}
			line, user := "biz", "u"
			if mode == "different_user" {
				user = "other"
			}
			if mode == "different_line" {
				line = "other"
			}
			if _, err := pool.Exec(ctx, `INSERT INTO sessions (session_id, business_line, end_user, target_id, created_at, last_input_at)
				VALUES ($1,$2,$3,'t',now(),now())`, st.SessionID, line, user); err != nil {
				t.Fatal(err)
			}
			deletions := k.Store.Deletions
			if mode == "different_pool" {
				other, notify := pgtest.Fresh(t)
				deletions = pgwiring.Postgres(other, notify, clock.Real{}).Deletions
			}
			want := session.ErrGone
			if mode == "fenced" {
				if err := pg.SetSlotFences(ctx, pool, []int{shard.Hash("u")}, shard.SlotFenced, 1); err != nil {
					t.Fatal(err)
				}
				want = shard.ErrSlotFenced
			} else if _, err := deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "erase", RequestedAt: time.Now()}); err != nil {
				t.Fatal(err)
			}
			if got, err := k.Store.LoadLive(ctx, st.SessionID, deletions); !errors.Is(err, want) || got != nil {
				t.Fatalf("projection=%v err=%v want=%v", got != nil, err, want)
			}
		})
	}
}
