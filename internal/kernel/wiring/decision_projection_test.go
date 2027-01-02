package wiring_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func activeProjection(t *testing.T, stores storage.CoreStores) (*wiring.Kernel, *session.State) {
	t.Helper()
	sid, err := ids.Sequential("projection").Session("u")
	if err != nil {
		t.Fatal(err)
	}
	return activeProjectionFor(t, stores, sid, "u")
}

func activeProjectionFor(t *testing.T, stores storage.CoreStores, sid, user string) (*wiring.Kernel, *session.State) {
	t.Helper()
	k := wiring.New(stores, wiring.Options{Clock: clock.Real{}, IDs: ids.Sequential})
	st := &session.State{SessionID: sid}
	if err := k.Store.Commit(t.Context(), st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "biz", EndUser: user, Target: &v1.TargetRef{TargetId: "t", Version: "1"},
		}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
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
	for _, change := range []string{"external_tombstone", "separate_authority", "end_user"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			pool, n := pgtest.Fresh(t)
			k, st := activeProjection(t, pgwiring.Postgres(pool, n, clock.Real{}))
			if _, err := k.Service.BuildDecideRequest(ctx, st, "exec"); err != nil {
				t.Fatal(err)
			}
			sid := st.SessionID
			var err error
			switch change {
			case "end_user":
				_, err = k.Service.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "remove", RequestedAt: time.Now()})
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
			}
			if err != nil {
				t.Fatal(err)
			}
			if req, err := k.Service.BuildDecideRequest(ctx, st, "exec"); req != nil || !errors.Is(err, session.ErrGone) {
				t.Fatalf("request built=%t, err=%v, want no request and %v", req != nil, err, session.ErrGone)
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
				e := &v1.Event{Id: "newer"}
				switch change {
				case "new_epoch":
					e.Payload = &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 2, BizVersion: "v1"}}
				case "interrupted":
					e.Payload = &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "exec"}}
				case "closed":
					e.Payload = &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{}}
				}
				if _, err := stores.SessionTx.Transact(ctx, lifecycle.SessionOnly(st.SessionID), func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
					return storage.SessionCommit{ExpectedSeq: st.Seq, Events: []*v1.Event{e}}, nil
				}); err != nil {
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
			opts := service.DecideOptions{CheckDisclosure: func(r *v1.DecideRequest) error {
				calls++
				if r.GetStepToken() != "" || r.GetFactsThrough() != st.Seq {
					t.Fatal("authorization occurred after token issuance or at wrong version")
				}
				var err error
				switch change {
				case "input":
					_, err = k.Stores.SessionTx.Transact(ctx, lifecycle.SessionOnly(st.SessionID), func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
						return storage.SessionCommit{ExpectedSeq: st.Seq, Events: []*v1.Event{{Id: "new", Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec", InputId: "new"}}}}}, nil
					})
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

func projectionProposal(st *session.State) *v1.Proposal {
	return &v1.Proposal{
		ProposalId: "test", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: st.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, NewExactSnapshot: []byte("fixture"),
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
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
			if backend == "postgres_no_cache" {
				k.Store.Snapshots = memstore.New(memstore.Options{}).CoreStores().Snapshots
			}
			before := st.Seq
			start := k.Service.SessionTx
			k.Service.SessionTx = storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
				if _, err := stores.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "remove", RequestedAt: time.Now()}); err != nil {
					t.Fatal(err)
				}
				return start.Transact(ctx, scope, fn)
			})
			st, resp, write, err := k.Service.SubmitProposalWithState(ctx, st, projectionProposal(st), nil)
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
	start := k.Service.SessionTx
	k.Service.SessionTx = storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		allowed = false
		return start.Transact(ctx, scope, fn)
	})
	ctx := service.WithAccess(t.Context(), func(string, string) bool { return allowed })
	before := st.Seq
	st, resp, write, err := k.Service.SubmitProposalWithState(ctx, st, projectionProposal(st), nil)
	if !errors.Is(err, service.ErrNotFound) || resp != nil || write != nil || st.Seq != before {
		t.Fatalf("response=%v events=%d err=%v", resp != nil, len(write.Events()), err)
	}
}

func TestProjectionDoesNotTrustIndexOwner(t *testing.T) {
	for _, mode := range []string{"different_user", "different_line", "different_pool", "deleted"} {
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
			deletions := k.Stores.Deletions
			if mode == "different_pool" {
				other, notify := pgtest.Fresh(t)
				deletions = pgwiring.Postgres(other, notify, clock.Real{}).Deletions
			}
			if _, err := deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "erase", RequestedAt: time.Now()}); err != nil {
				t.Fatal(err)
			}
			if got, err := k.Store.LoadLive(ctx, st.SessionID, deletions); !errors.Is(err, session.ErrGone) || got != nil {
				t.Fatalf("projection=%v err=%v want=%v", got != nil, err, session.ErrGone)
			}
		})
	}
}
