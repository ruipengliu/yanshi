package session

import (
	"context"
	"errors"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// updateFixture 是一个有活跃 Run（r1，Attempt 1）的 Session，以及读写它的 Store 与已加载的投影。
func updateFixture(t *testing.T, cores storage.CoreStores) (*Store, *State) {
	t.Helper()
	ctx := context.Background()
	if err := testAppend(ctx, cores.SessionTx, "s", 0, build(created(), requested("r1"), attempt("r1", 1))...); err != nil {
		t.Fatal(err)
	}
	store := &Store{Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("e"), Clock: clock.Real{}}
	st, err := store.Load(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	return store, st
}

func head(t *testing.T, log eventlog.Log) uint64 {
	t.Helper()
	events, err := eventlog.ReadAll(context.Background(), log, "s", 0)
	if err != nil {
		t.Fatal(err)
	}
	return uint64(len(events))
}

// 冲突后以同步后的投影重新决策，而不是重放原来的事件。
func TestUpdateRedecidesAfterConflict(t *testing.T) {
	ctx := context.Background()
	cores := memstore.New(memstore.Options{}).CoreStores()
	store, st := updateFixture(t, cores)
	var seen []uint64
	err := store.Update(ctx, st, func(st *State) (Decision, error) {
		seen = append(seen, st.Seq)
		if len(seen) == 1 {
			// 决策与提交之间，另一个写入方追加了事件。
			other, err := store.Load(ctx, "s")
			if err != nil {
				return Decision{}, err
			}
			if err := store.Commit(ctx, other, steered("r1")); err != nil {
				return Decision{}, err
			}
		}
		return Decision{Events: []*v1.Event{steered("r1")}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[0] != 3 || seen[1] != 4 {
		t.Fatalf("decide saw seqs %v, want [3 4]", seen)
	}
	if st.Seq != 5 || head(t, cores.Log) != 5 {
		t.Fatalf("state seq = %d, log head = %d, want 5", st.Seq, head(t, cores.Log))
	}
}

func TestUpdateStopsOnDecideError(t *testing.T) {
	cores := memstore.New(memstore.Options{}).CoreStores()
	store, st := updateFixture(t, cores)
	boom := errors.New("boom")
	calls := 0
	err := store.Update(context.Background(), st, func(*State) (Decision, error) {
		calls++
		return Decision{Events: []*v1.Event{steered("r1")}}, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the decide error itself", err)
	}
	if calls != 1 || head(t, cores.Log) != 3 || st.Seq != 3 {
		t.Fatalf("calls = %d, log head = %d, seq = %d; want 1 call and nothing written", calls, head(t, cores.Log), st.Seq)
	}
}

func TestUpdateZeroEventsWritesNothing(t *testing.T) {
	cores := memstore.New(memstore.Options{}).CoreStores()
	store, st := updateFixture(t, cores)
	calls := 0
	err := store.Update(context.Background(), st, func(*State) (Decision, error) {
		calls++
		return Decision{Wake: true}, nil // Wake 不带事件时同样不写、不入队
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || head(t, cores.Log) != 3 || st.Seq != 3 {
		t.Fatalf("calls = %d, log head = %d, seq = %d; want 1 call and nothing written", calls, head(t, cores.Log), st.Seq)
	}
}

// 校验错误不重试：同样的写入再试也不会成功。
func TestUpdateReturnsInvalid(t *testing.T) {
	cores := memstore.New(memstore.Options{}).CoreStores()
	store, st := updateFixture(t, cores)
	calls := 0
	err := store.Update(context.Background(), st, func(*State) (Decision, error) {
		calls++
		return Decision{Events: []*v1.Event{completed("r2", 1)}}, nil
	})
	if !errors.Is(err, ErrInvalid) || calls != 1 || head(t, cores.Log) != 3 {
		t.Fatalf("err = %v, calls = %d, log head = %d; want ErrInvalid after 1 call, nothing written", err, calls, head(t, cores.Log))
	}
}

func TestUpdateWake(t *testing.T) {
	ctx := context.Background()
	ready := func(q workqueue.Queue) int {
		depths, err := q.Depths(ctx)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, d := range depths {
			n += d.Ready
		}
		return n
	}
	t.Run("wake", func(t *testing.T) {
		cores := memstore.New(memstore.Options{}).CoreStores()
		store, st := updateFixture(t, cores)
		if err := store.Update(ctx, st, func(*State) (Decision, error) {
			return Decision{Events: []*v1.Event{steered("r1")}, Wake: true}, nil
		}); err != nil {
			t.Fatal(err)
		}
		if head(t, cores.Log) != 4 || ready(cores.Queue) != 1 {
			t.Fatalf("log head = %d, ready = %d; want 4 and 1", head(t, cores.Log), ready(cores.Queue))
		}
	})
	t.Run("no wake", func(t *testing.T) {
		cores := memstore.New(memstore.Options{}).CoreStores()
		store, st := updateFixture(t, cores)
		if err := store.Update(ctx, st, func(*State) (Decision, error) {
			return Decision{Events: []*v1.Event{steered("r1")}}, nil
		}); err != nil {
			t.Fatal(err)
		}
		if head(t, cores.Log) != 4 || ready(cores.Queue) != 0 {
			t.Fatalf("log head = %d, ready = %d; want 4 and 0", head(t, cores.Log), ready(cores.Queue))
		}
	})
	t.Run("no session tx", func(t *testing.T) {
		cores := memstore.New(memstore.Options{}).CoreStores()
		store, st := updateFixture(t, cores)
		store.SessionTx = nil
		err := store.Update(ctx, st, func(*State) (Decision, error) {
			return Decision{Events: []*v1.Event{steered("r1")}, Wake: true}, nil
		})
		if !errors.Is(err, ErrNoSessionTx) || head(t, cores.Log) != 3 {
			t.Fatalf("err = %v, log head = %d; want ErrNoSessionTx and nothing written", err, head(t, cores.Log))
		}
	})
}

// 日志在决策与提交之间被删除：冲突后同步读不到新事件，返回 ErrGone，不再重试。
func TestUpdateGoneAfterDeletion(t *testing.T) {
	ctx := context.Background()
	cores := memstore.New(memstore.Options{}).CoreStores()
	store, st := updateFixture(t, cores)
	calls := 0
	err := store.Update(ctx, st, func(*State) (Decision, error) {
		calls++
		if err := cores.Log.Delete(ctx, "s"); err != nil {
			return Decision{}, err
		}
		return Decision{Events: []*v1.Event{steered("r1")}}, nil
	})
	if !errors.Is(err, ErrGone) || calls != 1 || head(t, cores.Log) != 0 {
		t.Fatalf("err = %v, calls = %d, log head = %d; want ErrGone after 1 call, empty log", err, calls, head(t, cores.Log))
	}
}

// alwaysConflictingTx 每次提交都先让日志前进一条（别的写入方抢先），再报告冲突。
type alwaysConflictingTx struct{ storage.SessionTx }

func (t alwaysConflictingTx) Transact(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	var expected uint64
	if _, err := t.SessionTx.Transact(ctx, scope, func(ctx context.Context, v storage.SessionView) (storage.SessionCommit, error) {
		commit, err := fn(ctx, v)
		if err != nil {
			return commit, err
		}
		expected = commit.ExpectedSeq
		return storage.SessionCommit{ExpectedSeq: expected, Events: []*v1.Event{steered("r1")}}, nil
	}); err != nil {
		return storage.SessionCommitResult{}, err
	}
	return storage.SessionCommitResult{}, storage.ErrConflict
}

func TestUpdateTooManyConflicts(t *testing.T) {
	ctx := context.Background()
	cores := memstore.New(memstore.Options{}).CoreStores()
	store, st := updateFixture(t, cores)
	store.SessionTx = alwaysConflictingTx{cores.SessionTx}
	calls := 0
	err := store.Update(ctx, st, func(*State) (Decision, error) {
		calls++
		return Decision{Events: []*v1.Event{steered("r1")}}, nil
	})
	if !errors.Is(err, ErrTooManyConflicts) {
		t.Fatalf("err = %v, want ErrTooManyConflicts", err)
	}
	if calls != MaxCommitRetries {
		t.Fatalf("decide called %d times, want %d", calls, MaxCommitRetries)
	}
	// 每次冲突后都同步到了别人追加的事件。
	if want := uint64(3 + MaxCommitRetries); st.Seq != want {
		t.Fatalf("seq = %d, want %d", st.Seq, want)
	}
}

// 外层事务负责回滚与重试。单次提交通知调用者冲突，不同步也不消费投影。
func TestCommitDecisionReturnsConflictWithoutSync(t *testing.T) {
	cores := memstore.New(memstore.Options{}).CoreStores()
	store, st := updateFixture(t, cores)
	if err := store.Commit(t.Context(), st.Clone(), steered("r1")); err != nil {
		t.Fatal(err)
	}
	err := store.CommitDecision(t.Context(), st, Decision{Events: []*v1.Event{steered("r1")}})
	if !errors.Is(err, eventlog.ErrConflict) || st.Seq != 3 || head(t, cores.Log) != 4 {
		t.Fatalf("single attempt got err=%v seq=%d head=%d", err, st.Seq, head(t, cores.Log))
	}
}
