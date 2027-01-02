package sim

import (
	"context"
	"errors"
	"fmt"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// keyedCreateCheck 保留一个 (业务线, EndUser, 键) 的创建历史，日志清除后仍能发现重复写入。
type keyedCreateCheck struct {
	request    service.CreateRequest
	sid        string
	writes     int
	wantWrites int
}

func wrapKeyedCreateTx(base storage.SessionTx, check *keyedCreateCheck, beforeAppend, afterAppend func(string) error) storage.SessionTx {
	return storage.SessionTxFunc(func(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		sid := scope.SessionID
		if check.sid != sid {
			return storage.SessionCommitResult{}, fmt.Errorf("invariant: keyed create switched session")
		}
		if beforeAppend != nil {
			if err := beforeAppend(sid); err != nil {
				return storage.SessionCommitResult{}, err
			}
		}
		hasCreated := false
		res, err := base.Transact(ctx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
			commit, err := fn(txCtx, view)
			if err != nil {
				return commit, err
			}
			for _, e := range commit.Events {
				if e.GetSessionCreated() != nil {
					hasCreated = true
					break
				}
			}
			return commit, nil
		})
		if err == nil && hasCreated {
			check.writes++
			if afterAppend != nil {
				if aerr := afterAppend(sid); aerr != nil {
					return res, aerr
				}
			}
		}
		return res, err
	})
}

func (w *World) attemptKeyedCreate(check *keyedCreateCheck, beforeAppend, afterAppend func(string) error) (string, error) {
	storeTx, svcTx := w.store.SessionTx, w.svc.SessionTx
	wrapped := wrapKeyedCreateTx(storeTx, check, beforeAppend, afterAppend)
	w.store.SessionTx = wrapped
	w.svc.SessionTx = wrapped
	defer func() {
		w.store.SessionTx = storeTx
		w.svc.SessionTx = svcTx
	}()
	return w.svc.Create(context.Background(), check.request)
}

func (w *World) exerciseKeyedCreates() error {
	ctx := context.Background()
	for _, mode := range []string{"reply", "delete-before", "delete-after", "logout", "logout-after"} {
		check := keyedCreateCheck{wantWrites: 1, request: service.CreateRequest{
			BusinessLine: simBusinessLine, EndUser: "sim-create-" + mode, TargetID: simTargetID, IdempotencyKey: "intent",
		}}
		req := check.request
		sid, err := ids.KeyedSessionID(w.svc.SessionKeySecret, req.BusinessLine, req.EndUser, req.IdempotencyKey)
		if err != nil {
			return err
		}
		check.sid = sid
		var beforeAppend, afterAppend func(string) error
		switch mode {
		case "delete-before", "delete-after":
			remove := func(sid string) error {
				if err := w.svc.Delete(ctx, sid, "end_user", ""); err != nil {
					return err
				}
				w.Stats.CreateDeletionRaces++
				return nil
			}
			if mode == "delete-before" {
				// 索引已绑定、日志未提交，删除必须挡住第一次追加。
				check.wantWrites = 0
				beforeAppend = remove
			} else {
				// 已追加、调用还未返回，写后检查必须隐藏会话并触发清理。
				afterAppend = remove
			}
		case "logout", "logout-after":
			logout := func() error {
				if _, err := w.svc.DeleteEndUser(ctx, req.BusinessLine, req.EndUser); err != nil {
					return err
				}
				w.deletedUsers = append(w.deletedUsers, req.EndUser)
				w.Stats.CreateEndUserDeletionRaces++
				return nil
			}
			if mode == "logout" {
				// 注销扫描后迟到的索引仍须清理，且不得再追加创建事件。
				w.endUserWriteBefore = true
				w.endUserWriteHook = logout
				check.wantWrites = 0
			} else {
				// 创建事实已经提交，写后核验必须隐藏结果并清理唯一的一次追加。
				afterAppend = func(string) error { return logout() }
			}
		}
		got, err := w.attemptKeyedCreate(&check, beforeAppend, afterAppend)
		if w.endUserWriteHook != nil {
			return fmt.Errorf("invariant: keyed create (%s) did not reach the index", mode)
		}
		if check.writes != check.wantWrites {
			return fmt.Errorf("invariant: keyed create (%s) wrote %d SessionCreated events, want %d: %w", mode, check.writes, check.wantWrites, err)
		}
		w.tracef("keyed create %s (%s)", sid, mode)
		if mode == "reply" {
			if err != nil || got != sid {
				return fmt.Errorf("create before lost reply: %w", err)
			}
			// 客户端没有收到第一次的 ID，只能带原来的键重试。
			w.Stats.CreateRepliesLost++
			got, err := w.attemptKeyedCreate(&check, nil, nil)
			if err != nil || got != sid || check.writes != check.wantWrites {
				return fmt.Errorf("invariant: retry after lost create reply for %s returned %s, %w, writes %d", sid, got, err, check.writes)
			}
			w.Stats.CreateReplays++
			if err := w.svc.Delete(ctx, sid, "end_user", ""); err != nil {
				return err
			}
		} else if got != "" || !errors.Is(err, service.ErrNotFound) {
			return fmt.Errorf("invariant: keyed create during %s returned %w, want not_found", mode, err)
		}
		if err := w.retryDeletedKeyedCreate(&check); err != nil {
			return err
		}
		w.deleted = append(w.deleted, sid)
		w.keyedCreates = append(w.keyedCreates, check)
	}
	return nil
}

func (w *World) retryDeletedKeyedCreate(check *keyedCreateCheck) error {
	got, err := w.attemptKeyedCreate(check, nil, nil)
	if got != "" || !errors.Is(err, service.ErrNotFound) || check.writes != check.wantWrites {
		return fmt.Errorf("invariant: retry of deleted keyed Session %s returned %s, %w, writes %d", check.sid, got, err, check.writes)
	}
	return nil
}

func (w *World) checkDeletedKeyedCreates() error {
	ctx := context.Background()
	for i := range w.keyedCreates {
		check := &w.keyedCreates[i]
		sid := check.sid
		// 在 Janitor 删除日志和索引、注销屏障也已移除后，只有 Session 删除记录还能拦截旧键。
		if err := w.retryDeletedKeyedCreate(check); err != nil {
			return err
		}
		if events, err := w.log.Read(ctx, sid, 0, 1); err != nil || len(events) != 0 {
			return fmt.Errorf("invariant: deleted keyed Session %s has Events after retry: %d, %w", sid, len(events), err)
		}
		if _, err := w.index.Get(ctx, check.request.EndUser, sid); !errors.Is(err, lifecycle.ErrNotFound) {
			return fmt.Errorf("invariant: deleted keyed Session %s has index after retry: %w", sid, err)
		}
	}
	return nil
}
