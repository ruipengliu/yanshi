package sim

import (
	"context"
	"errors"
	"fmt"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type storeFault struct{ written bool }

func (f *storeFault) Error() string {
	if f.written {
		return "simulated storage failure (append applied)"
	}
	return "simulated storage failure"
}

func (w *World) wrapSessionTx(base storage.SessionTx, injectNonWaking bool) storage.SessionTx {
	if base == nil {
		return nil
	}
	return storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		var woke, hadEvents bool
		res, err := base.Transact(ctx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
			commit, err := fn(txCtx, view)
			if err != nil || commit.Empty() {
				return commit, err
			}
			woke = commit.Wake != nil && len(commit.Events) > 0
			hadEvents = len(commit.Events) > 0
			if !w.faults {
				return commit, nil
			}
			if woke && w.chance(0.02) {
				w.Stats.WakeFaults++
				return storage.SessionCommit{}, &storeFault{}
			}
			if injectNonWaking && !woke && hadEvents && w.chance(0.015) {
				w.Stats.StoreFaults++
				return storage.SessionCommit{}, &storeFault{}
			}
			return commit, nil
		})
		if err != nil {
			return res, err
		}
		if woke {
			if w.faults && w.chance(0.02) {
				w.Stats.WakeFaults++
				if ierr := w.interleave(); ierr != nil {
					return res, ierr
				}
				return res, &storeFault{written: true}
			}
			return res, w.interleave()
		}
		if injectNonWaking && hadEvents && w.faults && w.chance(0.015) {
			w.Stats.StoreFaults++
			return res, &storeFault{written: true}
		}
		return res, nil
	})
}

var errDirectoryDown = errors.New("sim: node directory unavailable")

type flakyDirectory struct {
	node.Directory
	w *World
}

func (d flakyDirectory) List(ctx context.Context, scope node.Scope) ([]*node.Info, error) {
	if d.w.faults && d.w.chance(0.05) {
		d.w.Stats.CatalogFaults++
		return nil, errDirectoryDown
	}
	return d.Directory.List(ctx, scope)
}

type poolQueue struct {
	workqueue.Queue
	w *World
}

func (q poolQueue) Claim(ctx context.Context, holder string, ttl time.Duration, pool workqueue.Pool) (*workqueue.Lease, error) {
	l, err := q.Queue.Claim(ctx, holder, ttl, pool)
	if err == nil && !pool.Admits(l.Class) {
		q.w.poolViolation = fmt.Errorf("invariant: %s claimed %s outside pool %+v", holder, l.SessionID, pool)
	}
	if err == nil && l.Class.Priority == workqueue.Resumed {
		q.w.Stats.ResumedClaims++
	}
	return l, err
}

type simNodeAuth struct{}

func (simNodeAuth) Authenticate(_ context.Context, h *v1.Hello) (node.Identity, error) {
	return node.Identity{BusinessLine: h.GetBusinessLine(), EndUser: h.GetEndUser()}, nil
}
