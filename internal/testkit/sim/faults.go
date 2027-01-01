package sim

import (
	"context"
	"errors"
	"fmt"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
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

type flakyLog struct {
	eventlog.Log
	w *World
}

func (l flakyLog) Append(ctx context.Context, scope lifecycle.Scope, expected uint64, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if !l.w.faults || !l.w.chance(0.03) {
		return l.Log.Append(ctx, scope, expected, envelopes, events...)
	}
	l.w.Stats.StoreFaults++
	if l.w.chance(0.5) {
		return 0, &storeFault{}
	}
	if _, err := l.Log.Append(ctx, scope, expected, envelopes, events...); err != nil {
		return 0, err
	}
	return 0, &storeFault{written: true}
}

type inExecTxKey struct{}

func (w *World) wrapSessionTx(base storage.SessionTx) storage.SessionTx {
	if base == nil {
		return nil
	}
	return storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		if w.faults && w.chance(0.02) {
			w.Stats.WakeFaults++
			return storage.SessionCommitResult{}, &storeFault{}
		}
		woke := false
		txCtx := context.WithValue(ctx, inExecTxKey{}, true)
		res, err := base.Transact(txCtx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
			commit, err := fn(txCtx, view)
			if err == nil && commit.Wake != nil && len(commit.Events) > 0 {
				woke = true
			}
			return commit, err
		})
		if err != nil || !woke {
			return res, err
		}
		if w.faults && w.chance(0.02) {
			w.Stats.WakeFaults++
			if ierr := w.interleave(); ierr != nil {
				return res, ierr
			}
			return res, &storeFault{written: true}
		}
		return res, w.interleave()
	})
}

type flakyWaking struct {
	eventlog.WakingLog
	w *World
}

func (l flakyWaking) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, expected uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if ctx.Value(inExecTxKey{}) != nil {
		return l.WakingLog.AppendAndEnqueue(ctx, scope, expected, wake, envelopes, events...)
	}
	if l.w.faults && l.w.chance(0.04) {
		l.w.Stats.WakeFaults++
		if l.w.chance(0.5) {
			return 0, &storeFault{}
		}
		if _, err := l.WakingLog.AppendAndEnqueue(ctx, scope, expected, wake, envelopes, events...); err != nil {
			return 0, err
		}
		if err := l.w.interleave(); err != nil {
			return 0, err
		}
		return 0, &storeFault{written: true}
	}
	head, err := l.WakingLog.AppendAndEnqueue(ctx, scope, expected, wake, envelopes, events...)
	if err != nil {
		return 0, err
	}
	return head, l.w.interleave()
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
