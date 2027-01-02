package pglog_test

import (
	"context"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func batchSessionTx(l *pglog.Log, q *pgqueue.Queue) storage.SessionTx {
	return storage.SessionTxFunc(func(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		c, err := fn(ctx, nil)
		if err != nil {
			return storage.SessionCommitResult{}, err
		}
		effScope, err := storage.ValidateSessionCommit(scope, c)
		if err != nil {
			return storage.SessionCommitResult{}, err
		}
		if c.Empty() {
			return storage.SessionCommitResult{}, nil
		}
		head, err := l.CommitBatch(ctx, effScope, c.ExpectedSeq, q, c.Wake, c.Outbox, c.Events...)
		return storage.SessionCommitResult{HeadSeq: head}, err
	})
}

func TestMemstoreEventLogContract(t *testing.T) {
	runEventLogConformance(t, func(*testing.T) (eventlog.Log, storage.SessionTx) {
		c := memstore.New(memstore.Options{}).CoreStores()
		return c.Log, c.SessionTx
	})
}

func TestConformance(t *testing.T) {
	runEventLogConformance(t, func(t *testing.T) (eventlog.Log, storage.SessionTx) {
		l := pglog.New(pgtest.Fresh(t))
		return l, batchSessionTx(l, nil)
	})
}
