package modelstream_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream/modelstreamtest"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream/pgmodelstream"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestStores(t *testing.T) {
	t.Run("Memory", func(t *testing.T) {
		modelstreamtest.Run(t, func(_ *testing.T, clk *clock.Fake) modelstream.Store {
			return modelstream.NewMem(clk)
		})
	})
	t.Run("Postgres", func(t *testing.T) {
		modelstreamtest.Run(t, func(t *testing.T, clk *clock.Fake) modelstream.Store {
			pool, _ := pgtest.Fresh(t)
			return pgmodelstream.Store{Pool: pool, Clock: clk}
		})
	})
}

func TestPostgresCancellationNotificationAndDeletion(t *testing.T) {
	pool, notifier := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner := pgmodelstream.Store{Pool: pool}
	canceller := pgmodelstream.Store{Pool: pool, Notifier: notifier}
	key := modelstream.Key{SessionID: "model_session", Key: "model_run", Generation: 1}
	lease, err := modelstream.Admit(ctx, owner, key, modelstream.Model, "owner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	checked, stopped := make(chan struct{}, 1), make(chan error, 1)
	go func() {
		stopped <- notifier.WaitFor(ctx, pg.TopicModelStreams, key.SessionID, func(ctx context.Context) (bool, error) {
			r, err := owner.Get(ctx, key)
			if err == nil && r.Cancel.ID == "cancel" {
				return true, nil
			}
			select {
			case checked <- struct{}{}:
			default:
			}
			return false, err
		})
	}()
	select {
	case <-checked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := modelstream.Cancel(ctx, canceller, key, "cancel", "requested"); err != nil {
		t.Fatal(err)
	}
	if err := <-stopped; err != nil {
		t.Fatalf("未收到可重查持久取消的通知: %v", err)
	}

	d := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
	if _, err := d.Mark(ctx, &lifecycle.Tombstone{SessionID: key.SessionID, BusinessLine: "biz", RequestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := canceller.DeleteSession(ctx, key.SessionID); err != nil {
		t.Fatal(err)
	}
	if _, err := modelstream.Admit(ctx, owner, key, modelstream.Model, "late", time.Minute); !errors.Is(err, modelstream.ErrDeleted) {
		t.Fatalf("删除后准入 %v", err)
	}
	if _, err := modelstream.Finish(ctx, owner, lease, "", nil); !errors.Is(err, modelstream.ErrFenced) {
		t.Fatalf("删除后旧 owner 写入 %v", err)
	}
	if ok, err := owner.HasSession(ctx, key.SessionID); err != nil || ok {
		t.Fatalf("删除后有残留 %v，错误 %v", ok, err)
	}
}
