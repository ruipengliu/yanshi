package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

type duringEndUserDeletion func(context.Context) error

func (f duringEndUserDeletion) DeleteEndUser(ctx context.Context, _, _ string) error {
	return f(ctx)
}

func TestEndUserBarrierWithdrawsSessionAndAllowsReuseAfterGrace(t *testing.T) {
	ctx := context.Background()
	c := clock.Real{}
	log, q, d := memlog.New(), memqueue.New(c), lifecycle.NewMemDeletions()
	x := lifecycle.NewMemIndex()
	svc := &service.Service{
		Store:   &session.Store{Log: log, Waking: log.Waking(q), IDs: ids.Sequential("id"), Clock: c, Deletions: d},
		Targets: serviceTargets(t, "a"), Index: x, Deletions: d, Janitor: memqueue.New(c),
	}
	create := func() (string, error) {
		return svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	}
	req, err := svc.DeleteEndUser(ctx, "bl", "u", duringEndUserDeletion(func(ctx context.Context) error {
		if sid, err := create(); !errors.Is(err, service.ErrNotFound) || sid != "" {
			t.Fatalf("create during deletion = %q, %v", sid, err)
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	barrier, err := d.GetEndUser(ctx, "bl", "u")
	if err != nil || len(barrier.Sessions) != 1 {
		t.Fatalf("barrier = %+v, %v", barrier, err)
	}
	sid := barrier.Sessions[0]
	if _, err := svc.Load(ctx, sid); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("withdrawn session readable: %v", err)
	}
	tomb, err := d.Get(ctx, sid)
	if err != nil || tomb.RequestID != req {
		t.Fatalf("withdrawal = %+v, %v", tomb, err)
	}
	if retry, err := svc.DeleteEndUser(ctx, "bl", "u"); err != nil || retry != req {
		t.Fatalf("retry = %s, %v", retry, err)
	}
	now := c.Now()
	if err := log.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if err := x.Delete(ctx, "u", sid); err != nil {
		t.Fatal(err)
	}
	if err := d.Complete(ctx, sid, now); err != nil {
		t.Fatal(err)
	}
	if err := d.CompleteEndUser(ctx, barrier, now, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := create(); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("create in grace period = %v", err)
	}
	barrier, err = d.GetEndUser(ctx, "bl", "u")
	if err != nil {
		t.Fatal(err)
	}
	for _, sid := range barrier.Sessions {
		if err := log.Delete(ctx, sid); err != nil {
			t.Fatal(err)
		}
		if err := x.Delete(ctx, "u", sid); err != nil {
			t.Fatal(err)
		}
		if err := d.Complete(ctx, sid, now); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.CompleteEndUser(ctx, barrier, now, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := d.PruneEndUsers(ctx, now.Add(time.Hour), 10, nil); err != nil {
		t.Fatal(err)
	}
	if sid, err := create(); err != nil || sid == "" {
		t.Fatalf("create after grace = %q, %v", sid, err)
	}
}

type delayedSessionCreation struct {
	eventlog.Log
	beforeAppend func() error
}

func (l *delayedSessionCreation) Append(ctx context.Context, scope lifecycle.Scope, expected uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	if hook := l.beforeAppend; hook != nil {
		l.beforeAppend = nil
		if err := hook(); err != nil {
			return 0, err
		}
	}
	return l.Log.Append(ctx, scope, expected, envelopes, events...)
}

func TestEndUserDeletionCompletesBeforeInFlightSessionAppend(t *testing.T) {
	ctx := context.Background()
	c := clock.NewFake(time.Unix(1000, 0))
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "a", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	stores := wiring.Memory(c)
	log := &delayedSessionCreation{Log: stores.Log}
	stores.Log = log
	core := wiring.New(stores, wiring.Options{Clock: c, Targets: reg})
	j := core.Janitor("j", nil, nil, 0)
	log.beforeAppend = func() error {
		if _, err := core.Service.DeleteEndUser(ctx, "bl", "u"); err != nil {
			return err
		}
		if _, err := j.Step(ctx); err != nil {
			return err
		}
		return j.Sweep(ctx)
	}
	if sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"}); sid != "" || !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("late append = %q, %v", sid, err)
	}
	b, err := stores.Deletions.GetEndUser(ctx, "bl", "u")
	if err != nil || b.CompletedAt.IsZero() || len(b.Sessions) != 1 {
		t.Fatalf("completed barrier = %+v, %v", b, err)
	}
	if events, err := eventlog.ReadAll(ctx, stores.Log, b.Sessions[0], 0); err != nil || len(events) != 0 {
		t.Fatalf("resurrected log = %v, %v", events, err)
	}
	if _, err := stores.Index.Get(ctx, "u", b.Sessions[0]); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("resurrected index = %v", err)
	}
}
