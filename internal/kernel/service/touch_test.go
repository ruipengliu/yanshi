package service_test

import (
	"context"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type testTargets struct{ target.Registry }

func (t testTargets) SelectTarget(bl, id, version string) (*v2.TargetRef, error) {
	if version == "" {
		v, err := t.DefaultVersion(bl, id)
		if err != nil {
			return nil, err
		}
		version = v
	}
	entry, err := t.Resolve(bl, id, version)
	if err != nil {
		return nil, err
	}
	return &v2.TargetRef{TargetId: entry.ID, Version: entry.Version}, nil
}

func (t testTargets) AllowsTarget(bl, id string) bool { return t.Allows(bl, id) }

func serviceTargets(t *testing.T, ids ...string) service.TargetSelector {
	t.Helper()
	defs := make([]*target.Target, 0, len(ids))
	for _, id := range ids {
		defs = append(defs, &target.Target{
			BusinessLine: "bl", ID: id, Version: "1", Default: true,
			Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
		})
	}
	reg, err := target.NewRegistry(defs...)
	if err != nil {
		t.Fatal(err)
	}
	return testTargets{reg}
}

func TestIndexTouchedAtMostEveryMinute(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC))
	mlog, mq := memlog.New(), memqueue.New(clk)
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clk}
	index := lifecycle.NewMemIndex()
	svc := &service.Service{Store: store, Targets: serviceTargets(t, "a"), Index: index}
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	lastInput := func() time.Time {
		t.Helper()
		x, err := index.Get(ctx, "u", sid)
		if err != nil {
			t.Fatal(err)
		}
		return x.LastInputAt
	}
	finish := func() {
		t.Helper()
		st, _ := svc.Load(ctx, sid)
		a := st.Active()
		if err := store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: a.ExecID, By: "test"}}}); err != nil {
			t.Fatal(err)
		}
	}
	submit := func() {
		t.Helper()
		if _, err := svc.Submit(ctx, sid, model.TextBlocks("hi")); err != nil {
			t.Fatal(err)
		}
		finish()
	}
	clk.Advance(time.Hour)
	submit()
	first := clk.Now()
	if !lastInput().Equal(first) {
		t.Fatalf("first input not recorded: %v", lastInput())
	}
	clk.Advance(lifecycle.TouchEvery / 4)
	submit()
	if !lastInput().Equal(first) {
		t.Fatalf("index touched again within the same period: %v", lastInput())
	}
	writes := 0
	for range 12 {
		before := lastInput()
		clk.Advance(50 * time.Second)
		submit()
		if !lastInput().Equal(before) {
			writes++
		}
		if lag := clk.Now().Sub(lastInput()); lag >= lifecycle.TouchEvery {
			t.Fatalf("index lags the latest input by %s", lag)
		}
	}
	if writes == 12 {
		t.Fatal("every input touched the index")
	}
}
