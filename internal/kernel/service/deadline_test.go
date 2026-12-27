package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestCreateDeleteAt(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	svc := &service.Service{Store: &session.Store{Log: memlog.New(), Clock: clk, IDs: ids.Sequential("s")}, Targets: serviceTargets(t, "a"), Index: lifecycle.NewMemIndex()}
	for _, at := range []time.Time{clk.Now(), clk.Now().Add(-time.Second)} {
		if _, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a", DeleteAt: at}); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("deadline %v: %v", at, err)
		}
	}
	for _, at := range []time.Time{{}, clk.Now().Add(time.Hour)} {
		sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a", DeleteAt: at})
		if err != nil {
			t.Fatal(err)
		}
		st, err := svc.Load(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		indexed, err := svc.Index.Get(ctx, "u", sid)
		if err != nil || !indexed.DeleteAt.Equal(at) {
			t.Fatalf("index: %+v, %v", indexed, err)
		}
		if at.IsZero() {
			if st.Created.GetDeleteAt() != nil {
				t.Fatal("unset deadline was persisted")
			}
		} else if !st.Created.GetDeleteAt().AsTime().Equal(at) {
			t.Fatal("event lost deadline")
		}
	}
}

type delayedHistoryHead struct {
	eventlog.Log
	wait func()
}

func (delayedHistoryHead) CoversDeletions(d lifecycle.Deletions) bool { return d == nil }

func (log delayedHistoryHead) CheckLiveHead(ctx context.Context, scope lifecycle.Scope, expected uint64) (bool, error) {
	log.wait()
	return eventlog.CheckLiveHead(ctx, log.Log, nil, scope, expected)
}

func TestHistoryExpiryDuringHeadCheck(t *testing.T) {
	ctx := t.Context()
	svc, clk, _ := scheduleService(t, "UTC")
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a", DeleteAt: clk.Now().Add(time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	st, err := svc.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.AuthorizeModelHistory(ctx, st); err != nil {
		t.Fatalf("initial check: %v", err)
	}
	var reads int
	svc.Store.Log = delayedHistoryHead{Log: svc.Store.Log, wait: func() {
		reads++
		clk.Advance(time.Second)
	}}
	if err := svc.AuthorizeModelHistory(ctx, st); !errors.Is(err, policy.ErrDenied) || reads != 1 {
		t.Errorf("expired during head check: reads=%d err=%v", reads, err)
	}
}
