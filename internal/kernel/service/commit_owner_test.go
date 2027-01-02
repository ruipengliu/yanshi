package service_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

// 外部策略与定时披露在会话写锁之外执行。注销无需等待各会话的异步清理。
func TestCommitRechecksOwnerAfterDecision(t *testing.T) {
	for _, kind := range []string{"input", "fire", "skip"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC))
			cores := memstore.New(memstore.Options{Now: clk.Now}).CoreStores()
			d := cores.Deletions
			s := &service.Service{
				Store:            &session.Store{Log: cores.Log, SessionTx: cores.SessionTx, Deletions: d, Clock: clk, IDs: ids.Sequential("s")},
				InputAcceptances: cores.InputIndex,
				Interactions:     cores.Interactions,
				Deletions:        d,
				Targets:          serviceTargets(t, "a"),
			}
			sid, err := s.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
			if err != nil {
				t.Fatal(err)
			}
			deleted := false
			erase := func() {
				if _, err := s.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
					BusinessLine: "bl", EndUser: "u", RequestID: "remove", RequestedAt: clk.Now(),
				}); err != nil {
					t.Fatal(err)
				}
				deleted = true
			}
			if kind != "input" {
				if _, err := s.CreateSchedule(ctx, sid, scheduleReq("one")); err != nil {
					t.Fatal(err)
				}
				clk.Advance(time.Hour)
			}
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			before := st.Seq
			if kind == "input" {
				s.Policy = &policy.Evaluator{External: outputReview(func() bool {
					erase()
					return true
				})}
				result, err := s.SubmitWithID(ctx, sid, "private", testTextBlocks("private"))
				if result != nil || !errors.Is(err, service.ErrNotFound) {
					t.Errorf("input exposed receipt=%t err=%v", result != nil, err)
				}
			} else {
				s.Policy = &policy.Evaluator{Clock: clk, External: preparePolicy(func(spipolicy.Request) spipolicy.Decision {
					erase()
					if kind == "skip" {
						return spipolicy.Decision{Allow: false}
					}
					return spipolicy.Decision{Allow: true}
				})}
				if _, err := s.FireSchedule(ctx, st, "one"); !errors.Is(err, session.ErrGone) {
					t.Errorf("schedule err=%v", err)
				}
			}
			if !deleted {
				t.Fatal("owner deletion hook not called")
			}
			tail, err := eventlog.ReadAll(ctx, s.Store.Log, sid, before)
			if err != nil || len(tail) != 0 || st.Seq != before {
				t.Fatalf("after erasure appended=%d err=%v", len(tail), err)
			}
		})
	}
}
