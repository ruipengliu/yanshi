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
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// 外部审核和定时披露在会话写锁之外执行。注销无需等待各会话的异步清理。
func TestCommitRechecksOwnerAfterDecision(t *testing.T) {
	for _, kind := range []string{"input", "fire", "skip"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			s, clk, sid := scheduleService(t, "UTC")
			s.Deletions = lifecycle.NewMemDeletions()
			s.Store.Deletions = s.Deletions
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
				s.Moderator = outputReview(erase)
				result, err := s.SubmitWithID(ctx, sid, "private", model.TextBlocks("private"))
				if result != nil || !errors.Is(err, service.ErrNotFound) {
					t.Errorf("input exposed receipt=%t err=%v", result != nil, err)
				}
			} else {
				s.Policy = &policy.Evaluator{Clock: clk, Hooks: []policy.RiskHook{prepareRisk(func(policy.DisclosureRequest) policy.DisclosureDecision {
					erase()
					if kind == "skip" {
						return policy.DisclosureDecision{Decision: policy.Deny}
					}
					return policy.DisclosureDecision{Decision: policy.Allow}
				})}}
				if err := s.FireSchedule(ctx, st, "one"); !errors.Is(err, session.ErrGone) {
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
