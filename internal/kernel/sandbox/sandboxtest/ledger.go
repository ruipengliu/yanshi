package sandboxtest

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// RunLedger 沿用 SDK 账本的状态、结果、删除与保留期契约，并验证真实 Session 隔离。
func RunLedger(t *testing.T, newLedger func(*testing.T) sandbox.Ledger) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	get := func(t *testing.T, l sandbox.Ledger, sid, call string) *nodesdk.Record {
		t.Helper()
		r, err := l.Get(sid, call)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	t.Run("ClaimStarted", func(t *testing.T) {
		l := newLedger(t)
		const sid = "ses_v1_000_000_s1"
		bound := sandbox.BindLedger(l, sid)
		rec := nodesdk.Record{State: nodesdk.StateStarted, SessionID: sid, UpdatedAt: t0, FirstStartedAt: t0,
			EffectID: "e", DispatchEpoch: 1, DeliveryNo: 1, ExecutionJTI: "x", ApprovalJTI: "a", CommandBindingSHA256: "binding"}
		if _, _, err := sandbox.BindLedger(l, "ses_v1_000_000_s2").ClaimStarted("c", &rec); err == nil {
			t.Fatal("accepted foreign session")
		}
		type result struct {
			claimed  bool
			existing *nodesdk.Record
			err      error
		}
		results := make(chan result, 2)
		start := make(chan struct{})
		for range 2 {
			go func() {
				<-start
				ok, existing, err := bound.ClaimStarted("c", &rec)
				results <- result{ok, existing, err}
			}()
		}
		close(start)
		wins := 0
		for range 2 {
			got := <-results
			if got.err != nil {
				t.Fatal(got.err)
			}
			if got.claimed {
				wins++
			} else if got.existing == nil || *got.existing != rec {
				t.Fatalf("wrong current row: %+v", got.existing)
			}
		}
		if wins != 1 {
			t.Fatalf("claims won: %d", wins)
		}
		next := rec
		next.DeliveryNo = 2
		next.UpdatedAt = t0.Add(time.Minute)
		next.FirstStartedAt = next.UpdatedAt
		next.ExecutionJTI = "y"
		wrong := next
		wrong.CommandBindingSHA256 = "other"
		if ok, _, err := bound.ClaimStarted("c", &wrong); err != nil || ok {
			t.Fatal("binding changed", err)
		}
		if ok, _, err := bound.ClaimStarted("c", &next); err != nil || !ok {
			t.Fatal("retry failed", err)
		}
		next.FirstStartedAt = t0
		if got := get(t, l, sid, "c"); *got != next {
			t.Fatalf("advanced: %+v", got)
		}
		if ok, _, err := bound.ClaimStarted("c", &rec); err != nil || ok {
			t.Fatal("stale delivery", err)
		}
		next.State = nodesdk.StateDone
		next.Result = &v2.InvokeResult{CallId: "c"}
		stale := rec
		stale.State, stale.Result = nodesdk.StateDone, next.Result
		if err := bound.CompleteStarted("c", &stale); !errors.Is(err, nodesdk.ErrClaimLost) {
			t.Fatal("accepted stale completion", err)
		}
		if err := bound.CompleteStarted("c", &next); err != nil {
			t.Fatal(err)
		}
		if err := bound.CompleteStarted("c", &next); !errors.Is(err, nodesdk.ErrClaimLost) {
			t.Fatal("overwrote completed record", err)
		}
		next.Result.CallId = "mutated"
		rec.DispatchEpoch++
		for range 2 {
			ok, done, err := bound.ClaimStarted("c", &rec)
			if err != nil || ok || done == nil || done.State != nodesdk.StateDone || done.Result.GetCallId() != "c" || done.ExecutionJTI != "y" || done.FirstStartedAt != t0 {
				t.Fatalf("done: %+v %v", done, err)
			}
			done.Result.CallId = "changed"
		}
		if err := bound.Forget(sid); err != nil {
			t.Fatal(err)
		}
		next.Result.CallId = "c"
		if err := bound.CompleteStarted("c", &next); !errors.Is(err, nodesdk.ErrClaimLost) {
			t.Fatal("recreated deleted record", err)
		}
		if got := get(t, l, sid, "c"); got.State != nodesdk.StateNew {
			t.Fatal("record resurrected")
		}
	})
	t.Run("StateAndSessionIsolation", func(t *testing.T) {
		l := newLedger(t)
		if r := get(t, l, "ses_v1_000_000_s1", "c"); r.State != nodesdk.StateNew || r.Result != nil {
			t.Fatalf("missing: %+v", r)
		}
		for _, sid := range []string{"ses_v1_000_000_s1", "ses_v1_000_000_s2"} {
			if err := l.Put(sid, "c", &nodesdk.Record{SessionID: sid, State: nodesdk.StateStarted, UpdatedAt: t0}); err != nil {
				t.Fatal(err)
			}
		}
		result := &v2.InvokeResult{CallId: "c", IsError: true, Content: []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "result"}}}}}
		if err := l.Put("ses_v1_000_000_s1", "c", &nodesdk.Record{SessionID: "ses_v1_000_000_s1", State: nodesdk.StateDone, UpdatedAt: t0, Result: result}); err != nil {
			t.Fatal(err)
		}
		if r := get(t, l, "ses_v1_000_000_s1", "c"); r.State != nodesdk.StateDone || r.SessionID != "ses_v1_000_000_s1" || !r.UpdatedAt.Equal(t0) || !r.Result.GetIsError() || r.Result.GetContent()[0].GetText().GetText() != "result" {
			t.Fatalf("result: %+v", r)
		}
		if r := get(t, l, "ses_v1_000_000_s2", "c"); r.State != nodesdk.StateStarted || r.Result != nil {
			t.Fatalf("another session overwritten: %+v", r)
		}
		if r := get(t, l, "ses_v1_000_000_s1", "other"); r.State != nodesdk.StateNew {
			t.Fatal("another call overwritten")
		}
		if err := l.Put("ses_v1_000_000_s1", "bad", &nodesdk.Record{SessionID: "ses_v1_000_000_s2", State: nodesdk.StateStarted}); err == nil {
			t.Fatal("accepted another session's record")
		}
		if err := sandbox.BindLedger(l, "ses_v1_000_000_s1").Forget("ses_v1_000_000_s2"); err == nil {
			t.Fatal("bound ledger forgot another session")
		}
	})
	t.Run("ForgetAndPrune", func(t *testing.T) {
		l := newLedger(t)
		for _, sid := range []string{"ses_v1_000_000_s1", "ses_v1_000_000_s2"} {
			for i, call := range []string{"old", "new"} {
				if err := l.Put(sid, call, &nodesdk.Record{SessionID: sid, State: nodesdk.StateStarted, UpdatedAt: t0.Add(time.Duration(i) * 48 * time.Hour)}); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := l.Forget("ses_v1_000_000_s1"); err != nil {
			t.Fatal(err)
		}
		if exists, err := l.HasSession("ses_v1_000_000_s1"); err != nil || exists {
			t.Fatalf("forgotten session still present: %v, %v", exists, err)
		}
		if exists, err := l.HasSession("ses_v1_000_000_s2"); err != nil || !exists {
			t.Fatalf("other session disappeared: %v, %v", exists, err)
		}
		if err := l.Prune(t0.Add(24 * time.Hour)); err != nil {
			t.Fatal(err)
		}
		for _, sid := range []string{"ses_v1_000_000_s1", "ses_v1_000_000_s2"} {
			for _, call := range []string{"old", "new"} {
				want := nodesdk.StateNew
				if sid == "ses_v1_000_000_s2" && call == "new" {
					want = nodesdk.StateStarted
				}
				if r := get(t, l, sid, call); r.State != want {
					t.Fatalf("%s/%s: state %v, want %v", sid, call, r.State, want)
				}
			}
		}
		if err := l.Prune(t0.Add(72 * time.Hour)); err != nil {
			t.Fatal(err)
		}
		if exists, err := l.HasSession("ses_v1_000_000_s2"); err != nil || exists {
			t.Fatalf("pruned session still present: %v, %v", exists, err)
		}
	})
	t.Run("BoundExecutorPersistsBeforeExecutionAndReplays", func(t *testing.T) {
		l := newLedger(t)
		invoked := 0
		cap := nodesdk.Capability{Spec: &v2.CapabilitySpec{Name: "execute"}, Handler: func(ctx context.Context, _ string) ([]*v2.ContentBlock, error) {
			inv := nodesdk.Invocation(ctx)
			if r := get(t, l, inv.GetSessionId(), inv.GetCallId()); r.State != nodesdk.StateStarted {
				t.Fatal("handler ran before started was persisted")
			}
			invoked++
			return nil, nil
		}}
		for _, sid := range []string{"ses_v1_000_000_s1", "ses_v1_000_000_s2"} {
			for range 2 {
				// 新 Executor 模拟控制器接管；同一外部 ID 在两个 Session 各执行一次。
				e := nodesdk.NewExecutor(sandbox.BindLedger(l, sid), cap)
				if _, err := e.Execute(context.Background(), &v2.Invoke{SessionId: sid, CallId: "same", Capability: "execute"}); err != nil {
					t.Fatal(err)
				}
			}
		}
		if invoked != 2 {
			t.Fatalf("executed %d times, want once per session", invoked)
		}
		// 用真实执行器落盘命令绑定，模拟宿主动作开始后丢失回包。
		inv := &v2.Invoke{SessionId: "ses_v1_000_000_s1", CallId: "crashed", Capability: "execute"}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		interrupted := cap
		interrupted.Handler = func(context.Context, string) ([]*v2.ContentBlock, error) {
			cancel()
			return nil, context.Canceled
		}
		bound := sandbox.BindLedger(l, inv.SessionId)
		if res, err := nodesdk.NewExecutor(bound, interrupted).Execute(ctx, inv); res != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted call returned %v, %v", res, err)
		}
		if rec := get(t, l, inv.SessionId, inv.CallId); rec.State != nodesdk.StateStarted || rec.CommandBindingSHA256 == "" {
			t.Fatal("interrupted call did not preserve command identity")
		}
		e := nodesdk.NewExecutor(bound, cap)
		res, err := e.Execute(t.Context(), inv)
		if err != nil || !res.GetIsError() || res.GetOutcomeKnowledge() != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN || invoked != 2 {
			t.Fatalf("started call executed again: %v, %v, %d", res, err, invoked)
		}
		e = nodesdk.NewExecutor(sandbox.BindLedger(failPut{Ledger: l}, "ses_v1_000_000_s1"), cap)
		if _, err := e.Execute(context.Background(), &v2.Invoke{SessionId: "ses_v1_000_000_s1", CallId: "failed", Capability: "execute"}); err == nil || invoked != 2 {
			t.Fatal("handler ran after started write failed")
		}
	})
}

type failPut struct{ sandbox.Ledger }

func (failPut) Put(string, string, *nodesdk.Record) error { return errors.New("write failed") }
