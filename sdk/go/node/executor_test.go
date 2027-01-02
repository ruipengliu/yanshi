package node

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func text(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

func resultText(r *v1.InvokeResult) string {
	var b strings.Builder
	for _, c := range r.GetContent() {
		b.WriteString(c.GetText().GetText())
	}
	return b.String()
}

func ledgers(t *testing.T) map[string]Ledger {
	return map[string]Ledger{"mem": NewMemLedger(), "file": FileLedger{Dir: t.TempDir()}}
}

func putBoundRecord(t *testing.T, ledger Ledger, inv *v1.DispatchInvoke, result *v1.InvokeResult) {
	t.Helper()
	binding, err := invocationBinding(inv)
	if err != nil {
		t.Fatal(err)
	}
	record := &Record{State: StateStarted, SessionID: inv.GetSessionId(), CommandBindingSHA256: binding}
	if result != nil {
		record.State, record.Result = StateDone, result
	}
	if err := ledger.Put(inv.GetCallId(), record); err != nil {
		t.Fatal(err)
	}
}

func TestDuplicateDeliveryExecutesOnce(t *testing.T) {
	for name, l := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			n := 0
			e := NewExecutor(l, Capability{
				Spec:    &v1.CapabilitySpec{Name: "send"},
				Handler: func(context.Context, string) ([]*v1.ContentBlock, error) { n++; return text("ok"), nil },
			})
			inv := &v1.DispatchInvoke{CallId: "c1", Capability: "send"}
			for range 3 {
				r, err := e.Execute(context.Background(), inv)
				if err != nil || resultText(r) != "ok" {
					t.Fatalf("result %v err %v", r, err)
				}
			}
			if n != 1 {
				t.Fatalf("executed %d times", n)
			}
		})
	}
}

func TestCrashMidExecution(t *testing.T) {
	for name, l := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			// Simulate a crash during the previous run: ledger stays in started state.
			putBoundRecord(t, l, &v1.DispatchInvoke{CallId: "c1", Capability: "send"}, nil)
			putBoundRecord(t, l, &v1.DispatchInvoke{CallId: "c2", Capability: "read"}, nil)
			n := 0
			h := func(context.Context, string) ([]*v1.ContentBlock, error) { n++; return text("ok"), nil }
			e := NewExecutor(l,
				Capability{Spec: &v1.CapabilitySpec{Name: "send"}, Handler: h},
				Capability{Spec: &v1.CapabilitySpec{Name: "read", Idempotent: true, Risk: v1.Risk_RISK_LOW}, Handler: h},
			)
			r, _ := e.Execute(context.Background(), &v1.DispatchInvoke{CallId: "c1", Capability: "send"})
			if r.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN || !r.GetIsError() || !strings.HasPrefix(resultText(r), "outcome unknown") || n != 0 {
				t.Fatalf("non-idempotent retry: %v executed=%d", r, n)
			}
			r, _ = e.Execute(context.Background(), &v1.DispatchInvoke{CallId: "c2", Capability: "read"})
			if r.GetIsError() || n != 1 {
				t.Fatalf("idempotent retry: %v executed=%d", r, n)
			}
		})
	}
}

func TestCanceledExecutionStaysStarted(t *testing.T) {
	l := NewMemLedger()
	e := NewExecutor(l, Capability{
		Spec: &v1.CapabilitySpec{Name: "slow", Risk: v1.Risk_RISK_LOW},
		Handler: func(ctx context.Context, _ string) ([]*v1.ContentBlock, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := e.Execute(ctx, &v1.DispatchInvoke{CallId: "c1", Capability: "slow"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if r, _ := l.Get("c1"); r.State != StateStarted {
		t.Fatalf("state = %v", r.State)
	}
}

func TestUnknownCapability(t *testing.T) {
	e := NewExecutor(NewMemLedger())
	r, err := e.Execute(context.Background(), &v1.DispatchInvoke{CallId: "c1", Capability: "nope"})
	if err != nil || !r.GetIsError() {
		t.Fatalf("r=%v err=%v", r, err)
	}
}

func TestFileLedgerRejectsUnsafeIDs(t *testing.T) {
	l := FileLedger{Dir: t.TempDir()}
	if err := l.Put("../etc", &Record{}); err == nil {
		t.Fatal("path traversal accepted")
	}
}

// An invocation still running when a session is cleared (handler ignores cancellation) has its written record
// deleted immediately afterward; subsequent invocations for that session are not executed.
func TestForgetWinsOverInflightCalls(t *testing.T) {
	for name, l := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			ran := 0
			e := NewExecutor(l, Capability{
				Spec: &v1.CapabilitySpec{Name: "read", Idempotent: true, Risk: v1.Risk_RISK_LOW},
				Handler: func(context.Context, string) ([]*v1.ContentBlock, error) {
					ran++
					close(entered)
					<-release
					return text("个人数据"), nil
				},
			})
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = e.Execute(context.Background(), &v1.DispatchInvoke{SessionId: "s1", CallId: "c1", Capability: "read"})
			}()
			<-entered
			if err := e.Forget("s1"); err != nil {
				t.Fatalf("forget: %v", err)
			}
			close(release)
			<-done
			if r, _ := l.Get("c1"); r.State != StateNew {
				t.Fatalf("record of a forgotten session written back: state %v", r.State)
			}
			r, err := e.Execute(context.Background(), &v1.DispatchInvoke{SessionId: "s1", CallId: "c2", Capability: "read"})
			if err != nil || !r.GetIsError() || ran != 1 {
				t.Fatalf("call after forget: %v %v (ran %d)", r, err, ran)
			}
			if rec, _ := l.Get("c2"); rec.State != StateNew {
				t.Fatal("call after forget left a record")
			}
		})
	}
}

type recordingLedger struct {
	Ledger
	writes []State
}

func (l *recordingLedger) Put(id string, rec *Record) error {
	l.writes = append(l.writes, rec.State)
	return l.Ledger.Put(id, rec)
}

func TestExecutorExpiredCallStatus(t *testing.T) {
	for name, backing := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			l := &recordingLedger{Ledger: backing}
			now := time.Unix(100, 0)
			e := NewExecutor(l, Capability{Spec: &v1.CapabilitySpec{Name: "send"},
				Handler: func(context.Context, string) ([]*v1.ContentBlock, error) {
					t.Error("an expired call executed")
					return nil, nil
				}})
			e.Now = func() time.Time { return now }

			inv := &v1.DispatchInvoke{SessionId: "s1", CallId: "expired", Capability: "send", Deadline: timestamppb.New(now)}
			if status, err := e.Status(inv.CallId); err != nil || status.State != StateNew || status.Result != nil {
				t.Fatalf("new call status = %+v, %v", status, err)
			}
			res, err := e.Execute(t.Context(), inv)
			const expired = "deadline exceeded before execution; the call was not executed"
			if err != nil || !res.GetIsError() || resultText(res) != expired {
				t.Fatalf("expired call = %v, %v", res, err)
			}
			if len(l.writes) != 1 || l.writes[0] != StateDone {
				t.Fatalf("expired call writes = %v", l.writes)
			}
			status, err := e.Status(inv.CallId)
			if err != nil || status.State != StateDone || status.SessionID != "s1" || !status.UpdatedAt.Equal(now) || resultText(status.Result) != expired {
				t.Fatalf("expired call status = %+v, %v", status, err)
			}
			status.Result.Content[0].GetText().Text = "modified status"
			res.Content[0].GetText().Text = "modified result"
			inv.Deadline = timestamppb.New(now.Add(time.Minute))
			res, err = e.Execute(t.Context(), inv)
			if err != nil || !res.GetIsError() || resultText(res) != expired || len(l.writes) != 1 {
				t.Fatalf("redelivery of expired call = %v, %v (writes %v)", res, err, l.writes)
			}
		})
	}
}

const expiredAfterStart = "outcome unknown: deadline exceeded after execution started; it was not retried"

func TestStartedIdempotentExpiredReturnsUnknown(t *testing.T) {
	checkStartedDeadline(t, true, time.Second)
}

func TestStartedIdempotentAtDeadlineReturnsUnknown(t *testing.T) {
	checkStartedDeadline(t, true, 0)
}

func TestStartedNonIdempotentExpiredReturnsUnknown(t *testing.T) {
	checkStartedDeadline(t, false, time.Second)
}

func checkStartedDeadline(t *testing.T, idempotent bool, elapsed time.Duration) {
	t.Helper()
	for name, backing := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			deadline := time.Unix(100, 0)
			inv := &v1.DispatchInvoke{CallId: "c1", Capability: "send", Deadline: timestamppb.New(deadline)}
			putBoundRecord(t, backing, inv, nil)
			l := &recordingLedger{Ledger: backing}
			calls := 0
			e := NewExecutor(l, Capability{
				Spec:    &v1.CapabilitySpec{Name: "send", Idempotent: idempotent},
				Handler: func(context.Context, string) ([]*v1.ContentBlock, error) { calls++; return text("sent"), nil },
			})
			e.Now = func() time.Time { return deadline.Add(elapsed) }
			want := &v1.InvokeResult{CallId: inv.CallId, IsError: true, Content: text(expiredAfterStart),
				OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum()}
			for range 2 {
				got, err := e.Execute(t.Context(), inv)
				if err != nil || calls != 0 || !proto.Equal(got, want) {
					t.Fatalf("result=%v err=%v calls=%d", got, err, calls)
				}
				// Extending the deadline on redelivery must still reuse the original receipt.
				inv.Deadline = timestamppb.New(deadline.Add(time.Minute))
			}
			if len(l.writes) != 1 || l.writes[0] != StateDone {
				t.Fatalf("expired retry writes = %v", l.writes)
			}
		})
	}
}

func TestDoneAfterDeadlineReturnsOriginalReceipt(t *testing.T) {
	for name, backing := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			deadline := time.Unix(100, 0)
			inv := &v1.DispatchInvoke{CallId: "c1", Capability: "send", Deadline: timestamppb.New(deadline)}
			want := &v1.InvokeResult{CallId: inv.CallId, Content: text("sent"),
				OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum()}
			putBoundRecord(t, backing, inv, want)
			l := &recordingLedger{Ledger: backing}
			e := NewExecutor(l)
			e.Now = func() time.Time { return deadline.Add(time.Second) }
			got, err := e.Execute(t.Context(), inv)
			if err != nil || got == want || !proto.Equal(got, want) || len(l.writes) != 0 {
				t.Fatalf("receipt=%v err=%v writes=%v", got, err, l.writes)
			}
		})
	}
}

type advancingLedger struct {
	Ledger
	now time.Time
}

func (l *advancingLedger) Put(id string, rec *Record) error {
	if err := l.Ledger.Put(id, rec); err != nil {
		return err
	}
	if rec.State == StateStarted {
		l.now = l.now.Add(2 * time.Second)
	}
	return nil
}

func TestDeadlineExpiresDuringStartedPersistence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		initial State
		outcome v1.OutcomeKnowledge
		message string
	}{
		{"new", StateNew, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED, "deadline exceeded before execution; the call was not executed"},
		{"started", StateStarted, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN, expiredAfterStart},
	} {
		for name, backing := range ledgers(t) {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				l := &advancingLedger{Ledger: backing, now: time.Unix(100, 0)}
				inv := &v1.DispatchInvoke{CallId: "c1", Capability: "send", Deadline: timestamppb.New(l.now.Add(time.Second))}
				if tc.initial == StateStarted {
					putBoundRecord(t, backing, inv, nil)
				}
				calls := 0
				e := NewExecutor(l, Capability{
					Spec:    &v1.CapabilitySpec{Name: "send", Idempotent: true},
					Handler: func(context.Context, string) ([]*v1.ContentBlock, error) { calls++; return text("sent"), nil },
				})
				e.Now = func() time.Time { return l.now }
				got, err := e.Execute(t.Context(), inv)
				if err != nil || calls != 0 || !got.GetIsError() || got.GetOutcomeKnowledge() != tc.outcome || resultText(got) != tc.message {
					t.Fatalf("result=%v err=%v calls=%d", got, err, calls)
				}
				rec, err := backing.Get(inv.CallId)
				if err != nil || rec.State != StateDone || !proto.Equal(rec.Result, got) {
					t.Fatalf("record=%+v err=%v", rec, err)
				}
			})
		}
	}
}

func TestExecutorStartedAndCompletedStatus(t *testing.T) {
	for name, l := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			now := time.Unix(100, 0)
			entered, release := make(chan struct{}), make(chan struct{})
			e := NewExecutor(l, Capability{Spec: &v1.CapabilitySpec{Name: "send"},
				Handler: func(context.Context, string) ([]*v1.ContentBlock, error) {
					close(entered)
					<-release
					return text("sent"), nil
				}})
			e.Now = func() time.Time { return now }
			inv := &v1.DispatchInvoke{SessionId: "s1", CallId: "sent", Capability: "send", Deadline: timestamppb.New(now.Add(time.Second))}
			finished := make(chan error, 1)
			go func() {
				_, err := e.Execute(t.Context(), inv)
				finished <- err
			}()
			<-entered
			started, err := e.Status(inv.CallId)
			close(release)
			if execErr := <-finished; execErr != nil {
				t.Fatal(execErr)
			}
			if err != nil || started.State != StateStarted || started.Result != nil || !started.UpdatedAt.Equal(now) {
				t.Fatalf("inflight call status = %+v, %v", started, err)
			}
			now = now.Add(time.Minute)
			for range 2 {
				r, err := e.Execute(t.Context(), inv)
				if err != nil || resultText(r) != "sent" {
					t.Fatalf("completed call redelivery after deadline = %v, %v", r, err)
				}
				r.Content[0].GetText().Text = "modified result"
			}
			status, err := e.Status(inv.CallId)
			if err != nil || status.State != StateDone || resultText(status.Result) != "sent" {
				t.Fatalf("completed call status = %+v, %v", status, err)
			}
		})
	}
}

func TestCrashBeforeCapabilityRemoval(t *testing.T) {
	for name, ledger := range ledgers(t) {
		t.Run(name, func(t *testing.T) {
			putBoundRecord(t, ledger, &v1.DispatchInvoke{CallId: "lost", Capability: "removed"}, nil)
			// Removing a capability on upgrade does not prove an older version never executed it.
			for range 2 {
				result, err := NewExecutor(ledger).Execute(t.Context(), &v1.DispatchInvoke{CallId: "lost", Capability: "removed"})
				if err != nil || result.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN {
					t.Fatalf("outcome=%v err=%v", result.GetOutcomeKnowledge(), err)
				}
			}
		})
	}
}

func TestHandlerFailureRemainsUnknown(t *testing.T) {
	for _, failure := range []error{context.DeadlineExceeded, context.Canceled, errors.New("disconnect")} {
		t.Run(failure.Error(), func(t *testing.T) {
			ledger := FileLedger{Dir: t.TempDir()}
			calls := 0
			inv := &v1.DispatchInvoke{CallId: "once", SessionId: "s", Capability: "send"}
			e := NewExecutor(ledger, Capability{Spec: &v1.CapabilitySpec{Name: "send"}, Handler: func(context.Context, string) ([]*v1.ContentBlock, error) {
				rec, err := ledger.Get(inv.CallId)
				if err != nil || rec.State != StateStarted {
					t.Fatalf("before handler: %v %v", rec, err)
				}
				calls++
				return nil, failure
			}})
			for _, exec := range []*Executor{e, NewExecutor(ledger)} {
				res, err := exec.Execute(t.Context(), inv)
				if err != nil || !res.GetIsError() || res.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN || calls != 1 {
					t.Errorf("result=%v err=%v calls=%d", res, err, calls)
				}
			}
		})
	}
}

func TestHandlerPanicIsNotConfirmedFailure(t *testing.T) {
	ledger := NewMemLedger()
	calls := 0
	e := NewExecutor(ledger, Capability{Spec: &v1.CapabilitySpec{Name: "send"}, Handler: func(context.Context, string) ([]*v1.ContentBlock, error) {
		calls++
		panic("private detail")
	}})
	for range 2 {
		res, err := e.Execute(t.Context(), &v1.DispatchInvoke{CallId: "once", SessionId: "s", Capability: "send"})
		if err != nil || calls != 1 || res.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN || strings.Contains(resultText(res), "private detail") {
			t.Fatalf("panic result=%v err=%v calls=%d", res, err, calls)
		}
	}
}
