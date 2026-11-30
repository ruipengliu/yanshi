package runtime

import (
	"context"
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/moderation"
	"yanshi/internal/session"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
	"yanshi/internal/workqueue/memqueue"
)

func TestCallToolRecoveryParksOnRetryableError(t *testing.T) {
	for _, name := range []string{"moderation", "quota"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			log := memlog.New()
			q := memqueue.New(clk)
			store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id"), Waking: log.Waking(q)}
			st := &session.State{SessionID: "ses_v1_000_000_s1"}
			start := &v1.Event{Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}
			if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
				BusinessLine: "bl", EndUser: "u", Agent: &v1.AgentRef{Name: "agent", Version: "1"},
			}}}, start); err != nil {
				t.Fatal(err)
			}
			fact := &v1.Event{Payload: &v1.Event_StreamToolRequested{StreamToolRequested: &v1.StreamToolRequested{
				StreamId: start.GetId(), Generation: 1, ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(`{}`),
				Provenance: v1.Provenance_PROVENANCE_MODEL_RELAY,
			}}}
			if err := store.CommitAndWake(ctx, st, fact); err != nil {
				t.Fatal(err)
			}
			wantDelay := time.Minute
			var outage error = moderation.ErrUnavailable
			if name == "quota" {
				wantDelay = 7 * time.Minute
				outage = &usage.ExceededError{Period: &usage.Period{Scope: "end_user", ResetAt: clk.Now().Add(time.Hour)}}
			}
			attempts := 0
			cfg := Config{Store: store, Queue: q, ID: "first", ModerationRetry: time.Minute, QuotaRecheck: 7 * time.Minute,
				RecoverCallTools: func(context.Context, *session.State) (bool, error) {
					attempts++
					return false, outage
				}}
			if worked, err := New(cfg).Step(ctx); err != nil || !worked {
				t.Fatalf("恢复应暂存工具事实：worked=%t err=%v", worked, err)
			}
			cfg.ID = "second"
			next := New(cfg)
			if worked, err := next.Step(ctx); worked || err != nil || attempts != 1 {
				t.Fatalf("退避结束前重新认领：worked=%t err=%v attempts=%d", worked, err, attempts)
			}
			clk.Advance(wantDelay)
			if worked, err := next.Step(ctx); !worked || err != nil || attempts != 2 {
				t.Fatalf("退避结束后未恢复：worked=%t err=%v attempts=%d", worked, err, attempts)
			}
		})
	}
}

type callToolReadLog struct {
	*memlog.Log
	reads int
}

func (l *callToolReadLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	l.reads++
	return l.Log.Read(ctx, sid, after, limit)
}

func TestCallToolAcceptedKeepsIdleWorkerOffLog(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	log := &callToolReadLog{Log: memlog.New()}
	q := memqueue.New(clk)
	store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id")}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	start := &v1.Event{Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}
	if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: "bl", EndUser: "u", Agent: &v1.AgentRef{Name: "agent", Version: "1"},
	}}}, start); err != nil {
		t.Fatal(err)
	}
	fact := &v1.Event{Payload: &v1.Event_StreamToolRequested{StreamToolRequested: &v1.StreamToolRequested{
		StreamId: start.GetId(), Generation: 1, ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(`{}`),
		Provenance: v1.Provenance_PROVENANCE_MODEL_RELAY,
	}}}
	if err := store.Commit(ctx, st, fact); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(ctx, st,
		&v1.Event{Envelope: &v1.EventEnvelope{CausalEventId: fact.GetId()},
			Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "run", FromCall: "call"}}},
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "run", Attempt: 1}}},
		&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "run", Attempt: 1}}}); err != nil {
		t.Fatal(err)
	}
	w := New(Config{Store: store, Queue: q, ID: "w", RecoverCallTools: func(ctx context.Context, st *session.State) (bool, error) {
		_, err := log.Read(ctx, st.SessionID, 0, 1)
		return false, err
	}})
	for range 3 {
		if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
			t.Fatal(err)
		}
		lease, err := q.Claim(ctx, "w", time.Minute, workqueue.Pool{})
		if err != nil {
			t.Fatal(err)
		}
		w.lease, w.st, w.renewed = lease, st, clk.Now()
		log.reads = 0
		if _, err := w.Step(ctx); err != nil || log.reads != 0 {
			t.Fatalf("已加载且无待处理事实的步读日志 %d 次，错误 = %v", log.reads, err)
		}
	}
}
