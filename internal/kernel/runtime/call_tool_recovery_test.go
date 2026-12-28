package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestCallToolRecoveryParksOnRetryableError(t *testing.T) {
	for _, name := range []string{"moderation", "quota", "quota reset elapsed"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			log := memlog.New()
			q := memqueue.New(clk)
			store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id"), Waking: log.Waking(q)}
			st := &session.State{SessionID: "ses_v1_000_000_s1"}
			start := &v2.Event{Payload: &v2.Event_CallStarted{CallStarted: &v2.CallStarted{CallId: "call"}}}
			if err := store.Commit(ctx, st, sessionCreated(), start); err != nil {
				t.Fatal(err)
			}
			fact := &v2.Event{Payload: &v2.Event_StreamToolRequested{StreamToolRequested: &v2.StreamToolRequested{
				StreamId: start.GetId(), Generation: 1, ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(`{}`),
				Provenance: v2.Provenance_PROVENANCE_MODEL_RELAY,
			}}}
			if err := store.CommitAndWake(ctx, st, fact); err != nil {
				t.Fatal(err)
			}
			wantDelay := time.Minute
			outage := moderation.ErrUnavailable
			if name != "moderation" {
				wantDelay = 7 * time.Minute
				reset := clk.Now().Add(time.Hour)
				if name == "quota reset elapsed" {
					reset = clk.Now()
				}
				outage = &usage.ExceededError{Period: &usage.Period{Scope: "end_user", ResetAt: reset}}
			}
			attempts := 0
			cfg := Config{Store: store, Queue: q, ID: "first", ModerationRetry: time.Minute, QuotaRecheck: 7 * time.Minute,
				RecoverCallTools: func(context.Context, *session.State) (bool, error) {
					attempts++
					return false, outage
				}}
			if worked, err := New(cfg).Step(ctx); err != nil || !worked {
				t.Fatalf("expected recovery to park tool fact: worked=%t err=%v", worked, err)
			}
			cfg.ID = "second"
			next := New(cfg)
			if worked, err := next.Step(ctx); worked || err != nil || attempts != 1 {
				t.Fatalf("reclaimed before backoff elapsed: worked=%t err=%v attempts=%d", worked, err, attempts)
			}
			clk.Advance(wantDelay)
			if worked, err := next.Step(ctx); !worked || err != nil || attempts != 2 {
				t.Fatalf("did not recover after backoff elapsed: worked=%t err=%v attempts=%d", worked, err, attempts)
			}
		})
	}
}

func TestCallToolRecoveryPreservesActiveExecution(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	log := memlog.New()
	q := memqueue.New(clk)
	store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id"), Waking: log.Waking(q)}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	start := &v2.Event{Payload: &v2.Event_CallStarted{CallStarted: &v2.CallStarted{CallId: "call"}}}
	if err := store.CommitAndWake(ctx, st,
		sessionCreated(),
		start,
		&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec1"}}},
	); err != nil {
		t.Fatal(err)
	}
	svc := &service.Service{Store: store}
	doneLoop := fakeLoop{decide: func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
		return &v2.Proposal{
			ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ConsumedSeq: req.GetFactsThrough(),
			Control:     &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	}}
	execSvc := fakeExecService{
		submit: func(ctx context.Context, sid string, p *v2.Proposal) (*v2.SubmitProposalResponse, error) {
			cur, err := store.Load(ctx, sid)
			if err != nil {
				return nil, err
			}
			exec := cur.Executions.Get(p.GetExecId())
			err = store.Commit(ctx, cur, &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: p.GetExecId(), ExecEpoch: p.GetExecEpoch(), ProposalId: p.GetProposalId(),
				StateRev: exec.StateRev + 1, ConsumedSeq: cur.Seq,
				ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}}})
			return &v2.SubmitProposalResponse{Status: v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, err
		},
	}
	w := New(Config{
		Store: store, Queue: q, ID: "w",
		ExecutionLoops: fakeLoops{loop: doneLoop}, ExecutionService: execSvc,
		// 通话工具请求带有模型转发来源，测试循环显式接收该目的端的转发。
		AcceptRelay: func(_ context.Context, bl, dest string) (bool, error) { return bl == "bl" && dest == "bl/t", nil },
		RecoverCallTools: func(context.Context, *session.State) (bool, error) {
			return false, moderation.ErrUnavailable
		},
	})
	if did, err := w.Step(ctx); !did || err != nil || !w.owns(w.st.Active()) {
		t.Fatalf("failed to start active execution: did=%t err=%v", did, err)
	}
	lease := w.lease
	if err := svc.RecordCallToolRequest(ctx, st.SessionID, &v2.StreamToolRequested{
		StreamId: start.GetId(), Generation: 1, ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(`{"task":"wait"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if did, err := w.Step(ctx); !did || err != nil || w.lease != lease {
		t.Fatalf("call tool moderation outage disturbed lease: did=%t err=%v", did, err)
	}
	state, err := store.Load(ctx, st.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	exec := state.Executions.Get("exec1")
	if exec == nil || exec.Status != session.ExecutionDone || exec.ExecEpoch != 1 || len(state.PendingCallToolRequests("")) != 1 {
		t.Fatalf("active execution disturbed: %+v pending=%d", exec, len(state.PendingCallToolRequests("")))
	}
}

func TestCallToolQuotaParkHonorsTimerDeadline(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	log := memlog.New()
	q := memqueue.New(clk)
	store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id")}
	start := &v2.Event{Payload: &v2.Event_CallStarted{CallStarted: &v2.CallStarted{CallId: "call"}}}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	deadline := clk.Now().Add(time.Minute)
	if err := store.Commit(ctx, st, sessionCreated(), start); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(ctx, st,
		&v2.Event{Payload: &v2.Event_StreamToolRequested{StreamToolRequested: &v2.StreamToolRequested{
			StreamId: start.GetId(), Generation: 1, ProviderToolCallId: "voice", ToolName: "run_task", Params: []byte(`{}`),
			Provenance: v2.Provenance_PROVENANCE_MODEL_RELAY,
		}}},
		&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec1"}}},
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec1", BizVersion: "1", ExecEpoch: 1}}},
		&v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: "exec1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 4,
			ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER, ResumeAt: timestamppb.New(deadline),
		}}},
	); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	w := New(Config{
		Store: store, Queue: q, ID: "w", Targets: testTargetRegistry(t),
		ExecutionLoops: fakeLoops{loop: fakeLoop{}}, ExecutionService: fakeExecService{},
		RecoverCallTools: func(context.Context, *session.State) (bool, error) {
			return false, &usage.ExceededError{Period: &usage.Period{ResetAt: clk.Now().Add(time.Hour)}}
		},
	})
	if did, err := w.Step(ctx); !did || err != nil || w.lease != nil {
		t.Fatalf("timer park: did=%t err=%v lease=%v", did, err, w.lease)
	}
	if did, err := w.Step(ctx); did || err != nil {
		t.Fatalf("reclaimed before deadline: did=%t err=%v", did, err)
	}
	clk.Advance(time.Minute - time.Nanosecond)
	if _, err := q.Claim(ctx, "next", time.Minute, workqueue.Pool{}); !errors.Is(err, workqueue.ErrEmpty) {
		t.Fatalf("claimed before wait timer deadline: %v", err)
	}
	clk.Advance(time.Nanosecond)
	if _, err := q.Claim(ctx, "next", time.Minute, workqueue.Pool{}); err != nil {
		t.Fatalf("not claimable at wait timer deadline: %v", err)
	}
}

type callToolReadLog struct {
	*memlog.Log
	reads int
}

func (l *callToolReadLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v2.Event, error) {
	l.reads++
	return l.Log.Read(ctx, sid, after, limit)
}

func TestSettledAndOldCallToolsKeepIdleWorkerOffLog(t *testing.T) {
	for _, name := range []string{"settled", "reopened_same_call_id"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			log := &callToolReadLog{Log: memlog.New()}
			q := memqueue.New(clk)
			store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id"), Waking: log.Waking(q)}
			svc := &service.Service{Store: store}
			st := &session.State{SessionID: "ses_v1_000_000_s1"}
			start := &v2.Event{Payload: &v2.Event_CallStarted{CallStarted: &v2.CallStarted{CallId: "call"}}}
			if err := store.Commit(ctx, st, sessionCreated(), start); err != nil {
				t.Fatal(err)
			}
			if err := svc.RecordCallToolRequest(ctx, st.SessionID, &v2.StreamToolRequested{
				StreamId: start.GetId(), Generation: 1, ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(`{}`),
			}); err != nil {
				t.Fatal(err)
			}
			if err := store.Sync(ctx, st); err != nil || !st.HasCallToolRequests() {
				t.Fatalf("expected pending tool request: %v", err)
			}
			if name == "settled" {
				fact := st.PendingCallToolRequests("")[0]
				if _, err := svc.RejectCallTool(ctx, st.SessionID, fact, v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := store.Commit(ctx, st,
					&v2.Event{Payload: &v2.Event_CallEnded{CallEnded: &v2.CallEnded{CallId: "call"}}},
					&v2.Event{Payload: &v2.Event_CallStarted{CallStarted: &v2.CallStarted{CallId: "call"}}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.Sync(ctx, st); err != nil {
				t.Fatal(err)
			}
			recoveries := 0
			w := New(Config{Store: store, Queue: q, ID: "w", RecoverCallTools: func(context.Context, *session.State) (bool, error) {
				recoveries++
				return false, nil
			}})
			lease, err := q.Claim(ctx, "w", time.Minute, workqueue.Pool{})
			if err != nil {
				t.Fatal(err)
			}
			w.lease, w.st = lease, st
			log.reads = 0
			if did, err := w.Step(ctx); !did || err != nil || log.reads != 0 || recoveries != 0 {
				t.Fatalf("idle step read log %d times, entered recovery %d times: did=%t err=%v", log.reads, recoveries, did, err)
			}
		})
	}
}
