package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestDispatchPendingEffectParksOnModerationUnavailable(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	q := memqueue.New(clk)
	store := &session.Store{Log: memlog.New(), IDs: ids.Sequential("id"), Clock: clk}
	const sid = "ses_v1_000_000_s1"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st,
		sessionCreated(),
		&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec1"}}},
	); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, sid, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	outage := true
	delivered := false
	execSvc := fakeExecService{
		dispatch: func(ctx context.Context, cur *session.State, execID string) (bool, error) {
			if outage {
				return false, moderation.ErrUnavailable
			}
			delivered = true
			return true, store.Commit(ctx, cur,
				&v2.Event{Payload: &v2.Event_ContentModerated{ContentModerated: &v2.ContentModerated{Stage: "output", Labels: []string{"mock"}}}},
				&v2.Event{Payload: &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{ExecId: execID, ExecEpoch: 1, Reason: "moderation_blocked"}}},
				&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: "out1", AdapterId: "output", CapabilityVersion: "v1"}}},
				&v2.Event{Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
					EffectId: "out1", FactId: "f1", OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				}}},
			)
		},
	}
	w := New(Config{
		ID: "w", Store: store, Queue: q, Targets: testTargetRegistry(t),
		ExecutionLoops:   fakeLoops{loop: fakeLoop{}},
		ExecutionService: execSvc,
		ModerationRetry:  30 * time.Second,
	})
	if did, err := w.Step(ctx); !did || err != nil {
		t.Fatalf("start epoch: did=%v err=%v", did, err)
	}
	if err := store.Commit(ctx, w.st, &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
		ExecId: "exec1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: w.st.Seq,
		EffectIds: []string{"out1"}, ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
	}}}); err != nil {
		t.Fatal(err)
	}
	// 审核不可用时只停放、不投递。
	if did, err := w.Step(ctx); !did || err != nil {
		t.Fatalf("moderation park: did=%v err=%v", did, err)
	}
	if delivered {
		t.Fatal("output delivered while moderation unavailable")
	}
	if _, err := q.Claim(ctx, "next", time.Minute, workqueue.Pool{}); !errors.Is(err, workqueue.ErrEmpty) {
		t.Fatalf("claimed before moderation retry delay: %v", err)
	}
	clk.Advance(30 * time.Second)
	outage = false
	if did, err := w.Step(ctx); !did || err != nil {
		t.Fatalf("post-recovery dispatch: did=%v err=%v", did, err)
	}
	if !delivered {
		t.Fatal("output moderation did not resume after recovery")
	}
	loaded, err := store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Executions.Get("exec1").PendingEffectIDs(loaded)) != 0 {
		t.Fatalf("pending effects remained after blocked output: %+v", loaded.Executions.Get("exec1"))
	}
}
