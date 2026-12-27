package runtime

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

type capturedNotices []notify.Notification

func (c *capturedNotices) Notify(_ context.Context, n notify.Notification) { *c = append(*c, n) }

// 同一执行可先收到 DONE，再因审核拒绝交付而收到 FAIL。仅第一次可报告结果的事件有资格触发提醒。
func TestWorkerNotifiesFirstResult(t *testing.T) {
	for _, scenario := range []string{"blocked", "delivered", "no effects", "quick", "two effects", "conflict after success"} {
		t.Run(scenario, func(t *testing.T) {
			var notices capturedNotices
			st := &session.State{SessionID: "s", Seq: 1, Created: &v2.SessionCreated{EndUser: "u", BusinessLine: "bl"}}
			w := Worker{cfg: Config{Notify: &notices, NotifyRunsAfter: time.Minute}, st: st}
			now := time.Unix(100, 0)
			commit := func(events ...*v2.Event) {
				t.Helper()
				for _, e := range events {
					e.SessionId, e.Seq, e.Time = "s", w.st.Seq+1, timestamppb.New(now)
					if err := w.st.Apply(e); err != nil {
						t.Fatal(err)
					}
				}
				w.notifyCommitted(events)
			}
			restore := func() {
				t.Helper()
				next, err := session.FromSnapshot(w.st.Snapshot())
				if err != nil {
					t.Fatal(err)
				}
				w.st = next
			}
			check := func(count int, failed bool) {
				t.Helper()
				if len(notices) != count {
					t.Fatalf("got %d notices, want %d", len(notices), count)
				}
				if count > 0 && (notices[0].Kind != notify.ExecutionFinished || notices[0].Failed != failed || notices[0].ExecID != "r") {
					t.Fatalf("unexpected completion, failed=%v", notices[0].Failed)
				}
			}
			commit(&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "r", BizVersion: "1", ExecEpoch: 1}}})
			if scenario != "quick" {
				now = now.Add(2 * time.Minute)
			}
			done := &v2.ProposalAccepted{ExecId: "r", ProposalId: "p", ExecEpoch: 1, StateRev: 1, ConsumedSeq: 2, ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}
			if scenario != "no effects" {
				done.EffectIds = []string{"a"}
			}
			if scenario == "two effects" {
				done.EffectIds = append(done.EffectIds, "b")
			}
			commit(&v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: done}})
			if scenario == "no effects" {
				check(1, false)
				return
			}
			check(0, false)
			restore()
			fail := &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: "r", ProposalId: "failure", ExecEpoch: 1, StateRev: 2, ConsumedSeq: 2,
				ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, FailureCode: "blocked",
			}}}
			if scenario == "blocked" {
				commit(&v2.Event{Payload: &v2.Event_EffectCancelRequested{EffectCancelRequested: &v2.EffectCancelRequested{EffectId: "a"}}}, fail)
				check(1, true)
				return
			}
			receipt := func(id string, outcome v2.OutcomeKnowledge) *v2.Event {
				return &v2.Event{Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
					EffectId: id, FactId: "receipt", OutcomeKnowledge: outcome,
				}}}
			}
			success := v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
			for _, id := range done.EffectIds {
				check(0, false)
				commit(&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
					EffectId: id, AdapterId: "adapter", CapabilityVersion: "1",
				}}}, receipt(id, success))
			}
			if scenario == "quick" {
				check(0, false)
				return
			}
			check(1, false)
			restore()
			commit(receipt("a", success))
			if scenario == "conflict after success" {
				commit(receipt("a", v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW))
				restore()
				commit(fail)
			}
			check(1, false)
		})
	}
}

type noticeReadLog struct {
	eventlog.Log
	reads  int
	events []*v2.Event
}

func (l *noticeReadLog) Read(_ context.Context, _ string, after uint64, _ int) ([]*v2.Event, error) {
	l.reads++
	if after != 1 {
		return nil, nil
	}
	return l.events, nil
}

func TestNotifyOnlyFromValidatedSync(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		var notices capturedNotices
		now := timestamppb.New(time.Unix(100, 0))
		log := &noticeReadLog{events: []*v2.Event{
			{SessionId: "s", Seq: 2, Time: now, Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "r", BizVersion: "1", ExecEpoch: 1}}},
			{SessionId: "s", Seq: 3, Time: now, Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: "r", ProposalId: "p", ExecEpoch: 1, StateRev: 1, ConsumedSeq: 2, ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}}},
		}}
		if corrupt {
			log.events = append(log.events, &v2.Event{SessionId: "s", Seq: 5})
		}
		w := Worker{cfg: Config{Notify: &notices, Store: &session.Store{Log: log}},
			st: &session.State{SessionID: "s", Seq: 1, Created: &v2.SessionCreated{EndUser: "u", BusinessLine: "bl"}}}
		err := w.syncAndNotify(t.Context())
		if log.reads != 1 || (err != nil) != corrupt || (corrupt && (len(notices) != 0 || w.st.Seq != 1 || w.st.Executions.Get("r") != nil)) {
			t.Fatalf("corrupt=%v reads=%d notifications=%d err=%v", corrupt, log.reads, len(notices), err)
		}
		if !corrupt {
			if err := w.syncAndNotify(t.Context()); err != nil || log.reads != 2 || len(notices) != 1 || notices[0].ExecID != "r" {
				t.Fatalf("repeat sync: reads=%d notifications=%d err=%v", log.reads, len(notices), err)
			}
		}
	}
}
