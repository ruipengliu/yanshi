package feed

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

// 固定先读到提交日志、再有机会从增量队列取帧的顺序。模拟 Worker 先发布 End 再提交。
func TestQueuedDraftBeforeCommit(t *testing.T) {
	const sid, run = "ses_v1_000_000_s1", "r"
	text := live.Delta{SessionID: sid, ExecID: run, StreamID: run, Generation: 1, ChunkSeq: 1, AfterSeq: 1, ExecEpoch: 1, Text: "first"}
	legacy := text
	legacy.StreamID, legacy.Generation, legacy.ChunkSeq = "", 0, 0
	end := text
	end.End, end.Text, end.ChunkSeq = true, "", 2
	next := text
	next.Generation, next.AfterSeq, next.Text = 2, 2, "next"
	msg := func() *v1.Event {
		return &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: run}},
		}}}
	}
	blocked := &v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
		Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: run, ExecEpoch: 1, Reason: "policy_denied",
	}}}
	interrupted := &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: run}}}
	for _, tc := range []struct {
		name   string
		deltas []live.Delta
		events []*v1.Event
		want   []string
	}{
		{"committed", []live.Delta{text, end}, []*v1.Event{msg()}, []string{"first", "end", "committed"}},
		{"blocked", []live.Delta{text, end}, []*v1.Event{blocked, msg()}, []string{"committed"}},
		{"blocked-legacy", []live.Delta{legacy}, []*v1.Event{blocked, msg()}, []string{"committed"}},
		{"interrupted", []live.Delta{text, end}, []*v1.Event{interrupted, msg()}, []string{"committed"}},
		{"late-first", []live.Delta{next, text, end}, []*v1.Event{msg(), msg()}, []string{"committed", "next", "committed"}},
		{"missing-end", []live.Delta{text}, []*v1.Event{msg()}, []string{"first", "committed"}},
		{"cancelled", []live.Delta{text.Cancel("interrupted"), text, end}, []*v1.Event{msg()}, []string{"cancelled", "committed"}},
		{"next-turn", []live.Delta{text, end, next}, []*v1.Event{msg(), msg()}, []string{"first", "end", "committed", "next", "committed"}},
		{"unrelated", []live.Delta{next}, []*v1.Event{msg(), msg()}, []string{"committed", "next", "committed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			log := memstore.New(memstore.Options{}).CoreStores().Log
			events := append([]*v1.Event{{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: run, BizVersion: "v1", ExecEpoch: 1}}}}, tc.events...)
			events = append(events, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{}}})
			if _, err := log.Append(ctx, lifecycle.SessionOnly(sid), 0, nil, events...); err != nil {
				t.Fatal(err)
			}
			bus := bufferedLive{deltas: make(chan live.Delta, 8)}
			for _, d := range tc.deltas {
				bus.deltas <- d
			}
			var got []string
			sink := traceSink{delta: func(d live.Delta) error {
				switch {
				case d.End:
					got = append(got, "end")
				case d.CancelID != "":
					got = append(got, "cancelled")
				default:
					got = append(got, d.Text)
				}
				return nil
			}, event: func(e *v1.Event) error {
				if e.GetEffectDispatched().GetOutput() != nil {
					got = append(got, "committed")
				}
				if e.GetSessionClosed() != nil {
					cancel()
				}
				return nil
			}}
			err := (Source{Log: log, Live: bus}).Stream(ctx, &session.State{SessionID: sid}, 0, sink)
			if !errors.Is(err, context.Canceled) || !slices.Equal(got, tc.want) {
				t.Fatalf("顺序 %v, 期望 %v, err = %v", got, tc.want, err)
			}
		})
	}
}
