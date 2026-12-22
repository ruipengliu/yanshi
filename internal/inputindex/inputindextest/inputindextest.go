// Package inputindextest 提供输入接受索引的一致性套件。
package inputindextest

import (
	"errors"
	"math"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/inputindex"
	"yanshi/internal/interactionwire"
)

func Run(t *testing.T, fresh func(*testing.T) inputindex.Store) {
	ctx := t.Context()
	const sid = "ses_v1_000_000_inputindex"
	const other = "ses_v1_000_000_other"
	at := timestamppb.New(time.Unix(1700000000, 0))
	action := &v1.CardAction{CallId: "show", Action: "choose"}
	run := func(id, input string) *v1.Event_RunRequested {
		return &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: id, InputId: input}}
	}
	events := []*v1.Event{
		{Payload: run("r1", "dup")},
		{Payload: &v1.Event_Steered{Steered: &v1.Steered{RunId: "r1", InputId: "steer"}}},
		{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: "r1", InputId: "answer", CallId: "call"}}},
		{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: "r1", InputId: "card-answer", CardAction: action}}},
		{Payload: &v1.Event_Steered{Steered: &v1.Steered{RunId: "r1", InputId: interactionwire.CardInputID(action),
			Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_CardAction{CardAction: action}}}}}},
		{Payload: &v1.Event_Steered{Steered: &v1.Steered{RunId: "r1", InputId: "background", FromCall: "remote"}}},
		{Payload: run("r2", "dup")},
		{Payload: &v1.Event_Steered{Steered: &v1.Steered{RunId: "r2", InputId: "later"}}},
	}
	for i, e := range events {
		e.SessionId, e.Seq, e.Time, e.Id = sid, uint64(i+1), at, "event"
	}

	t.Run("WatermarkOnly", func(t *testing.T) {
		s := fresh(t)
		appendPage := func(after uint64, page ...*v1.Event) {
			t.Helper()
			if err := s.IndexAppend(ctx, sid, after, page); err != nil {
				t.Fatal(err)
			}
		}
		check := func(through uint64, run string, root uint64) {
			t.Helper()
			st, err := s.State(ctx, sid)
			if err != nil || st.IndexedThroughSeq != through || st.CurrentRunID != run || st.CurrentRunSeq != root {
				t.Fatalf("状态 %+v, %v，期望 %d/%s/%d", st, err, through, run, root)
			}
		}
		appendPage(3, events[3:6]...)
		check(0, "", 0)
		appendPage(0, events[:3]...)
		appendPage(4, events[4:6]...)
		check(3, "r1", 1)
		appendPage(3, events[3:6]...)
		appendPage(3, events[3])
		check(6, "r1", 1)
		// 不产生输入回执的通话派生请求仍然切换因果根。
		appendPage(6, &v1.Event{Time: at, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "r2", FromCall: "voice"}}})
		check(7, "r2", 7)
		appendPage(7, events[7])
		rows, err := s.Lookup(ctx, sid, "later", 8)
		if err != nil || len(rows) != 1 || rows[0].CausalRootSeq != 7 {
			t.Fatalf("插话因果根错误: %v, %v", rows, err)
		}
	})

	t.Run("AppendAndBackfill", func(t *testing.T) {
		s := fresh(t)
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		state := func(seq uint64, run string, root uint64) {
			t.Helper()
			st, err := s.State(ctx, sid)
			must(err)
			if st.IndexedThroughSeq != seq || st.CurrentRunID != run || st.CurrentRunSeq != root {
				t.Fatalf("state = %+v, want %d/%s/%d", st, seq, run, root)
			}
		}
		lookup := func(id string, seq uint64, count int) []inputindex.Acceptance {
			t.Helper()
			rows, err := s.Lookup(ctx, sid, id, seq)
			must(err)
			if len(rows) != count {
				t.Fatalf("lookup %s through %d = %+v, want %d rows", id, seq, rows, count)
			}
			return rows
		}
		must(s.IndexAppend(ctx, sid, 6, events[6:]))
		state(0, "", 0)
		if err := s.BackfillPage(ctx, sid, 2, events[2:4]); !errors.Is(err, inputindex.ErrGap) {
			t.Fatalf("gap accepted: %v", err)
		}
		if err := s.BackfillPage(ctx, other, 0, events[:1]); !errors.Is(err, inputindex.ErrGap) {
			t.Fatalf("foreign page accepted: %v", err)
		}
		must(s.BackfillPage(ctx, sid, 0, events[:2]))
		must(s.BackfillPage(ctx, sid, 0, events[:4]))
		must(s.BackfillPage(ctx, sid, 0, events[:2]))
		state(4, "r1", 1)
		must(s.BackfillPage(ctx, sid, 4, events[4:6]))
		must(s.IndexAppend(ctx, sid, 6, events[6:]))
		state(8, "r2", 7)

		if rows := lookup("dup", 8, 2); rows[0].CausalRootSeq != 1 || rows[1].CausalRootSeq != 7 || rows[1].Kind != "requested" {
			t.Fatalf("duplicate rows = %+v", rows)
		}
		lookup("dup", 6, 1)
		if _, err := s.Lookup(ctx, sid, "dup", math.MaxUint64); !errors.Is(err, inputindex.ErrNotReady) {
			t.Fatalf("lookup beyond watermark: %v", err)
		}
		if row := lookup("answer", 8, 1)[0]; row.AcceptedSeq != 3 || row.CausalRootSeq != 1 || row.Kind != "answered" ||
			row.AnsweredCallID != "call" || row.EventID != "event" || !row.CreatedAt.Equal(at.AsTime()) {
			t.Fatalf("answer = %+v", row)
		}
		if row := lookup("later", 8, 1)[0]; row.CausalRootSeq != 7 || row.Kind != "steered" {
			t.Fatalf("steer = %+v", row)
		}
		for _, id := range []string{"card-answer", interactionwire.CardInputID(action), "background", "missing"} {
			lookup(id, 8, 0)
		}
		must(s.IndexAppend(ctx, other, 0, events[:1]))
		must(s.DeleteSession(ctx, sid))
		must(s.DeleteSession(ctx, sid))
		state(0, "", 0)
		if _, err := s.Lookup(ctx, sid, "dup", 8); !errors.Is(err, inputindex.ErrNotReady) {
			t.Fatalf("lookup after deletion: %v", err)
		}
		if has, err := s.HasSession(ctx, sid); has || err != nil {
			t.Fatalf("deleted index = %v, %v", has, err)
		}
		if has, err := s.HasSession(ctx, other); !has || err != nil {
			t.Fatalf("other index = %v, %v", has, err)
		}
	})
}
