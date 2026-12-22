// Package interactiontest 是交互索引实现共用的一致性套件。
package interactiontest

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/interaction"
)

func Run(t *testing.T, fresh func(*testing.T) interaction.Store) {
	t.Helper()
	for _, cold := range []bool{false, true} {
		name := "append"
		if cold {
			name = "backfill"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s := fresh(t)
			const sid, other = "ses_v1_000_000_interactions", "ses_v1_000_000_other"
			const run, exec, effectID, callID, questionID = "old\x00run", "exec\x00binding", "effect\x00id", "card\x00call", "question\x00id"
			q := interaction.QuestionID(questionID)
			a, b := interaction.CardActionID(callID, "A"), interaction.CardActionID(callID, "B")
			const kind, responseID = "confirm\x00legacy", "old\x00response"
			digest := strings.Repeat("a", 64)
			scope := []string{"user/phone", "user/\x00tablet", ""}
			deadline := time.Unix(1000, 987654321).UTC()
			card := &v1.Card{CallId: callID, CardId: "card", Buttons: []*v1.CardButton{{Id: "A", Label: "甲"}, {Id: "B", Label: "乙"}}}
			events := []*v1.Event{
				{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: exec, RunId: run, BizVersion: "v1", ExecEpoch: 1}}},
				{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: exec, RunId: "takeover", BizVersion: "v1", ExecEpoch: 2}}},
				{Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{InteractionId: effectID,
					ExecId: exec, Kind: kind, Version: math.MaxUint64, Deadline: timestamppb.New(deadline), ResponderScope: scope}}},
				{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: run, Attempt: 1, CallId: callID, Content: []*v1.ContentBlock{
					{Kind: &v1.ContentBlock_Card{Card: card}},
				}}}},
				{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{RunId: "current", CallId: questionID, NodeId: capname.UserNodeID}}},
				{Id: "card-response", Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: "current", CallId: questionID,
					CardAction: &v1.CardAction{CallId: callID, Action: "A"}}}},
				{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "new", RedoOf: run}}},
				{Payload: &v1.Event_InteractionResponded{InteractionResponded: &v1.InteractionResponded{
					InteractionId: effectID, ResponseId: responseID, ResponseSha256: digest, Responder: scope[0], Version: math.MaxUint64,
				}}},
			}
			for i, e := range events {
				e.SessionId, e.Seq = sid, uint64(i+1)
			}
			lookup := func(id string, through uint64) interaction.Row {
				t.Helper()
				row, err := s.Lookup(ctx, sid, id, through)
				must(t, err)
				return row
			}
			if _, err := s.Lookup(ctx, sid, a, 1); !errors.Is(err, interaction.ErrNotReady) {
				t.Fatalf("empty index at positive seq: %v", err)
			}
			if cold {
				must(t, s.IndexAppend(ctx, sid, 3, events[3:6]))
				if err := s.IndexAppend(ctx, sid, 6, events[6:7]); !errors.Is(err, interaction.ErrNotReady) {
					t.Fatalf("cold redo append: %v", err)
				}
				if _, err := s.Lookup(ctx, sid, a, 7); !errors.Is(err, interaction.ErrNotReady) {
					t.Fatalf("append advanced a cold index: %v", err)
				}
				if err := s.BackfillPage(ctx, sid, 2, events[2:3]); !errors.Is(err, interaction.ErrGap) {
					t.Fatalf("gap: %v", err)
				}
				if err := s.BackfillPage(ctx, other, 0, events[:1]); !errors.Is(err, interaction.ErrGap) {
					t.Fatalf("wrong session: %v", err)
				}
				must(t, s.BackfillPage(ctx, sid, 0, events[:4]))
				must(t, s.BackfillPage(ctx, sid, 2, events[2:6]))
				must(t, s.BackfillPage(ctx, sid, 6, events[6:]))
				must(t, s.BackfillPage(ctx, sid, 0, events))
			} else {
				must(t, s.IndexAppend(ctx, sid, 0, events[:3]))
				must(t, s.IndexAppend(ctx, sid, 3, events[3:]))
			}
			if row := lookup(effectID, 7); row.ID != effectID || row.ExecID != exec || row.SourceRunID != run ||
				row.OpenedSeq != 3 || row.InvalidatedSeq != 7 || row.RespondedSeq != 0 || row.Version != math.MaxUint64 || !row.Deadline.Equal(deadline) ||
				row.Kind != kind || !slices.Equal(row.ResponderScope, scope) {
				t.Fatalf("structured interaction: %+v", row)
			}
			if row := lookup(effectID, 8); row.InvalidatedSeq != 7 || row.RespondedSeq != 8 ||
				row.ResponseID != responseID || row.ResponseDigest != digest {
				t.Fatalf("redo erased a response accepted by an old writer: %+v", row)
			}
			if row := lookup(effectID, 2); row.ID != "" {
				t.Fatalf("opening leaked across as-of bound: %+v", row)
			}
			for _, id := range []string{a, q} {
				if row := lookup(id, 7); row.RespondedSeq != 6 || row.InvalidatedSeq != 0 ||
					row.ResponseID != "card-response" || row.ResponseDigest != "" || !row.Deadline.IsZero() {
					t.Fatalf("old response: %+v", row)
				}
				if row := lookup(id, 5); row.ID != id || row.RespondedSeq != 0 || row.ResponseID != "" {
					t.Fatalf("response leaked across as-of bound: %+v", row)
				}
			}
			if row := lookup(b, 6); row.ID != b || row.RespondedSeq != 0 || row.InvalidatedSeq != 0 {
				t.Fatalf("action A consumed B: %+v", row)
			}
			if row := lookup(b, 7); row.RespondedSeq != 0 || row.InvalidatedSeq != 7 {
				t.Fatalf("redo did not invalidate B: %+v", row)
			}
			if row := lookup("missing", 7); row.ID != "" {
				t.Fatalf("false hit: %+v", row)
			}
			must(t, s.DeleteSession(ctx, sid))
			if got, err := s.HasSession(ctx, sid); got || err != nil {
				t.Fatalf("deletion residue: %v, %v", got, err)
			}
			if _, err := s.Lookup(ctx, sid, effectID, 7); !errors.Is(err, interaction.ErrNotReady) {
				t.Fatalf("deleted index watermark: %v", err)
			}
		})
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
