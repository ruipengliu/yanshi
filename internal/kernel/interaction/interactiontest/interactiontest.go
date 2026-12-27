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

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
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
			const exec, effectID, effect2 = "exec\x00binding", "effect\x00id", "effect\x00second"
			const kind, responseID = "confirm\x00v2", "old\x00response"
			digest := strings.Repeat("a", 64)
			scope := []string{"user/phone", "user/\x00tablet", ""}
			deadline := time.Unix(1000, 987654321).UTC()
			events := []*v2.Event{
				{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: exec, BizVersion: "v1", ExecEpoch: 1}}},
				{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: exec, BizVersion: "v1", ExecEpoch: 2}}},
				{Payload: &v2.Event_InteractionOpened{InteractionOpened: &v2.InteractionOpened{InteractionId: effectID,
					ExecId: exec, Kind: kind, Version: math.MaxUint64, Deadline: timestamppb.New(deadline), ResponderScope: scope}}},
				{Payload: &v2.Event_InteractionOpened{InteractionOpened: &v2.InteractionOpened{InteractionId: effect2,
					ExecId: exec, Kind: kind, Version: 1}}},
				{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "new", RedoOf: exec}}},
				{Payload: &v2.Event_InteractionResponded{InteractionResponded: &v2.InteractionResponded{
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
			if _, err := s.Lookup(ctx, sid, effectID, 1); !errors.Is(err, interaction.ErrNotReady) {
				t.Fatalf("empty index at positive seq: %v", err)
			}
			if cold {
				must(t, s.IndexAppend(ctx, sid, 3, events[3:4]))
				if err := s.IndexAppend(ctx, sid, 4, events[4:5]); !errors.Is(err, interaction.ErrNotReady) {
					t.Fatalf("cold redo append: %v", err)
				}
				if _, err := s.Lookup(ctx, sid, effectID, 5); !errors.Is(err, interaction.ErrNotReady) {
					t.Fatalf("append advanced a cold index: %v", err)
				}
				if err := s.BackfillPage(ctx, sid, 2, events[2:3]); !errors.Is(err, interaction.ErrGap) {
					t.Fatalf("gap: %v", err)
				}
				if err := s.BackfillPage(ctx, other, 0, events[:1]); !errors.Is(err, interaction.ErrGap) {
					t.Fatalf("wrong session: %v", err)
				}
				must(t, s.BackfillPage(ctx, sid, 0, events[:3]))
				must(t, s.BackfillPage(ctx, sid, 2, events[2:5]))
				must(t, s.BackfillPage(ctx, sid, 4, events[4:]))
				must(t, s.BackfillPage(ctx, sid, 0, events))
			} else {
				must(t, s.IndexAppend(ctx, sid, 0, events[:3]))
				must(t, s.IndexAppend(ctx, sid, 3, events[3:]))
			}
			if row := lookup(effectID, 5); row.ID != effectID || row.ExecID != exec || row.SourceExecID != exec ||
				row.OpenedSeq != 3 || row.InvalidatedSeq != 5 || row.RespondedSeq != 0 || row.Version != math.MaxUint64 || !row.Deadline.Equal(deadline) ||
				row.Kind != kind || !slices.Equal(row.ResponderScope, scope) {
				t.Fatalf("structured interaction: %+v", row)
			}
			if row := lookup(effectID, 6); row.InvalidatedSeq != 5 || row.RespondedSeq != 6 ||
				row.ResponseID != responseID || row.ResponseDigest != digest {
				t.Fatalf("redo erased a response accepted by an old writer: %+v", row)
			}
			if row := lookup(effectID, 2); row.ID != "" {
				t.Fatalf("opening leaked across as-of bound: %+v", row)
			}
			if row := lookup(effect2, 4); row.ID != effect2 || row.RespondedSeq != 0 || row.InvalidatedSeq != 0 {
				t.Fatalf("unrelated interaction mutated: %+v", row)
			}
			if row := lookup(effect2, 5); row.RespondedSeq != 0 || row.InvalidatedSeq != 5 {
				t.Fatalf("redo did not invalidate effect2: %+v", row)
			}
			if row := lookup("missing", 5); row.ID != "" {
				t.Fatalf("false hit: %+v", row)
			}
			must(t, s.DeleteSession(ctx, sid))
			if got, err := s.HasSession(ctx, sid); got || err != nil {
				t.Fatalf("deletion residue: %v, %v", got, err)
			}
			if _, err := s.Lookup(ctx, sid, effectID, 5); !errors.Is(err, interaction.ErrNotReady) {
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
