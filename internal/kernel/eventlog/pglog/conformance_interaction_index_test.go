package pglog_test

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// RunInteractionIndex 运行交互索引实现共用的一致性套件。
func runInteractionIndexConformance(t *testing.T, fresh func(*testing.T) storage.InteractionIndexStore) {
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
			events := []*v1.Event{
				{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: exec, BizVersion: "v1", ExecEpoch: 1}}},
				{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: exec, BizVersion: "v1", ExecEpoch: 2}}},
				{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: effectID, AdapterId: "interaction", CapabilityVersion: "1", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
					Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{ExecId: exec, Kind: kind, Version: math.MaxUint64, Deadline: timestamppb.New(deadline), ResponderScope: scope}}}}},
				{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: effect2, AdapterId: "interaction", CapabilityVersion: "1", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
					Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{ExecId: exec, Kind: kind, Version: 1}}}}},
				{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "new", RedoOf: exec}}},
				{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
					EffectId: effectID, FactId: responseID, ReceiverReceiptId: responseID, EvidenceSha256: digest, ReportedBy: scope[0],
					Kind: v1.EffectKind_EFFECT_KIND_INTERACTION, InteractionVersion: math.MaxUint64, OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED}}},
			}
			for i, e := range events {
				e.SessionId, e.Seq = sid, uint64(i+1)
			}
			lookup := func(id string, through uint64) storage.InteractionRecord {
				t.Helper()
				row, err := s.Lookup(ctx, sid, id, through)
				if err != nil {
					t.Fatal(err)
				}
				return row
			}
			if _, err := s.Lookup(ctx, sid, effectID, 1); !errors.Is(err, eventlog.ErrInteractionIndexNotReady) && !errors.Is(err, storage.ErrNotReady) {
				t.Fatalf("empty index at positive seq: %v", err)
			}
			app, hasApp := s.(indexAppender)
			if !cold && !hasApp {
				t.Skip("store indexes atomically inside EventLog.Append")
			}
			if cold {
				if hasApp {
					if err := app.IndexAppend(ctx, sid, 3, events[3:4]); err != nil {
						t.Fatal(err)
					}
					if err := app.IndexAppend(ctx, sid, 4, events[4:5]); !errors.Is(err, eventlog.ErrInteractionIndexNotReady) && !errors.Is(err, storage.ErrNotReady) {
						t.Fatalf("cold redo append: %v", err)
					}
					if _, err := s.Lookup(ctx, sid, effectID, 5); !errors.Is(err, eventlog.ErrInteractionIndexNotReady) && !errors.Is(err, storage.ErrNotReady) {
						t.Fatalf("append advanced a cold index: %v", err)
					}
				}
				if err := s.BackfillPage(ctx, sid, 2, events[2:3]); !errors.Is(err, eventlog.ErrInteractionIndexGap) && !errors.Is(err, storage.ErrGap) {
					t.Fatalf("gap: %v", err)
				}
				if err := s.BackfillPage(ctx, other, 0, events[:1]); !errors.Is(err, eventlog.ErrInteractionIndexGap) && !errors.Is(err, storage.ErrGap) {
					t.Fatalf("wrong session: %v", err)
				}
				for _, page := range []struct {
					after uint64
					evs   []*v1.Event
				}{{0, events[:3]}, {2, events[2:5]}, {4, events[4:]}, {0, events}} {
					if err := s.BackfillPage(ctx, sid, page.after, page.evs); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				if err := app.IndexAppend(ctx, sid, 0, events[:3]); err != nil {
					t.Fatal(err)
				}
				if err := app.IndexAppend(ctx, sid, 3, events[3:]); err != nil {
					t.Fatal(err)
				}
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
		})
	}
}
