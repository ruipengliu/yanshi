package service_test

import (
	"context"
	"slices"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type lookupTrace struct {
	inputindex.Store
	through []uint64
}

func (i *lookupTrace) Lookup(ctx context.Context, sid, id string, through uint64) ([]inputindex.Acceptance, error) {
	i.through = append(i.through, through)
	return i.Store.Lookup(ctx, sid, id, through)
}

func TestSubmitReadsReceiptOncePerProjection(t *testing.T) {
	for _, scenario := range []string{"new", "interrupted", "same id"} {
		t.Run(scenario, func(t *testing.T) {
			s, _, sid := scheduleService(t, "UTC")
			ctx := t.Context()
			first, err := s.Submit(ctx, sid, model.TextBlocks("first"))
			if err != nil {
				t.Fatal(err)
			}
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			index := &lookupTrace{Store: s.Store.Log.(*memlog.Log).InputIndex()}
			s.InputAcceptances = index
			input := model.TextBlocks("next")
			want := []uint64{st.Seq}
			var winner *service.SubmitResult
			if scenario != "new" {
				s.Store.Waking = &hookedWaking{WakingLog: s.Store.Waking, before: func() {
					if scenario == "interrupted" {
						if err := s.Interrupt(ctx, sid, first.ExecID); err != nil {
							t.Fatal(err)
						}
					} else {
						var err error
						winner, err = s.SubmitWithID(ctx, sid, "id", input)
						if err != nil {
							t.Fatal(err)
						}
						want = append(want, st.Seq)
					}
					fresh, err := s.Load(ctx, sid)
					if err != nil {
						t.Fatal(err)
					}
					want = append(want, fresh.Seq)
				}}
			}
			res, err := s.SubmitWithID(ctx, sid, "id", input)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(index.through, want) {
				t.Fatalf("lookup seqs = %v, want %v", index.through, want)
			}
			if winner != nil {
				if !res.Duplicate || res.ExecID != winner.ExecID || res.Steered != winner.Steered {
					t.Fatalf("conflict lost first receipt: %+v, %+v", res, winner)
				}
			} else if res.Duplicate || res.Steered != (scenario == "new") {
				t.Fatalf("wrong input decision: %+v", res)
			}
		})
	}
}
