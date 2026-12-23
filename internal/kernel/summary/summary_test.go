package summary_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/summary/pgsummary"
	"github.com/ruipengliu/yanshi/internal/kernel/summary/summarytest"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestStores(t *testing.T) {
	t.Run("Memory", func(t *testing.T) {
		summarytest.Run(t, func(*testing.T) summary.Store { return summary.NewMem(clock.Real{}) })
	})
	t.Run("Postgres", func(t *testing.T) {
		summarytest.Run(t, func(t *testing.T) summary.Store {
			pool, _ := pgtest.Fresh(t)
			return pgsummary.Store{Pool: pool, Clock: clock.Real{}}
		})
	})
}

type recordHook struct {
	summary.Store
	after func() error
}

func (h recordHook) Record(ctx context.Context, c summary.Checkpoint) error {
	if err := h.Store.Record(ctx, c); err != nil {
		return err
	}
	return h.after()
}

type checker func(context.Context, string, string, []summary.SourceVersion) (bool, string, error)

func (c checker) IsRevoked(ctx context.Context, bl, eu string, src []summary.SourceVersion) (bool, string, error) {
	return c(ctx, bl, eu, src)
}

func TestPublishRechecksSourcesAndDeletion(t *testing.T) {
	for _, deleting := range []bool{false, true} {
		name := "source"
		if deleting {
			name = "session"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			s := summary.NewMem(clk)
			d := lifecycle.NewMemDeletions()
			parent := summary.Checkpoint{SessionID: "session", SummaryID: "parent", FromSeq: 1, ThroughSeq: 2, SummaryRef: "ref",
				SourceDependencies: []summary.SourceVersion{{Kind: "artifact", ID: "source", Epoch: 1}}}
			if err := s.Record(ctx, parent); err != nil {
				t.Fatal(err)
			}
			child := summary.Checkpoint{SessionID: parent.SessionID, SummaryID: "child", FromSeq: 1, ThroughSeq: 2, SummaryRef: "ref",
				ParentSummaryIDs: []string{parent.SummaryID}}
			revoked, calls := false, 0
			check := checker(func(ctx context.Context, bl, eu string, sources []summary.SourceVersion) (bool, string, error) {
				calls++
				if ctx.Err() != nil || bl != "biz" || eu != "user" || len(sources) != 1 || sources[0] != parent.SourceDependencies[0] {
					t.Fatalf("wrong source snapshot or context: %v, %q, %q, %+v", ctx.Err(), bl, eu, sources)
				}
				return revoked, "erased", nil
			})
			writeErr := errors.New("lost write acknowledgement")
			store := recordHook{Store: s, after: func() error {
				cancel()
				revoked = true
				if deleting {
					_, err := d.Mark(t.Context(), &lifecycle.Tombstone{
						SessionID: parent.SessionID, BusinessLine: "biz", RequestedAt: clk.Now(),
					})
					return errors.Join(writeErr, err)
				}
				return writeErr
			}}
			err := summary.Publish(ctx, store, d, check, "biz", "user", child)
			if deleting {
				if !errors.Is(err, summary.ErrDeleted) || calls != 1 {
					t.Fatalf("publish racing deletion = %v, %d checks", err, calls)
				}
				if has, err := s.HasSession(t.Context(), parent.SessionID); has || err != nil {
					t.Fatalf("deleted session revived: %v, %v", has, err)
				}
			} else {
				if !errors.Is(err, summary.ErrRevoked) || !errors.Is(err, writeErr) || calls != 2 {
					t.Fatalf("publish racing revocation = %v, %d checks", err, calls)
				}
				rows, err := s.ListValid(t.Context(), parent.SessionID, 2)
				if err != nil || len(rows) != 1 || rows[0].SummaryID != parent.SummaryID {
					t.Fatalf("revoked child remained visible: %+v, %v", rows, err)
				}
			}
		})
	}
}
