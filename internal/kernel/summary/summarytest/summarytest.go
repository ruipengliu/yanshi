// Package summarytest 提供摘要检查点存储的一致性套件。
package summarytest

import (
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/summary"
)

func Run(t *testing.T, fresh func(*testing.T) summary.Store) {
	ctx := t.Context()
	const sid = "ses_v1_000_000_summary"
	const other = "ses_v1_000_000_other"
	cp := func(id string, through uint64, parents ...string) summary.Checkpoint {
		return summary.Checkpoint{SessionID: sid, SummaryID: id, ExecID: "exec", BizVersion: "version",
			StrategyVersion: "strategy", FromSeq: 1, ThroughSeq: through, SummaryRef: "artifact://summary", ParentSummaryIDs: parents}
	}
	t.Run("DAG", func(t *testing.T) {
		s := fresh(t)
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		list := func(through uint64, want ...string) []summary.Checkpoint {
			t.Helper()
			rows, err := s.ListValid(ctx, sid, through)
			must(err)
			var got []string
			for _, row := range rows {
				got = append(got, row.SummaryID)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("valid summaries = %v, want %v", got, want)
			}
			return rows
		}
		for _, bad := range []summary.Checkpoint{cp("self", 1, "self"), cp("missing", 1, "absent"), cp("bad-range", 0)} {
			if err := s.Record(ctx, bad); !errors.Is(err, summary.ErrInvalid) {
				t.Fatalf("invalid checkpoint %q = %v", bad.SummaryID, err)
			}
		}
		first := cp("first", 2)
		first.SourceDependencies = []summary.SourceVersion{{Kind: "input", ID: "source", Epoch: 2, VersionRef: "v2"}}
		freshVersion := cp("fresh", 2)
		freshVersion.SourceDependencies = []summary.SourceVersion{{Kind: "input", ID: "source", Epoch: 3}}
		must(s.Record(ctx, first))
		must(s.Record(ctx, freshVersion))
		must(s.Record(ctx, cp("child", 4, "first")))
		must(s.Record(ctx, cp("descendant", 4, "child", "fresh")))
		if err := s.Record(ctx, cp("first", 5, "descendant")); !errors.Is(err, summary.ErrConflict) {
			t.Fatalf("replacement formed a cycle: %v", err)
		}
		foreign := cp("foreign", 1, "first")
		foreign.SessionID = other
		if err := s.Record(ctx, foreign); !errors.Is(err, summary.ErrInvalid) {
			t.Fatalf("cross-session dependency: %v", err)
		}
		foreign.ParentSummaryIDs = nil
		must(s.Record(ctx, foreign))
		rows := list(2, "first", "fresh")
		if rows[0].BizVersion != first.BizVersion || rows[0].ExecID != first.ExecID || rows[0].CreatedAt.IsZero() ||
			!slices.Equal(rows[0].SourceDependencies, first.SourceDependencies) {
			t.Fatalf("checkpoint metadata = %+v", rows[0])
		}
		must(s.InvalidateBySource(ctx, sid, "input", "source", 2, "equal epoch"))
		list(math.MaxUint64, "first", "fresh", "child", "descendant")
		for range 2 {
			must(s.InvalidateBySource(ctx, sid, "input", "source", 3, "correction"))
		}
		list(math.MaxUint64, "fresh")
		for _, parent := range []string{"absent", "child"} {
			if err := s.Record(ctx, cp("fresh", 4, parent)); !errors.Is(err, summary.ErrConflict) {
				t.Fatalf("duplicate summary with invalid parent %q: %v", parent, err)
			}
		}
		if err := s.Record(ctx, cp("invalid-parent", 4, "child")); !errors.Is(err, summary.ErrInvalid) {
			t.Fatalf("accepted invalidated parent: %v", err)
		}
		must(s.Record(ctx, cp("child-of-fresh", 4, "fresh")))
		must(s.InvalidateBySummary(ctx, sid, "fresh", "erasure"))
		list(math.MaxUint64)
		if has, err := s.HasSession(ctx, sid); !has || err != nil {
			t.Fatalf("invalidated rows must be tracked until swept: %v, %v", has, err)
		}
		must(s.SweepInvalidated(ctx, sid))
		if has, err := s.HasSession(ctx, sid); has || err != nil {
			t.Fatalf("residue after sweep: %v, %v", has, err)
		}
		must(s.Record(ctx, cp("live", 1)))
		must(s.DeleteSession(ctx, sid))
		must(s.DeleteSession(ctx, sid))
		if has, err := s.HasSession(ctx, sid); has || err != nil {
			t.Fatalf("residue after deletion: %v, %v", has, err)
		}
		if has, err := s.HasSession(ctx, other); !has || err != nil {
			t.Fatalf("foreign session affected: %v, %v", has, err)
		}
	})
}
