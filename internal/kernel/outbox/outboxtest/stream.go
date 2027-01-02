package outboxtest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

// Published 等待其他 schema 的短事务退出；xmin 是数据库级水位，不属于单个测试 schema。
func Published(t *testing.T, s outbox.Reader, req outbox.Request, count int) outbox.Page {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		page, err := s.Read(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Events) == count {
			return page
		}
		select {
		case <-ctx.Done():
			t.Fatalf("published %d events, want %d", len(page.Events), count)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func RunStream(t *testing.T, fresh func(*testing.T) Stores) {
	t.Run("DeletionRetention", func(t *testing.T) { RunDeletionRetention(t, fresh) })
	ctx := context.Background()
	appendRows := func(t *testing.T, s Stores, bl, sid string, kinds ...outbox.Kind) []outbox.Envelope {
		t.Helper()
		var env []outbox.Envelope
		var events []*v1.Event
		for i, kind := range kinds {
			seq := uint64(i + 1)
			e := outbox.Envelope{EnvelopeID: outbox.ID(sid, seq, kind), BusinessLine: bl,
				SessionID: sid, Seq: seq, Kind: kind}
			switch kind {
			case outbox.ApprovalRequested, outbox.EffectUnknown, outbox.EffectReconciled, outbox.EffectReconciledAfterClose, outbox.InteractionPending:
				e.EffectID = fmt.Sprintf("eff_%d", seq)
			}
			env = append(env, e)
			events = append(events, &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "r", ExecEpoch: 1, ProposalId: "p", StateRev: 1,
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}}})
		}
		if err := appendViaTx(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 0, nil, env, events...); err != nil {
			t.Fatal(err)
		}
		return env
	}
	read := func(t *testing.T, s Stores, req outbox.Request) outbox.Page {
		t.Helper()
		page, err := s.Outbox.Read(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	t.Run("PaginationFilterAndSafeHead", func(t *testing.T) {
		s := fresh(t)
		req := outbox.Request{BusinessLine: "bl", Limit: 1}
		h, err := s.Outbox.Head(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		want := appendRows(t, s, "bl", "ses_v1_000_000_s", outbox.ExecutionCompleted, outbox.ApprovalRequested, outbox.ExecutionFailed)
		appendRows(t, s, "other", "ses_v1_000_000_foreign", outbox.ApprovalRequested)
		Published(t, s.Outbox, outbox.Request{BusinessLine: "bl"}, 3)
		stats, err := s.Outbox.Stats(ctx)
		if err != nil || stats.Rows != 4 || stats.Bytes <= 0 {
			t.Fatalf("retained space=%+v %v", stats, err)
		}
		req.After = h
		for _, e := range want {
			page := read(t, s, req)
			if !reflect.DeepEqual(page.Events, []outbox.Envelope{e}) {
				t.Fatalf("page=%+v", page)
			}
			req.After = page.Next
		}
		if page := read(t, s, req); len(page.Events) != 0 || page.Next == "" {
			t.Fatalf("tail=%+v", page)
		}
		filtered := read(t, s, outbox.Request{BusinessLine: "bl", Kinds: []outbox.Kind{outbox.ApprovalRequested}})
		if !reflect.DeepEqual(filtered.Events, []outbox.Envelope{want[1]}) {
			t.Fatal("filter or tenant isolation failed")
		}
		_, err = s.Outbox.Read(ctx, outbox.Request{BusinessLine: "bl", After: filtered.Next})
		if !errors.Is(err, outbox.ErrFilter) {
			t.Fatalf("filter change=%v", err)
		}
		_, err = s.Outbox.Read(ctx, outbox.Request{BusinessLine: "other", After: filtered.Next})
		if !errors.Is(err, outbox.ErrScope) {
			t.Fatalf("scope change=%v", err)
		}
		canonical := outbox.Request{BusinessLine: "bl", Kinds: []outbox.Kind{outbox.ApprovalRequested, outbox.ExecutionCompleted}}
		page := read(t, s, canonical)
		canonical.After, canonical.Kinds = page.Next, []outbox.Kind{outbox.ExecutionCompleted, outbox.ApprovalRequested, outbox.ApprovalRequested}
		read(t, s, canonical)
	})
	t.Run("EmptyProgressAndValidation", func(t *testing.T) {
		s := fresh(t)
		req := outbox.Request{BusinessLine: "bl", Kinds: []outbox.Kind{outbox.ApprovalRequested}}
		first := read(t, s, req)
		appendRows(t, s, "bl", "ses_v1_000_000_s", outbox.ExecutionCompleted)
		Published(t, s.Outbox, outbox.Request{BusinessLine: "bl"}, 1)
		req.After = first.Next
		page := read(t, s, req)
		if len(page.Events) != 0 || page.Next == first.Next {
			t.Fatal("empty filtered page did not advance")
		}
		appendRows(t, s, "other", "ses_v1_000_000_foreign", outbox.ExecutionCompleted)
		Published(t, s.Outbox, outbox.Request{BusinessLine: "other"}, 1)
		req.After = page.Next
		foreignProgress := read(t, s, req)
		if len(foreignProgress.Events) != 0 || foreignProgress.Next == page.Next {
			t.Fatal("empty tenant page did not advance")
		}
		for _, bad := range []outbox.Request{
			{BusinessLine: "bl", After: "bad"}, {BusinessLine: "bl", After: page.Next + "x"},
			{BusinessLine: "bl", Limit: 1001}, {BusinessLine: "bl", Kinds: []outbox.Kind{"bad"}},
			{BusinessLine: "bl", After: strings.Repeat("x", 5000)},
		} {
			if _, err := s.Outbox.Read(ctx, bad); err == nil {
				t.Fatal("invalid request accepted")
			}
		}
		if err := s.Outbox.RotateEpoch(ctx); err != nil {
			t.Fatal(err)
		}
		req.After = page.Next
		if _, err := s.Outbox.Read(ctx, req); !errors.Is(err, outbox.ErrEpoch) {
			t.Fatalf("old epoch=%v", err)
		}
		// 新世代从空游标开始，不复用旧检查点。
		req.After = ""
		read(t, s, req)
	})
	t.Run("RetentionObservationBatchesAndEmptyFloor", func(t *testing.T) {
		s := fresh(t)
		req := outbox.Request{BusinessLine: "bl"}
		old := read(t, s, req)
		now := time.Unix(1000, 0)
		if err := s.Outbox.Maintain(ctx, clock.NewFake(now).Now, 1); err != nil {
			t.Fatal(err)
		}
		appendRows(t, s, "bl", "ses_v1_000_000_a", outbox.ExecutionCompleted, outbox.ApprovalRequested)
		appendRows(t, s, "bl", "ses_v1_000_000_b", outbox.ExecutionCompleted)
		Published(t, s.Outbox, req, 3)
		// 旧检查点不覆盖随后才可发布的行；经过四天也不能按写入时间删。
		if err := s.Outbox.Maintain(ctx, clock.NewFake(now.Add(96*time.Hour)).Now, 1); err != nil {
			t.Fatal(err)
		}
		if page := read(t, s, req); len(page.Events) != 3 {
			t.Fatal("premature retention")
		}
		at := now.Add(168 * time.Hour)
		if err := s.Outbox.Maintain(ctx, clock.NewFake(at).Now, 1); err != nil {
			t.Fatal(err)
		}
		req.After = old.Next
		if _, err := s.Outbox.Read(ctx, req); !errors.Is(err, outbox.ErrExpired) {
			t.Fatalf("partial cleanup cursor=%v", err)
		}
		for range 4 {
			if err := s.Outbox.Maintain(ctx, clock.NewFake(at).Now, 1); err != nil {
				t.Fatal(err)
			}
		}
		if rows, err := s.Outbox.List(ctx, "bl"); err != nil || len(rows) != 0 {
			t.Fatalf("remaining=%d %v", len(rows), err)
		}
		if _, err := s.Outbox.Read(ctx, req); !errors.Is(err, outbox.ErrExpired) {
			t.Fatalf("empty floor=%v", err)
		}
		req.After = ""
		page := read(t, s, req)
		if len(page.Events) != 0 || page.Next == "" {
			t.Fatal("fresh consumer cannot start at floor")
		}
	})
	t.Run("SessionDeletionDoesNotInventFloor", func(t *testing.T) {
		s := fresh(t)
		req := outbox.Request{BusinessLine: "bl"}
		old := read(t, s, req)
		appendRows(t, s, "bl", "ses_v1_000_000_s", outbox.ApprovalRequested)
		Published(t, s.Outbox, req, 1)
		if err := s.Outbox.DeleteSession(ctx, "ses_v1_000_000_s"); err != nil {
			t.Fatal(err)
		}
		req.After = old.Next
		read(t, s, req)
		now := time.Unix(1000, 0)
		for _, at := range []time.Time{now, now.Add(outbox.Retention)} {
			if err := s.Outbox.Maintain(ctx, clock.NewFake(at).Now, 100); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.Outbox.Read(ctx, req); !errors.Is(err, outbox.ErrExpired) {
			t.Fatalf("empty table lost floor=%v", err)
		}
	})
}

// RunDeletionRetention 独立验证删除信封不随 Session 清除，但与普通信封使用相同保留期。
func RunDeletionRetention(t *testing.T, fresh func(*testing.T) Stores) {
	s := fresh(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	tomb := &lifecycle.Tombstone{SessionID: "ses_v1_000_000_s", BusinessLine: "bl", Reason: "service", RequestedAt: now}
	if _, err := s.Deletions.Mark(ctx, tomb); err != nil {
		t.Fatal(err)
	}
	Published(t, s.Outbox, outbox.Request{BusinessLine: "bl"}, 1)
	if err := s.Outbox.DeleteSession(ctx, "ses_v1_000_000_s"); err != nil {
		t.Fatal(err)
	}
	if err := s.Outbox.Maintain(ctx, clock.NewFake(now).Now, 1); err != nil {
		t.Fatal(err)
	}
	if err := s.Outbox.Maintain(ctx, clock.NewFake(now.Add(outbox.Retention-time.Second)).Now, 1); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.Outbox.List(ctx, "bl"); err != nil || len(rows) != 1 {
		t.Fatal("deletion envelope pruned early")
	}
	if err := s.Outbox.Maintain(ctx, clock.NewFake(now.Add(outbox.Retention)).Now, 1); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.Outbox.List(ctx, "bl"); err != nil || len(rows) != 0 {
		t.Fatal("deletion envelope not pruned")
	}
}
