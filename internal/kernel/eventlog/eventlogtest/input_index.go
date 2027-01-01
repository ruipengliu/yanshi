package eventlogtest

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type indexAppender interface {
	IndexAppend(ctx context.Context, sid string, expectedSeq uint64, events []*v1.Event) error
}

// RunInputIndex 运行输入接受索引的一致性套件（InputAccepted）。
func RunInputIndex(t *testing.T, fresh func(*testing.T) eventlog.InputIndexStore) {
	ctx := t.Context()
	const sid = "ses_v1_000_000_inputindex"
	const other = "ses_v1_000_000_other"
	at := timestamppb.New(time.Unix(1700000000, 0))
	inEvent := func(execID, inputID string, steered bool) *v1.Event {
		return &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: execID, InputId: inputID, Steered: steered,
		}}}
	}
	events := []*v1.Event{
		inEvent("e1", "dup", false),
		inEvent("e1", "steer", true),
		inEvent("e1", "steer2", true),
		{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", InputId: "background", Steered: true, FromCall: "remote"}}},
		inEvent("e2", "dup", false),
		inEvent("e2", "later", true),
	}
	for i, e := range events {
		e.SessionId, e.Seq, e.Time, e.Id = sid, uint64(i+1), at, "event"
	}

	t.Run("WatermarkOnly", func(t *testing.T) {
		s := fresh(t)
		app, ok := s.(indexAppender)
		if !ok {
			t.Skip("store indexes atomically inside EventLog.Append")
		}
		appendPage := func(after uint64, page ...*v1.Event) {
			t.Helper()
			if err := app.IndexAppend(ctx, sid, after, page); err != nil {
				t.Fatal(err)
			}
		}
		check := func(through uint64, run string, root uint64) {
			t.Helper()
			st, err := s.State(ctx, sid)
			if err != nil || st.IndexedThroughSeq != through || st.CurrentExecID != run || st.CurrentExecSeq != root {
				t.Fatalf("状态 %+v, %v，期望 %d/%s/%d", st, err, through, run, root)
			}
		}
		appendPage(3, events[3:4]...)
		check(0, "", 0)
		appendPage(0, events[:3]...)
		appendPage(3, events[3:4]...)
		check(4, "e1", 1)
		appendPage(4, &v1.Event{Time: at, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e2", FromCall: "voice"}}})
		check(5, "e2", 5)
		appendPage(5, events[5])
		rows, err := s.Lookup(ctx, sid, "later", 6)
		if err != nil || len(rows) != 1 || rows[0].CausalRootSeq != 5 {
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
		if _, err := s.Lookup(ctx, sid, "dup", 1); !errors.Is(err, eventlog.ErrInputIndexNotReady) && !errors.Is(err, storage.ErrNotReady) {
			t.Fatalf("冷索引应返回 ErrInputIndexNotReady，实得 %v", err)
		}
		writePage := s.BackfillPage
		if app, ok := s.(indexAppender); ok {
			writePage = app.IndexAppend
		}
		must(writePage(ctx, sid, 0, events[:2]))
		must(writePage(ctx, sid, 2, events[2:]))
		must(writePage(ctx, other, 0, []*v1.Event{{SessionId: other, Seq: 1, Time: at, Id: "o1",
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "oe", InputId: "dup"}}}}))

		rows, err := s.Lookup(ctx, sid, "dup", uint64(len(events)))
		if err != nil || len(rows) != 2 || rows[0].AcceptedSeq != 1 || rows[1].AcceptedSeq != 5 {
			t.Fatalf("dup rows = %+v, err = %v", rows, err)
		}
		if rows, err := s.Lookup(ctx, sid, "background", uint64(len(events))); err != nil || len(rows) != 0 {
			t.Fatalf("from_call input should not be indexed: %+v, %v", rows, err)
		}
		if _, err := s.Lookup(ctx, sid, "dup", math.MaxUint64); !errors.Is(err, eventlog.ErrInputIndexNotReady) && !errors.Is(err, storage.ErrNotReady) {
			t.Fatalf("watermark ahead should return ErrInputIndexNotReady, got %v", err)
		}
		if err := s.DeleteSession(ctx, sid); err != nil {
			t.Fatal(err)
		}
		if has, err := s.HasSession(ctx, sid); err != nil || has {
			t.Fatalf("HasSession after delete = %v, %v", has, err)
		}
		if err := s.BackfillPage(ctx, sid, 4, events[4:]); !errors.Is(err, eventlog.ErrInputIndexGap) && !errors.Is(err, storage.ErrGap) {
			t.Fatalf("gap backfill err = %v", err)
		}
		must(s.BackfillPage(ctx, sid, 0, events[:4]))
		must(s.BackfillPage(ctx, sid, 4, events[4:]))
		if has, err := s.HasSession(ctx, other); err != nil || !has {
			t.Fatalf("other session removed: %v, %v", has, err)
		}
	})
}
