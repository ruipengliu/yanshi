package feed

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 通知可以无限迟到，读取失败也不提供存活证明。
type delayedWatcher struct {
	lifecycle.Deletions
	unavailable error
}

func (d delayedWatcher) WaitDeleted(ctx context.Context, _ string) error {
	<-ctx.Done()
	return ctx.Err()
}

func (d delayedWatcher) Get(ctx context.Context, sid string) (*lifecycle.Tombstone, error) {
	if d.unavailable != nil {
		return nil, d.unavailable
	}
	return d.Deletions.Get(ctx, sid)
}

type visibilitySink struct {
	chanSink
	sent       int
	afterFirst func() error
}

func (s *visibilitySink) Event(*v2.Event) error {
	s.sent++
	if s.sent == 1 && s.afterFirst != nil {
		return s.afterFirst()
	}
	return errors.New("unexpected event")
}

func (s *visibilitySink) Delta(live.Delta) error {
	s.sent++
	return errors.New("unexpected delta")
}

func TestStreamChecksVisibilityBeforeDelivery(t *testing.T) {
	const sid = "ses_v1_000_000_s1"
	for _, mode := range []string{"session", "end_user", "after_first", "unavailable", "draft"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			dels := lifecycle.NewMemDeletions()
			log := memlog.New()
			watch := delayedWatcher{Deletions: dels}
			sink := &visibilitySink{}
			remove := func() error {
				_, err := dels.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", Reason: "user", RequestedAt: time.Now()})
				return err
			}
			bus := bufferedLive{deltas: make(chan live.Delta, 1)}
			wantErr, wantSent := ErrDeleted, 0
			switch mode {
			case "session", "draft":
				if err := remove(); err != nil {
					t.Fatal(err)
				}
			case "end_user":
				if _, err := dels.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "del", RequestedAt: time.Now()}); err != nil {
					t.Fatal(err)
				}
			case "after_first":
				sink.afterFirst = remove
				wantSent = 1
			case "unavailable":
				wantErr = errors.New("authority unavailable")
				watch.unavailable = wantErr
			}
			if mode == "draft" {
				bus.deltas <- live.Delta{SessionID: sid, ExecID: "run", ExecEpoch: 1, Text: "synthetic"}
			} else {
				appendN(t, log, 1, 2)
			}
			src := Source{Log: log, Deletions: watch, Live: bus}
			st := &session.State{SessionID: sid, Created: &v2.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
			err := src.Stream(ctx, st, 0, sink)
			if !errors.Is(err, wantErr) || sink.sent != wantSent {
				t.Fatalf("sent %d and returned %v, want %d and %v", sink.sent, err, wantSent, wantErr)
			}
		})
	}
}
