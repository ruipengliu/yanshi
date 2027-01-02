package feed

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/memstore"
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

func (d delayedWatcher) Blocked(ctx context.Context, scope lifecycle.Scope) (bool, error) {
	if d.unavailable != nil {
		return false, d.unavailable
	}
	return d.Deletions.Blocked(ctx, scope)
}

type visibilitySink struct {
	chanSink
	sent       int
	afterFirst func() error
}

func (s *visibilitySink) Event(*v1.Event) error {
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
			dels := memstore.New(memstore.Options{}).CoreStores().Deletions
			cores := memstore.New(memstore.Options{}).CoreStores()
			log := cores.Log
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
				appendN(t, cores.SessionTx, 1, 2)
			}
			src := Source{Log: log, Deletions: watch, Live: bus}
			st := &session.State{SessionID: sid, Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
			err := src.Stream(ctx, st, 0, sink)
			if !errors.Is(err, wantErr) || sink.sent != wantSent {
				t.Fatalf("sent %d and returned %v, want %d and %v", sink.sent, err, wantSent, wantErr)
			}
		})
	}
}

type countingDeletions struct {
	lifecycle.Deletions
	checks int
}

func (c *countingDeletions) Get(ctx context.Context, sid string) (*lifecycle.Tombstone, error) {
	c.checks++
	return c.Deletions.Get(ctx, sid)
}

func TestStreamLeasesVisibilityWithTrustedWatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const sid = "ses_v1_000_000_s1"
	dels := memstore.New(memstore.Options{}).CoreStores().Deletions
	counted := &countingDeletions{Deletions: dels}
	log := memstore.New(memstore.Options{}).CoreStores().Log
	bus := bufferedLive{deltas: make(chan live.Delta, 256)}
	for range 200 {
		bus.deltas <- live.Delta{SessionID: sid, ExecID: "run", ExecEpoch: 1, Text: "tok"}
	}
	bus.deltas <- live.Delta{SessionID: sid, ExecID: "run", ExecEpoch: 1, Text: "after-delete"}

	dirty := false
	sent := 0
	sink := traceSink{
		delta: func(live.Delta) error {
			sent++
			if sent == 200 {
				if _, err := dels.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", Reason: "user", RequestedAt: time.Now()}); err != nil {
					return err
				}
				dirty = true
			}
			return nil
		},
		event: func(*v1.Event) error { return nil },
	}
	src := Source{
		Log:       log,
		Live:      bus,
		Deletions: counted,
		WatchAuthority: func(context.Context, string, string) policy.AuthorityWatch {
			return policy.AuthorityWatch{
				Poll:    func() bool { return dirty },
				Stop:    func() {},
				Trusted: true,
			}
		},
	}
	st := &session.State{SessionID: sid, Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
	err := src.Stream(ctx, st, 0, sink)
	if !errors.Is(err, ErrDeleted) {
		t.Fatalf("Stream = %v, want ErrDeleted", err)
	}
	if sent != 200 {
		t.Fatalf("delivered %d deltas, want 200 (must stop immediately after invalidation)", sent)
	}
	if counted.checks > 3 {
		t.Fatalf("Deletions.Get called %d times over 200 deltas, want <= 3", counted.checks)
	}
}
