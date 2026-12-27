package notify_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
)

type deliverFunc func(context.Context, *notify.Device, notify.Message) error

func (f deliverFunc) Push(ctx context.Context, d *notify.Device, m notify.Message) error {
	return f(ctx, d, m)
}

func TestPushRechecksBeforeEveryDevice(t *testing.T) {
	for _, when := range []string{"missing_authority", "before", "during"} {
		t.Run(when, func(t *testing.T) {
			n, _, _, _ := setup(t)
			ctx := t.Context()
			mark := func() {
				_, err := n.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "erase", RequestedAt: t0})
				if err != nil {
					t.Fatal(err)
				}
			}
			want := 0
			switch when {
			case "missing_authority":
				n.Deletions = nil
			case "before":
				mark()
			case "during":
				want = 1
			}
			calls := 0
			n.Pusher = deliverFunc(func(context.Context, *notify.Device, notify.Message) error {
				calls++
				if when == "during" && calls == 1 {
					mark()
				}
				return errors.New("temporary failure")
			})
			out, err := n.Deliver(ctx, approval)
			if calls != want || err == nil || out == notify.Pushed {
				t.Fatalf("attempts=%d want=%d outcome=%s err=%v", calls, want, out, err)
			}
		})
	}
}

func TestPushLogsDoNotContainClientFields(t *testing.T) {
	const marker = "private-synthetic-marker"
	n, _, _, reg := setup(t)
	ctx := t.Context()
	d := &notify.Device{BusinessLine: "bl", EndUser: "u", DeviceID: marker + "-device", Platform: marker + "-platform", Token: marker + "-token"}
	if err := reg.Register(ctx, d, n.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	n.Logger = slog.New(slog.NewJSONHandler(&buf, nil))
	n.Pusher = notify.LogPusher{Logger: n.Logger}
	msg := approval
	msg.CallID = marker + "-call"
	if out, err := n.Deliver(ctx, msg); out != notify.Pushed || err != nil {
		t.Fatal(out, err)
	}
	n.Pusher = deliverFunc(func(context.Context, *notify.Device, notify.Message) error { return errors.New(marker) })
	if out, err := n.Deliver(ctx, msg); out != notify.PushFailed || err != nil {
		t.Fatal(out, err)
	}
	if strings.Contains(buf.String(), marker) {
		t.Fatal("client fields reached push logs")
	}
}

func TestAsyncPushBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, _, _, _ := setup(t)
		n.MaxInFlight = 2
		var attempts atomic.Int32
		block := make(chan struct{})
		n.Pusher = deliverFunc(func(context.Context, *notify.Device, notify.Message) error { attempts.Add(1); <-block; return nil })
		for range 20 {
			n.Notify(t.Context(), approval)
		}
		synctest.Wait()
		total := attempts.Load()
		close(block)
		synctest.Wait()
		n.Notify(t.Context(), approval)
		synctest.Wait()
		if total != 2 || attempts.Load() != 3 {
			t.Fatalf("concurrent=%d total after retry=%d", total, attempts.Load())
		}
	})
}
