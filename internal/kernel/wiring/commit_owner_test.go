package wiring_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type afterOwnerAppend struct {
	eventlog.Log
	move func()
}

func (l *afterOwnerAppend) Append(ctx context.Context, scope lifecycle.Scope, after uint64, env []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	n, err := l.Log.Append(ctx, scope, after, env, events...)
	if err == nil {
		l.move()
	}
	return n, err
}

func TestAppendRechecksOwnerAfterMoveToLocal(t *testing.T) {
	ctx := t.Context()
	loc := splitLocator(t)
	user := userIn(loc, 1)
	sid := keysIn(t, loc, 0, user)
	local := wiring.Memory(clock.Real{})
	log := &afterOwnerAppend{Log: local.Log}
	local.Log = log
	all, err := wiring.Sharded(ctx, loc, map[int]wiring.Stores{0: local, 1: wiring.Memory(clock.Real{})}, wiring.ShardOptions{})
	if err != nil {
		t.Fatal(err)
	}
	log.move = func() {
		if _, err := local.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
			BusinessLine: "biz", EndUser: user, RequestID: "erase", RequestedAt: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
		if err := all.SwapLocator(shard.DefaultLocator()); err != nil {
			t.Fatal(err)
		}
	}
	scope := lifecycle.Scope{SessionID: sid, BusinessLine: "biz", EndUser: user}
	head, err := all.Log.Append(ctx, scope, 0, nil, &v2.Event{Id: "one", Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "biz", EndUser: user, Target: &v2.TargetRef{TargetId: "target"}}}})
	if head != 0 || !errors.Is(err, eventlog.ErrGone) {
		t.Fatalf("reported committed head=%d without checking moved owner: %v", head, err)
	}
	if rows, err := log.Read(ctx, sid, 0, 1); err != nil || len(rows) != 1 {
		t.Fatal("missing actual local commit")
	}
}
