package wiring_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

type afterDisclosureLog struct {
	eventlog.Log
	onRead func()
}

func (l *afterDisclosureLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	rows, err := l.Log.Read(ctx, sid, after, limit)
	if f := l.onRead; f != nil {
		l.onRead = nil
		f()
	}
	return rows, err
}

// 日志读取期间刚完成的删除必须挡住决策请求。
func TestDecisionRechecksDeletionAfterSeparateHeadRead(t *testing.T) {
	for _, tc := range []struct {
		name        string
		pg, endUser bool
	}{
		{name: "memory_session"},
		{name: "memory_end_user", endUser: true},
		{name: "postgres_session", pg: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stores := wiring.Memory(clock.Real{})
			if tc.pg {
				pool, n := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, n, clock.Real{})
			}
			k, st := activeProjection(t, stores)
			log := &afterDisclosureLog{Log: k.Store.Log}
			k.Store.Log = log
			marked := false
			opts := service.DecideOptions{CheckDisclosure: func(*v1.DecideRequest) error {
				log.onRead = func() {
					var err error
					if tc.endUser {
						_, err = k.Service.Deletions.MarkEndUser(t.Context(), &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "remove", RequestedAt: time.Now()})
					} else {
						_, err = k.Service.Deletions.Mark(t.Context(), &lifecycle.Tombstone{SessionID: st.SessionID, BusinessLine: "biz", Reason: "erasure", RequestedAt: time.Now()})
					}
					if err != nil {
						t.Fatal(err)
					}
					marked = true
				}
				return nil
			}}
			got, err := k.Service.BuildDecideRequest(t.Context(), st, "exec", opts)
			if !marked || got != nil || !errors.Is(err, session.ErrGone) {
				t.Fatalf("deleted=%v request built=%v err=%v", marked, got != nil, err)
			}
		})
	}
}
