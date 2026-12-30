package wiring_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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

func (l *afterDisclosureLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v2.Event, error) {
	rows, err := l.Log.Read(ctx, sid, after, limit)
	if f := l.onRead; f != nil {
		l.onRead = nil
		f()
	}
	return rows, err
}

// 摘要、日志和删除记录不都在同一存储视图时，最后一次日志读取也可能阻塞。
// 读取期间刚完成的删除必须挡住决策请求，包括摘要库已独立检查过删除的情形。
func TestDecisionRechecksDeletionAfterSeparateHeadRead(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		pg, noSummaries, endUser bool
	}{
		{name: "separate_stores"},
		{name: "without_summaries", noSummaries: true, endUser: true},
		{name: "integrated_summary_separate_log", pg: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stores := wiring.Memory(clock.Real{})
			if tc.pg {
				pool, n := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, n, clock.Real{})
			}
			k, st := activeProjection(t, stores)
			if tc.noSummaries {
				k.Service.Summaries = nil
			}
			log := &afterDisclosureLog{Log: k.Store.Log}
			k.Store.Log = log
			marked := false
			opts := service.DecideOptions{CheckDisclosure: func(*v2.DecideRequest) error {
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

// 归属用户也可能在另一个分片。当会话库慢于用户库时，不能只复用读会话前的检查结果。
func TestDecisionRechecksRemoteOwnerAfterHeadRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	loc := splitLocator(t)
	parts := map[int]wiring.Stores{0: wiring.MemoryShard(clock.Real{}, loc), 1: wiring.MemoryShard(clock.Real{}, loc)}
	left := parts[0]
	log := &afterDisclosureLog{Log: left.Log}
	left.Log = log
	parts[0] = left
	stores, err := wiring.Sharded(ctx, loc, parts, wiring.ShardOptions{})
	if err != nil {
		t.Fatal(err)
	}
	user := userIn(loc, 1)
	k, st := activeProjectionFor(t, stores, keysIn(t, loc, 0, user), user)
	marked := false
	opts := service.DecideOptions{CheckDisclosure: func(*v2.DecideRequest) error {
		log.onRead = func() {
			_, err := parts[1].Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: user, RequestID: "remove", RequestedAt: time.Now()})
			if err != nil {
				t.Fatal(err)
			}
			marked = true
		}
		return nil
	}}
	if got, err := k.Service.BuildDecideRequest(ctx, st, "exec", opts); !marked || got != nil || !errors.Is(err, session.ErrGone) {
		t.Fatalf("marked=%v request built=%v err=%v", marked, got != nil, err)
	}
}
