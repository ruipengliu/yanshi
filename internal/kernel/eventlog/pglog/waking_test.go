package pglog_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/eventlogtest"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestWaking(t *testing.T) {
	eventlogtest.RunWaking(t, func(t *testing.T, c clock.Clock) eventlogtest.WakingStores {
		pool, n := pgtest.Fresh(t)
		inputs, interactions := pginputindex.Store{Pool: pool}, pginteraction.Store{Pool: pool}
		l := pglog.New(pool, n).WithInputIndex(inputs).WithInteractionIndex(interactions)
		q := pgqueue.New(pool, c, pgqueue.Sessions).WithNotifier(n)
		return eventlogtest.WakingStores{Log: l, Queue: q, Waking: l.Waking(q), Inputs: inputs, Interactions: interactions}
	})
}
