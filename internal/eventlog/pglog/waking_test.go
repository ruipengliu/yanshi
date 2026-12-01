package pglog_test

import (
	"testing"

	"yanshi/internal/clock"
	"yanshi/internal/eventlog/eventlogtest"
	"yanshi/internal/eventlog/pglog"
	"yanshi/internal/inputindex/pginputindex"
	"yanshi/internal/interaction/pginteraction"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/workqueue/pgqueue"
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
