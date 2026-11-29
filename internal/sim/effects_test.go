package sim

import (
	"context"
	"maps"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/shard"
)

func TestEffectsWithFaults(t *testing.T) {
	t.Parallel()
	list := seedList()
	if *seed == 0 {
		list = list[:min(len(list), max(len(list)/10, 1))]
	}
	total := parallelSeeds(t, list, func(t *testing.T, s uint64) Stats {
		return run(t, s, Options{Faults: true, Effects: true}).Stats
	})
	requireEffectCoverage(t, total)
}

func TestEffectsSimulationIsDeterministic(t *testing.T) {
	checkSimulationDeterminism(t, func(uint64) Options {
		return Options{Faults: true, Effects: true}
	})
}

func requireEffectCoverage(t *testing.T, total Stats) {
	t.Helper()
	requireCoverage(t, total, "EffectsProposed", "EffectsDispatched", "EffectsSucceeded", "EffectsUnknown",
		"EffectsCancelled", "EffectsReconciled", "EffectsAfterClose", "EffectLateRejectedOnTombstone",
		"EffectsRepliesLost", "EffectsWorkerCrashes", "EffectsTakeovers", "EffectsKeyedRetries", "EffectsPolls", "EffectsCancelCalls",
		"EffectsExpired", "OutboxEffectUnknown", "OutboxEffectReconciled", "OutboxEffectAfterClose")
}

func TestEffectsPostgresMatchesMemory(t *testing.T) {
	t.Parallel()
	pool, notifier := pgtest.Fresh(t)
	opts := Options{Effects: true, Faults: true}
	mem := run(t, 7, opts)
	requireEffectCoverage(t, mem.Stats)
	opts.NewStores = func(c clock.Clock) Stores { return app.Postgres(pool, notifier, c) }
	onPG := run(t, 7, opts)
	assertEffectsMatch(t, mem, onPG)
	assertPGEffectRows(t, mem, pool)
}

func TestEffectsShardedMatchesMemory(t *testing.T) {
	t.Parallel()
	const s = 7
	opts := Options{Effects: true, Faults: true, CompareShards: true}
	single := run(t, s, opts)
	requireEffectCoverage(t, single.Stats)
	locator := simulationLocator(t)
	seen := make(map[int]bool)
	for _, sid := range single.effectSim.sessions {
		id, err := locator.Locate(shard.Target{Kind: shard.SessionData, Key: sid})
		if err != nil {
			t.Fatal(err)
		}
		seen[id] = true
	}
	if len(seen) != 2 {
		t.Fatal("effects did not exercise both physical shards")
	}
	sharded := func(t *testing.T, stores func(clock.Clock) map[int]app.Stores) Options {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		result := opts
		result.NewStores = func(c clock.Clock) Stores {
			out, err := app.Sharded(ctx, locator, stores(c), app.ShardOptions{DeterministicQueues: true})
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		return result
	}
	t.Run("memory", func(t *testing.T) {
		dual := run(t, s, sharded(t, func(c clock.Clock) map[int]app.Stores {
			return map[int]app.Stores{0: app.MemoryShard(c, locator), 1: app.MemoryShard(c, locator)}
		}))
		assertEffectsMatch(t, single, dual)
	})
	t.Run("postgres", func(t *testing.T) {
		p0, n0 := pgtest.FreshDatabase(t)
		p1, n1 := pgtest.FreshDatabase(t)
		dual := run(t, s, sharded(t, func(c clock.Clock) map[int]app.Stores {
			return map[int]app.Stores{0: app.PostgresShard(p0, n0, c, locator, 0), 1: app.PostgresShard(p1, n1, c, locator, 1)}
		}))
		assertEffectsMatch(t, single, dual)
		assertPGEffectRows(t, single, p0, p1)
	})
}

func assertEffectsMatch(t *testing.T, want, got *World) {
	t.Helper()
	requireEffectCoverage(t, got.Stats)
	if want.Fingerprint() != got.Fingerprint() {
		t.Fatalf("storage fingerprints differ (seed %d)\nwant %s\n got %s", want.opts.Seed, want.Fingerprint(), got.Fingerprint())
	}
}

func assertPGEffectRows(t *testing.T, mem *World, pools ...*pgxpool.Pool) {
	t.Helper()
	type key struct{ sid, table string }
	want := make(map[key]int64)
	for _, sid := range mem.effectSim.sessions {
		events, err := eventlog.ReadAll(t.Context(), mem.log, sid, 0)
		if err != nil {
			t.Fatal(err)
		}
		if n := countPayload[*v1.Event_ProposalAccepted](events); n > 0 {
			want[key{sid, "effects"}] = int64(n)
			want[key{sid, "proposal_receipts"}] = int64(n)
		}
		if n := countPayload[*v1.Event_EffectEvidenceRecorded](events); n > 0 {
			want[key{sid, "effect_receipts"}] = int64(n)
		}
	}
	got := make(map[key]int64)
	for _, pool := range pools {
		rows, err := pool.Query(t.Context(), `SELECT session_id, 'effects', count(*) FROM effects GROUP BY session_id
			UNION ALL SELECT session_id, 'effect_receipts', count(*) FROM effect_receipts GROUP BY session_id
			UNION ALL SELECT session_id, 'proposal_receipts', count(*) FROM proposal_receipts GROUP BY session_id`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var k key
			var count int64
			if err := rows.Scan(&k.sid, &k.table, &count); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			got[k] += count
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	if !maps.Equal(want, got) {
		t.Fatalf("physical effect and receipt rows differ: got %v, want %v", got, want)
	}
}
