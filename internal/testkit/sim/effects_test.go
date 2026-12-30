package sim

import (
	"context"
	"maps"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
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
	// 这些场景逐种子排入计划，单独复现时也必须实际命中。
	if total.EffectsBudgetTakeover == 0 || total.EffectsBudgetReleased == 0 {
		t.Fatalf("missing budget faults: takeover=%d released=%d", total.EffectsBudgetTakeover, total.EffectsBudgetReleased)
	}
	if total.EffectsApprovalExpired == 0 || total.EffectsNodeUnknown == 0 || total.EffectsNodeReplay == 0 || total.EffectsBudgetRecovered == 0 {
		t.Fatalf("missing effect faults: expired=%d unknown=%d replay=%d recovered=%d", total.EffectsApprovalExpired, total.EffectsNodeUnknown, total.EffectsNodeReplay, total.EffectsBudgetRecovered)
	}
	requireCoverage(t, total, "EffectsProposed", "EffectsDispatched", "EffectsSucceeded", "EffectsUnknown",
		"EffectsCancelled", "EffectsReconciled", "EffectsAfterClose", "EffectLateRejectedOnTombstone",
		"EffectsRepliesLost", "EffectsWorkerCrashes", "EffectsTakeovers", "EffectsRecoveredByQuery", "EffectsKeyedRetries", "EffectsPolls", "EffectsCancelCalls",
		"EffectsExpired", "OutboxEffectUnknown", "OutboxEffectReconciled", "OutboxEffectAfterClose")
}

func TestEffectsPostgresMatchesMemory(t *testing.T) {
	t.Parallel()
	pool, notifier := pgtest.Fresh(t)
	opts := Options{Effects: true, Faults: true}
	mem := run(t, 7, opts)
	requireEffectCoverage(t, mem.Stats)
	opts.NewStores = func(c clock.Clock) Stores { return pgwiring.Postgres(pool, notifier, c) }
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
	sharded := func(t *testing.T, stores func(clock.Clock) map[int]wiring.Stores) Options {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		result := opts
		result.NewStores = func(c clock.Clock) Stores {
			out, err := wiring.Sharded(ctx, locator, stores(c), wiring.ShardOptions{DeterministicQueues: true})
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		return result
	}
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		dual := run(t, s, sharded(t, func(c clock.Clock) map[int]wiring.Stores {
			return map[int]wiring.Stores{0: wiring.MemoryShard(c, locator), 1: wiring.MemoryShard(c, locator)}
		}))
		assertEffectsMatch(t, single, dual)
	})
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		p0, n0 := pgtest.FreshDatabase(t)
		p1, n1 := pgtest.FreshDatabase(t)
		dual := run(t, s, sharded(t, func(c clock.Clock) map[int]wiring.Stores {
			return map[int]wiring.Stores{0: pgwiring.PostgresShard(p0, n0, c, locator, 0), 1: pgwiring.PostgresShard(p1, n1, c, locator, 1)}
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
		if n := countPayload[*v2.Event_ProposalAccepted](events); n > 0 {
			want[key{sid, "effects"}] = int64(n)
			want[key{sid, "proposal_receipts"}] = int64(n)
		}
		// 此矩阵只有预留回包丢失会触发接管。旧提案必须单独留下拒绝回执，
		// 不能与新提案的采纳回执相互抵消，也不能留下第二个效果。
		if countPayload[*v2.Event_ExecutionStarted](events) == 2 {
			want[key{sid, "budget_fences"}] = 1
		}
		if n := countPayload[*v2.Event_EffectEvidenceRecorded](events); n > 0 {
			want[key{sid, "effect_receipts"}] = int64(n)
		}
	}
	got := make(map[key]int64)
	for _, pool := range pools {
		rows, err := pool.Query(t.Context(), `SELECT session_id, 'effects', count(*) FROM effects WHERE session_id = ANY($1) GROUP BY session_id
			UNION ALL SELECT session_id, 'effect_receipts', count(*) FROM effect_receipts WHERE session_id = ANY($1) GROUP BY session_id
			UNION ALL SELECT session_id, CASE
				WHEN result_json->>'status' = 'SUBMIT_PROPOSAL_STATUS_ACCEPTED' THEN 'proposal_receipts'
				WHEN result_json @> '{"status":"SUBMIT_PROPOSAL_STATUS_REJECTED","rejectionCode":"budget_admission_rejected"}' THEN 'budget_fences'
				ELSE 'unexpected_receipts'
			END, count(*) FROM proposal_receipts WHERE session_id = ANY($1) GROUP BY 1, 2`, mem.effectSim.sessions)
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
