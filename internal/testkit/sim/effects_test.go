package sim

import (
	"maps"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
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
	if total.EffectsApprovalExpired == 0 || total.EffectsNodeUnknown == 0 || total.EffectsNodeReplay == 0 {
		t.Fatalf("missing effect faults: expired=%d unknown=%d replay=%d", total.EffectsApprovalExpired, total.EffectsNodeUnknown, total.EffectsNodeReplay)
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
