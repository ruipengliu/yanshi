package wiring_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/artifacttest"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/consent/consenttest"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/effecttest"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/eventlogtest"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/inputindextest"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/interactiontest"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/lifecycletest"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/nodetest"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/notify/notifytest"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/outboxtest"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/presence/presencetest"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation/revocationtest"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/sandboxtest"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshottest"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/summary/summarytest"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/usage/budgettest"
	"github.com/ruipengliu/yanshi/internal/kernel/usage/tiertest"
	"github.com/ruipengliu/yanshi/internal/kernel/usage/usagetest"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/workqueuetest"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// 一致性夹具的 Session ID 都固定在槽位 000，全部槽到库 0；两个实际库都参与离线操作。
// 跨片隔离另由 TestShardedRouting 覆盖。
func suiteLocator(t *testing.T) shard.Locator {
	t.Helper()
	l, err := shard.ParseDeployment([]byte(`{"version":"suite","table":{"shards":[0,1],"ranges":[{"first":0,"last":1023,"shard":0}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestShardedConsistency(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var dsns []string
			if backend == "postgres" {
				dsns = []string{pgtest.Database(t), pgtest.Database(t)}
			}
			locator := suiteLocator(t)
			fresh := func(t *testing.T, c clock.Clock) wiring.Stores {
				t.Helper()
				parts := map[int]wiring.Stores{}
				for id := range 2 {
					if backend == "memory" {
						parts[id] = wiring.MemoryShard(c, locator)
					} else {
						var trace pgx.QueryTracer
						if id == 0 && strings.HasSuffix(t.Name(), "/Waking/AdmissionConcurrent") {
							var timings pgtest.Timings
							timings.SetPhase("admission")
							trace = &timings
							t.Cleanup(func() { t.Logf("准入及回读各阶段耗时（次数、最大微秒） %v", timings.Snapshot()) })
						}
						p, n := pgtest.FreshAtTraced(t, dsns[id], trace)
						parts[id] = pgwiring.PostgresShard(p, n, c, locator, id)
					}
				}
				ctx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)
				stores, err := wiring.Sharded(ctx, locator, parts, wiring.ShardOptions{UsageCacheTTL: -1})
				if err != nil {
					t.Fatal(err)
				}
				return stores
			}
			t.Run("Log", func(t *testing.T) {
				t.Parallel()
				eventlogtest.Run(t, func(t *testing.T) eventlog.Log { return fresh(t, clock.Real{}).Log })
			})
			t.Run("Queue", func(t *testing.T) {
				t.Parallel()
				workqueuetest.Run(t, func(t *testing.T, c clock.Clock) workqueue.Queue { return fresh(t, c).Queue })
			})
			t.Run("Dir", func(t *testing.T) {
				t.Parallel()
				nodetest.RunDirectory(t, func(t *testing.T, c clock.Clock) node.Directory { return fresh(t, c).Dir })
			})
			t.Run("Inbox", func(t *testing.T) {
				t.Parallel()
				nodetest.RunInbox(t, func(t *testing.T) node.Inbox { return fresh(t, clock.Real{}).Inbox })
			})
			t.Run("Ledger", func(t *testing.T) {
				t.Parallel()
				sandboxtest.RunLedger(t, func(t *testing.T) sandbox.Ledger { return fresh(t, clock.Real{}).Ledger })
			})
			t.Run("Activity", func(t *testing.T) {
				t.Parallel()
				sandboxtest.RunActivity(t, func(t *testing.T) sandbox.Activity { return fresh(t, clock.Real{}).Activity })
			})
			t.Run("InputAcceptances", func(t *testing.T) {
				t.Parallel()
				inputindextest.Run(t, func(t *testing.T) inputindex.Store { return fresh(t, clock.Real{}).InputAcceptances })
			})
			t.Run("Interactions", func(t *testing.T) {
				t.Parallel()
				interactiontest.Run(t, func(t *testing.T) interaction.Store { return fresh(t, clock.Real{}).Interactions })
			})
			t.Run("Summaries", func(t *testing.T) {
				t.Parallel()
				summarytest.Run(t, func(t *testing.T) summary.Store { return fresh(t, clock.Real{}).Summaries })
			})

			t.Run("ArtifactMeta", func(t *testing.T) {
				t.Parallel()
				artifacttest.RunMeta(t, func(t *testing.T) artifact.MetaStore { return fresh(t, clock.Real{}).ArtifactMeta })
			})
			t.Run("Index", func(t *testing.T) {
				t.Parallel()
				lifecycletest.RunIndex(t, func(t *testing.T) lifecycle.Index { return fresh(t, clock.Real{}).Index })
			})
			t.Run("Deletions", func(t *testing.T) {
				t.Parallel()
				lifecycletest.RunDeletions(t, func(t *testing.T) lifecycle.Deletions { return fresh(t, clock.Real{}).Deletions })
			})
			t.Run("Snapshots", func(t *testing.T) {
				t.Parallel()
				snapshottest.Run(t, func(t *testing.T) session.Snapshots { return fresh(t, clock.Real{}).Snapshots })
			})
			t.Run("Usage", func(t *testing.T) {
				t.Parallel()
				usagetest.Run(t, func(t *testing.T) usage.Store { return fresh(t, clock.Real{}).Usage })
			})
			t.Run("Tiers", func(t *testing.T) {
				t.Parallel()
				tiertest.Run(t, func(t *testing.T) usage.TierStore { return fresh(t, clock.Real{}).Tiers })
			})
			t.Run("Consents", func(t *testing.T) {
				t.Parallel()
				consenttest.Run(t, func(t *testing.T) consent.Store { return fresh(t, clock.Real{}).Consents })
			})
			t.Run("Revocations", func(t *testing.T) {
				t.Parallel()
				revocationtest.Run(t, func(t *testing.T) revocation.Store { return fresh(t, clock.Real{}).Revocations })
			})
			t.Run("Budgets", func(t *testing.T) {
				t.Parallel()
				budgettest.Run(t, func(t *testing.T) usage.BudgetStore { return fresh(t, clock.Real{}).Budgets })
			})
			t.Run("Presence", func(t *testing.T) {
				t.Parallel()
				presencetest.Run(t, func(t *testing.T) presence.Store { return fresh(t, clock.Real{}).Presence })
			})
			t.Run("Push", func(t *testing.T) {
				t.Parallel()
				notifytest.Run(t, func(t *testing.T) notify.Registry { return fresh(t, clock.Real{}).Push })
			})
			t.Run("Waking", func(t *testing.T) {
				t.Parallel()
				eventlogtest.RunWaking(t, func(t *testing.T, c clock.Clock) eventlogtest.WakingStores {
					s := fresh(t, c)
					return eventlogtest.WakingStores{Log: s.Log, Queue: s.Queue, Waking: s.Waking, Inputs: s.InputAcceptances, Interactions: s.Interactions}
				})
			})
			t.Run("StableDeletion", func(t *testing.T) {
				t.Parallel()
				s := fresh(t, clock.Real{})
				lifecycletest.RunStableDeletion(t, s.Index, s.Deletions)
			})
			t.Run("Effects", func(t *testing.T) {
				t.Parallel()
				effecttest.Run(t, func(t *testing.T, c clock.Clock) effecttest.Stores {
					s := fresh(t, c)
					return effecttest.Stores{Effects: s.Effects, Proposals: s.ProposalReceipts, Deletions: s.Deletions}
				})
			})
			t.Run("OutboxAtomic", func(t *testing.T) {
				t.Parallel()
				outboxtest.Run(t, func(t *testing.T) outboxtest.Stores {
					s := fresh(t, clock.Real{})
					return outboxtest.Stores{Log: s.Log, Waking: s.Waking, Queue: s.Queue, Deletions: s.Deletions, Outbox: s.Outbox}
				})
			})
		})
	}
}

func TestRoutedSessionStoresBoundUncancelledCalls(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ctx = context.WithoutCancel(ctx)
	clk := clock.Real{}
	locator := suiteLocator(t)
	stores, err := wiring.Sharded(t.Context(), locator, map[int]wiring.Stores{
		0: wiring.MemoryShard(clk, locator),
		1: wiring.MemoryShard(clk, locator),
	}, wiring.ShardOptions{
		Fanout: wiring.FanoutOptions{ShardTimeout: time.Millisecond},
		Available: func(ctx context.Context, _ int) error {
			if _, ok := ctx.Deadline(); !ok {
				return errors.New("routed call has no deadline")
			}
			<-ctx.Done()
			return ctx.Err()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	const sid = "ses_v1_000_000_timeout"
	now := clk.Now()
	source := revocation.Key{BusinessLine: "bl", EndUser: "user", Kind: "consent", ID: "health"}
	revocationRow := revocation.Record{Key: source, MinValidEpoch: 1, RevokedAt: now, UpdatedAt: now}
	budget := usage.BudgetKey{BusinessLine: "bl", EndUser: "user", RootExecID: "root"}
	reservation := usage.BudgetReservationKey{BudgetKey: budget, EffectID: "effect", Dimension: "calls"}
	req := usage.BudgetReserveRequest{BudgetReservationKey: reservation, SessionID: sid, Amount: 1, At: now}
	// 直接校验每个路由入口，避免外层墓碑检查先超时而掩盖后端调用缺少时限。
	revocations := revocation.Unprotect(stores.Revocations)
	budgets := usage.UnprotectBudgets(stores.Budgets)
	cases := []struct {
		name string
		call func() error
	}{
		{"artifact block", func() error { return stores.ArtifactMeta.BlockSession(ctx, sid, clk.Now()) }},
		{"input state", func() error { _, err := stores.InputAcceptances.State(ctx, sid); return err }},
		{"input lookup", func() error { _, err := stores.InputAcceptances.Lookup(ctx, sid, "input", 1); return err }},
		{"input append", func() error { return stores.InputAcceptances.IndexAppend(ctx, sid, 0, nil) }},
		{"input backfill", func() error { return stores.InputAcceptances.BackfillPage(ctx, sid, 0, nil) }},
		{"input delete", func() error { return stores.InputAcceptances.DeleteSession(ctx, sid) }},
		{"input presence", func() error { _, err := stores.InputAcceptances.HasSession(ctx, sid); return err }},
		{"summary record", func() error { return stores.Summaries.Record(ctx, summary.Checkpoint{SessionID: sid}) }},
		{"summary list", func() error { _, err := stores.Summaries.ListValid(ctx, sid, 1); return err }},
		{"summary source invalidation", func() error { return stores.Summaries.InvalidateBySource(ctx, sid, "input", "source", 1, "revoked") }},
		{"summary invalidation", func() error { return stores.Summaries.InvalidateBySummary(ctx, sid, "summary", "revoked") }},
		{"summary sweep", func() error { return stores.Summaries.SweepInvalidated(ctx, sid) }},
		{"summary delete", func() error { return stores.Summaries.DeleteSession(ctx, sid) }},
		{"summary presence", func() error { _, err := stores.Summaries.HasSession(ctx, sid); return err }},
		{"consent authoritative read", func() error {
			_, err := consent.GetAuthoritative(ctx, stores.Consents, source.BusinessLine, source.EndUser, consent.Kind("health"))
			return err
		}},
		{"revocation write", func() error { _, err := revocations.Revoke(ctx, revocationRow); return err }},
		{"revocation read", func() error { _, _, err := revocations.Get(ctx, source); return err }},
		{"revocation delete session", func() error { return revocations.DeleteSessionForEndUser(ctx, source.EndUser, sid) }},
		{"revocation delete user", func() error { return revocations.DeleteEndUser(ctx, source.BusinessLine, source.EndUser) }},
		{"revocation session presence", func() error { _, err := revocations.HasSessionForEndUser(ctx, source.EndUser, sid); return err }},
		{"revocation user presence", func() error {
			_, err := revocations.HasEndUser(ctx, source.BusinessLine, source.EndUser)
			return err
		}},
		{"budget init", func() error {
			return budgets.InitBudget(ctx, budget.BusinessLine, budget.EndUser, budget.RootExecID, sid, map[string]int64{"calls": 1}, now)
		}},
		{"budget read", func() error {
			_, err := budgets.GetBudget(ctx, budget.BusinessLine, budget.EndUser, budget.RootExecID)
			return err
		}},
		{"budget reserve", func() error { _, err := budgets.Reserve(ctx, req); return err }},
		{"budget reserve batch", func() error { _, err := budgets.ReserveBatch(ctx, []usage.BudgetReserveRequest{req}); return err }},
		{"budget reservation read", func() error { _, err := budgets.GetReservation(ctx, reservation); return err }},
		{"budget reservations list", func() error { _, err := budgets.ListReservations(ctx, budget, reservation.EffectID); return err }},
		{"budget settle", func() error { _, err := budgets.Settle(ctx, reservation, 1, now); return err }},
		{"budget release", func() error { _, err := budgets.ReleaseUnstarted(ctx, reservation, now); return err }},
		{"budget mark unknown", func() error { _, err := budgets.MarkUnknown(ctx, reservation, now); return err }},
		{"budget delete session", func() error { return budgets.DeleteSessionForEndUser(ctx, budget.EndUser, sid) }},
		{"budget delete user", func() error { return budgets.DeleteEndUser(ctx, budget.BusinessLine, budget.EndUser) }},
		{"budget session presence", func() error { _, err := budgets.HasSessionForEndUser(ctx, budget.EndUser, sid); return err }},
		{"budget user presence", func() error { _, err := budgets.HasEndUser(ctx, budget.BusinessLine, budget.EndUser); return err }},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("routed call did not time out: %v", err)
			}
		})
	}
}

func TestEndUserLedgerHoldersUseCurrentServiceStores(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	stores := wiring.Memory(clk)
	core := wiring.New(stores, wiring.Options{Clock: clk})
	now := clk.Now()
	const bl, eu = "bl", "user"
	core.Service.Revocations = revocation.NewMem()
	core.Service.Budgets = usage.NewMemBudgets()
	if _, err := core.Service.Revocations.Revoke(ctx, revocation.Record{
		Key:           revocation.Key{BusinessLine: bl, EndUser: eu, Kind: "consent", ID: "health"},
		MinValidEpoch: 1, RevokedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := core.Service.Budgets.InitBudget(ctx, bl, eu, "root", "ses_v1_000_000_root", map[string]int64{"calls": 1}, now); err != nil {
		t.Fatal(err)
	}
	for _, holder := range core.EndUserData {
		if holder.Name == "revocations" || holder.Name == "budgets" {
			if err := holder.Delete(ctx, bl, eu); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, ledger := range []interface {
		HasEndUser(context.Context, string, string) (bool, error)
	}{core.Service.Revocations, core.Service.Budgets} {
		if exists, err := ledger.HasEndUser(ctx, bl, eu); err != nil || exists {
			t.Fatalf("replacement store retained user data: %v, %v", exists, err)
		}
	}
}

func TestRoutedAuthoritativeConsentBypassesShardCache(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	locator := suiteLocator(t)
	left := wiring.MemoryShard(clk, locator)
	base := left.Consents
	left.Consents = consent.NewCache(base, clk)
	stores, err := wiring.Sharded(ctx, locator, map[int]wiring.Stores{0: left, 1: wiring.MemoryShard(clk, locator)}, wiring.ShardOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, "bl", "user", consent.Kind("health"), clk.Now()); err != nil {
		t.Fatal(err)
	}
	if at, err := stores.Consents.Get(ctx, "bl", "user", consent.Kind("health")); err != nil || at.IsZero() {
		t.Fatalf("prime shard cache = %v, %v", at, err)
	}
	if err := base.Delete(ctx, "bl", "user", consent.Kind("health")); err != nil {
		t.Fatal(err)
	}
	if at, err := consent.GetAuthoritative(ctx, stores.Consents, "bl", "user", consent.Kind("health")); err != nil || !at.IsZero() {
		t.Fatalf("authoritative read through shard cache = %v, %v", at, err)
	}
}

func TestEffectShardPlacement(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			locator, err := shard.ParseDeployment([]byte(`{"version":"effects","table":{"shards":[0,1],"ranges":[{"first":0,"last":511,"shard":0},{"first":512,"last":1023,"shard":1}]}}`))
			if err != nil {
				t.Fatal(err)
			}
			c := clock.NewFake(time.Unix(1700000000, 0))
			parts := map[int]wiring.Stores{}
			for id := range 2 {
				if backend == "memory" {
					parts[id] = wiring.MemoryShard(c, locator)
				} else {
					pool, notifier := pgtest.FreshDatabase(t)
					parts[id] = pgwiring.PostgresShard(pool, notifier, c, locator, id)
				}
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			s, err := wiring.Sharded(ctx, locator, parts, wiring.ShardOptions{})
			if err != nil {
				t.Fatal(err)
			}
			digest := strings.Repeat("a", 64)
			gen := ids.Sequential("sharded")
			for id := range 2 {
				sid := keysIn(t, locator, id, "user")
				k, err := effect.NewKey(gen, sid)
				if err != nil {
					t.Fatal(err)
				}
				e := effect.Effect{Key: k, DispatchStage: effect.Ready, ExecID: "exec", AdapterID: "adapter", CapabilityID: "cap",
					CapabilityVersion: "v1", ParamsSHA256: digest, ProjectionSHA256: digest, Recipient: "receiver",
					Resource: "resource", ReconcileUntil: c.Now().Add(time.Minute)}
				if _, err := s.Effects.Create(ctx, e); err != nil {
					t.Fatal(err)
				}
				pid, err := gen.ForSession("prop", sid)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s.ProposalReceipts.PutProposalReceipt(ctx, effect.ProposalReceipt{
					SessionID: sid, ProposalID: pid, ProposalDigest: digest, AcceptedSeq: 1, ResultJSON: []byte("null"),
				}); err != nil {
					t.Fatal(err)
				}
				if _, err := parts[id].Effects.Get(ctx, k); err != nil {
					t.Fatal(err)
				}
				if _, err := parts[1-id].Effects.Get(ctx, k); !errors.Is(err, effect.ErrNotFound) {
					t.Fatalf("effect found on wrong shard: %v", err)
				}
				if _, err := parts[id].ProposalReceipts.GetProposalReceipt(ctx, sid, pid); err != nil {
					t.Fatal(err)
				}
				if _, err := parts[1-id].ProposalReceipts.GetProposalReceipt(ctx, sid, pid); !errors.Is(err, effect.ErrNotFound) {
					t.Fatalf("proposal found on wrong shard: %v", err)
				}
				if _, err := s.Effects.MarkDispatchStarted(ctx, k, effect.Dispatch{}); err != nil {
					t.Fatal(err)
				}
			}
			for id := range 2 {
				rows, err := s.Effects.ClaimDueReconciles(ctx, time.Second, 1)
				if err != nil || len(rows) != 1 || rows[0].SessionID != keysIn(t, locator, id, "user") {
					t.Fatalf("claim for shard %d = %+v, %v", id, rows, err)
				}
			}
		})
	}
}

func TestEndUserLedgerConsistency(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			fresh := func(t *testing.T) wiring.Stores {
				if backend == "memory" {
					return wiring.Memory(clock.Real{})
				}
				p, n := pgtest.Fresh(t)
				return pgwiring.Postgres(p, n, clock.Real{})
			}
			t.Run("Revocations", func(t *testing.T) {
				revocationtest.Run(t, func(t *testing.T) revocation.Store { return fresh(t).Revocations })
			})
			t.Run("Budgets", func(t *testing.T) {
				budgettest.Run(t, func(t *testing.T) usage.BudgetStore { return fresh(t).Budgets })
			})
		})
	}
}
