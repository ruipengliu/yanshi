package app_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/artifact/artifacttest"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/consent/consenttest"
	"yanshi/internal/effect"
	"yanshi/internal/effect/effecttest"
	"yanshi/internal/eventlog"
	"yanshi/internal/eventlog/eventlogtest"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/lifecycle/lifecycletest"
	"yanshi/internal/memory"
	"yanshi/internal/memory/memorytest"
	"yanshi/internal/node"
	"yanshi/internal/node/nodetest"
	"yanshi/internal/notify"
	"yanshi/internal/notify/notifytest"
	"yanshi/internal/outbox/outboxtest"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/presence"
	"yanshi/internal/presence/presencetest"
	"yanshi/internal/sandbox"
	"yanshi/internal/sandbox/sandboxtest"
	"yanshi/internal/session"
	"yanshi/internal/session/snapshottest"
	"yanshi/internal/shard"
	"yanshi/internal/usage"
	"yanshi/internal/usage/tiertest"
	"yanshi/internal/usage/usagetest"
	"yanshi/internal/workqueue"
	"yanshi/internal/workqueue/workqueuetest"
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
			fresh := func(t *testing.T, c clock.Clock) app.Stores {
				t.Helper()
				parts := map[int]app.Stores{}
				for id := range 2 {
					if backend == "memory" {
						parts[id] = app.MemoryShard(c, locator)
					} else {
						p, n := pgtest.FreshAt(t, dsns[id])
						parts[id] = app.PostgresShard(p, n, c, locator, id)
					}
				}
				ctx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)
				stores, err := app.Sharded(ctx, locator, parts, app.ShardOptions{UsageCacheTTL: -1})
				if err != nil {
					t.Fatal(err)
				}
				return stores
			}
			t.Run("Log", func(t *testing.T) {
				eventlogtest.Run(t, func(t *testing.T) eventlog.Log { return fresh(t, clock.Real{}).Log })
			})
			t.Run("Queue", func(t *testing.T) {
				workqueuetest.Run(t, func(t *testing.T, c clock.Clock) workqueue.Queue { return fresh(t, c).Queue })
			})
			t.Run("Dir", func(t *testing.T) {
				nodetest.RunDirectory(t, func(t *testing.T, c clock.Clock) node.Directory { return fresh(t, c).Dir })
			})
			t.Run("Inbox", func(t *testing.T) {
				nodetest.RunInbox(t, func(t *testing.T) node.Inbox { return fresh(t, clock.Real{}).Inbox })
			})
			t.Run("Ledger", func(t *testing.T) {
				sandboxtest.RunLedger(t, func(t *testing.T) sandbox.Ledger { return fresh(t, clock.Real{}).Ledger })
			})
			t.Run("Activity", func(t *testing.T) {
				sandboxtest.RunActivity(t, func(t *testing.T) sandbox.Activity { return fresh(t, clock.Real{}).Activity })
			})
			t.Run("ArtifactMeta", func(t *testing.T) {
				artifacttest.RunMeta(t, func(t *testing.T) artifact.MetaStore { return fresh(t, clock.Real{}).ArtifactMeta })
			})
			t.Run("Index", func(t *testing.T) {
				lifecycletest.RunIndex(t, func(t *testing.T) lifecycle.Index { return fresh(t, clock.Real{}).Index })
			})
			t.Run("Deletions", func(t *testing.T) {
				lifecycletest.RunDeletions(t, func(t *testing.T) lifecycle.Deletions { return fresh(t, clock.Real{}).Deletions })
			})
			t.Run("Memories", func(t *testing.T) {
				memorytest.RunStore(t, func(t *testing.T) memory.Store { return fresh(t, clock.Real{}).Memories })
			})
			t.Run("Access", func(t *testing.T) {
				memorytest.RunAccess(t, func(t *testing.T) memory.Store { return fresh(t, clock.Real{}).Memories })
			})
			t.Run("Grants", func(t *testing.T) {
				memorytest.RunGrants(t, func(t *testing.T) memory.Grants { return fresh(t, clock.Real{}).Grants })
			})
			t.Run("Snapshots", func(t *testing.T) {
				snapshottest.Run(t, func(t *testing.T) session.Snapshots { return fresh(t, clock.Real{}).Snapshots })
			})
			t.Run("Usage", func(t *testing.T) {
				usagetest.Run(t, func(t *testing.T) usage.Store { return fresh(t, clock.Real{}).Usage })
			})
			t.Run("Tiers", func(t *testing.T) {
				tiertest.Run(t, func(t *testing.T) usage.TierStore { return fresh(t, clock.Real{}).Tiers })
			})
			t.Run("Consents", func(t *testing.T) {
				consenttest.Run(t, func(t *testing.T) consent.Store { return fresh(t, clock.Real{}).Consents })
			})
			t.Run("Presence", func(t *testing.T) {
				presencetest.Run(t, func(t *testing.T) presence.Store { return fresh(t, clock.Real{}).Presence })
			})
			t.Run("Push", func(t *testing.T) {
				notifytest.Run(t, func(t *testing.T) notify.Registry { return fresh(t, clock.Real{}).Push })
			})
			t.Run("Waking", func(t *testing.T) {
				eventlogtest.RunWaking(t, func(t *testing.T, c clock.Clock) eventlogtest.WakingStores {
					s := fresh(t, c)
					return eventlogtest.WakingStores{Log: s.Log, Queue: s.Queue, Waking: s.Waking}
				})
			})
			t.Run("StableDeletion", func(t *testing.T) {
				s := fresh(t, clock.Real{})
				lifecycletest.RunStableDeletion(t, s.Index, s.Deletions)
			})
			t.Run("Effects", func(t *testing.T) {
				effecttest.Run(t, func(t *testing.T, c clock.Clock) effecttest.Stores {
					s := fresh(t, c)
					return effecttest.Stores{Effects: s.Effects, Proposals: s.ProposalReceipts, Deletions: s.Deletions}
				})
			})
			t.Run("OutboxAtomic", func(t *testing.T) {
				outboxtest.Run(t, func(t *testing.T) outboxtest.Stores {
					s := fresh(t, clock.Real{})
					return outboxtest.Stores{Log: s.Log, Waking: s.Waking, Queue: s.Queue, Deletions: s.Deletions, Outbox: s.Outbox}
				})
			})
		})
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
			parts := map[int]app.Stores{}
			for id := range 2 {
				if backend == "memory" {
					parts[id] = app.MemoryShard(c, locator)
				} else {
					pool, notifier := pgtest.FreshDatabase(t)
					parts[id] = app.PostgresShard(pool, notifier, c, locator, id)
				}
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			s, err := app.Sharded(ctx, locator, parts, app.ShardOptions{})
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
