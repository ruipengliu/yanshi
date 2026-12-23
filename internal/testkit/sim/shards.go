package sim

import (
	"context"
	"errors"
	"fmt"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact/pgartifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// checkDeletedShard 故意检查实际分片而非路由结果：错库残留同样违反删除不变量。
func (w *World) checkDeletedShard(ctx context.Context, s wiring.Stores, sid string, _ bool) error {
	for _, item := range []struct {
		q   workqueue.Queue
		key string
	}{{s.Queue, sid}, {s.SandboxQueue, sandbox.NodeID(sid)}} {
		has, err := item.q.(workqueue.Inspector).Contains(ctx, item.key)
		if err != nil {
			return err
		}
		if has {
			return fmt.Errorf("invariant: deleted session %s retains queued work", sid)
		}
	}
	if events, err := eventlog.ReadAll(ctx, s.Log, sid, 0); err != nil {
		return err
	} else if len(events) > 0 {
		return fmt.Errorf("invariant: deleted session %s retains events", sid)
	}
	if snap, err := s.Snapshots.Get(ctx, sid); err != nil {
		return err
	} else if snap != nil {
		return fmt.Errorf("invariant: deleted session %s retains snapshot", sid)
	}
	meta := s.ArtifactMeta
	if local, ok := meta.(pgartifact.Meta); ok {
		local.Select = nil
		meta = local
	}
	if rows, err := meta.List(ctx, sid); err != nil {
		return err
	} else if len(rows) > 0 {
		return fmt.Errorf("invariant: deleted session %s retains artifacts", sid)
	}
	index := s.Index
	if local, ok := index.(pglifecycle.Index); ok {
		local.Select = nil
		index = local
	}
	if _, err := index.LookupSession(ctx, sid); !errors.Is(err, lifecycle.ErrNotFound) {
		return fmt.Errorf("invariant: deleted session %s retains index: %v", sid, err)
	}
	if err := checkSessionResidue(ctx, s, sid); err != nil {
		return err
	}
	if has, err := s.Ledger.HasSession(sid); err != nil {
		return err
	} else if has {
		return fmt.Errorf("invariant: deleted session %s retains ledger", sid)
	}
	if err := checkDeletedEffects(ctx, s, sid, w.possibleSessionOwners(sid)...); err != nil {
		return err
	}
	rows, err := s.Outbox.List(ctx, simBusinessLine)
	if err != nil {
		return err
	}
	if w.opts.Effects {
		effRows, err := s.Outbox.List(ctx, simEffectBusinessLine)
		if err != nil {
			return err
		}
		rows = append(rows, effRows...)
	}
	for _, e := range rows {
		if e.SessionID == sid && e.Kind != outbox.SessionDeleted {
			return fmt.Errorf("invariant: deleted session %s retains envelope", sid)
		}
	}
	boxes := []string{sandbox.NodeID(sid)}
	for _, n := range w.nodes {
		boxes = append(boxes, n.id)
	}
	for _, eu := range w.inboxUsers() {
		for _, box := range boxes {
			rows, _, err := s.Inbox.Pending(ctx, eu, box)
			if err != nil {
				return err
			}
			for _, inv := range rows {
				if inv.GetSessionId() == sid {
					return fmt.Errorf("invariant: deleted session %s retains inbox call", sid)
				}
			}
		}
	}
	return nil
}

// checkSessionResidue 直接检查实际库，空视图也可能留有版本行或沙箱活跃记录。
func checkSessionResidue(ctx context.Context, s wiring.Stores, sid string) error {
	presence := s.Presence.(interface {
		HasSessionData(context.Context, string) (bool, error)
	})
	if has, err := presence.HasSessionData(ctx, sid); err != nil || has {
		return fmt.Errorf("invariant: deleted session %s retains presence or its version: %v, %v", sid, has, err)
	}
	inbox := s.Inbox.(interface {
		HasSandboxInbox(context.Context, string) (bool, error)
	})
	if has, err := inbox.HasSandboxInbox(ctx, sid); err != nil || has {
		return fmt.Errorf("invariant: deleted session %s retains sandbox inbox or its version: %v, %v", sid, has, err)
	}
	activity := s.Activity.(interface {
		Contains(context.Context, string) (bool, error)
	})
	if has, err := activity.Contains(ctx, sandbox.NodeID(sid)); err != nil {
		return err
	} else if has {
		return fmt.Errorf("invariant: deleted session %s retains sandbox activity", sid)
	}
	return nil
}

func checkDeletedEffects(ctx context.Context, s wiring.Stores, sid string, endUsers ...string) error {
	for _, ledger := range []struct {
		name string
		effect.SessionChecker
	}{
		{"effects/effect_receipts", s.Effects},
		{"proposal_receipts", s.ProposalReceipts},
		{"input_acceptances", s.InputAcceptances},
		{"interactions", s.Interactions},
		{"summaries", s.Summaries},
		{"model_streams", s.ModelStreams},
	} {
		if ledger.SessionChecker == nil {
			continue
		}
		has, err := ledger.HasSession(ctx, sid)
		if err != nil {
			return fmt.Errorf("check %s for deleted session %s: %w", ledger.name, sid, err)
		}
		if has {
			return fmt.Errorf("invariant: deleted session %s retains %s", sid, ledger.name)
		}
	}
	for _, ledger := range []struct {
		name  string
		check func(context.Context, string, string) (bool, error)
	}{
		{"revocations", sessionRevocationsCheck(s)},
		{"budgets", sessionBudgetsCheck(s)},
	} {
		if ledger.check == nil {
			continue
		}
		for _, eu := range endUsers {
			has, err := ledger.check(ctx, eu, sid)
			if has || err != nil {
				return fmt.Errorf("invariant: deleted session %s retains %s: %v, %v", sid, ledger.name, has, err)
			}
		}
	}

	return nil
}

func sessionRevocationsCheck(s wiring.Stores) func(context.Context, string, string) (bool, error) {
	if s.Revocations == nil {
		return nil
	}
	return s.Revocations.HasSessionForEndUser
}

func sessionBudgetsCheck(s wiring.Stores) func(context.Context, string, string) (bool, error) {
	if s.Budgets == nil {
		return nil
	}
	return s.Budgets.HasSessionForEndUser
}

func (w *World) possibleSessionOwners(sid string) []string {
	if owner := w.effectSim.owners[sid]; owner != "" {
		return []string{owner}
	}
	return w.inboxUsers()
}

func (w *World) countShardCoverage(locator shard.Locator) error {
	seen := map[int]bool{}
	userShards := map[string]map[int]bool{}
	all := append(append(append([]string{}, w.known()...), w.deleted...), w.closed...)
	for _, sid := range all {
		id, err := locator.Locate(shard.Target{Kind: shard.SessionData, Key: sid})
		if err != nil {
			return err
		}
		seen[id] = true
		events, err := w.log.Read(context.Background(), sid, 0, 1)
		if err != nil {
			return err
		}
		if len(events) > 0 && events[0].GetSessionCreated() != nil {
			eu := events[0].GetSessionCreated().GetEndUser()
			if userShards[eu] == nil {
				userShards[eu] = map[int]bool{}
			}
			userShards[eu][id] = true
			index, err := locator.Locate(shard.Target{Kind: shard.SessionIndex, Key: sid})
			if err != nil {
				return err
			}
			owner, err := locator.Locate(shard.Target{Kind: shard.EndUser, Key: eu})
			if err != nil {
				return err
			}
			if index != owner {
				return fmt.Errorf("invariant: Session index differs from EndUser shard")
			}
		}
	}
	w.Stats.ShardsWithSessions = len(seen)
	for _, locations := range userShards {
		if len(locations) > 1 {
			w.Stats.CrossShardUserSessions++
		}
	}
	for child, parent := range w.parentOf {
		c, err := locator.Locate(shard.Target{Kind: shard.SessionData, Key: child})
		if err != nil {
			return err
		}
		p, err := locator.Locate(shard.Target{Kind: shard.SessionData, Key: parent})
		if err != nil {
			return err
		}
		if c != p {
			w.Stats.CrossShardDelegations++
		}
	}
	return nil
}
