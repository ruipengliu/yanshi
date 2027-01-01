package sim

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/janitor"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func (w *World) newJanitor() *janitor.Janitor {
	w.nextJ++
	var ret map[string]lifecycle.Retention
	if w.opts.Archives {
		ret = map[string]lifecycle.Retention{
			simBusinessLine: {
				ArchiveAfterClose: 4 * time.Second,
				ArchiveAfterIdle:  8 * time.Second,
				ArchiveHotTail:    2,
			},
		}
	}
	j := w.core.Janitor(fmt.Sprintf("j%d", w.nextJ), ret)
	if w.opts.Archives {
		// PG pg_stat_activity 基于真实墙钟，禁用以避免破坏内存与 PG 差分模拟的确定性。
		j.OutboxSafety = nil
	}
	j.BeforeStage = func(context.Context, string) {
		if w.faults && w.crash != nil && w.chance(0.1) {
			w.crash()
		}
	}
	return j
}

func (w *World) stepJanitorDid(i int) (bool, error) {
	ctx, cancel := context.WithCancel(context.Background())
	crashed := false
	w.crash = func() { crashed = true; cancel() }
	defer func() { w.crash = nil; cancel() }()
	j := w.janitors[i]
	did, err := j.Step(ctx)
	if crashed {
		w.tracef("crash %s (mid-cleanup)", j.ID)
		w.Stats.JanitorCrashes++
		w.janitors[i] = w.newJanitor()
		return true, nil
	}
	if did {
		w.tracef("step %s", j.ID)
	}
	if err != nil {
		return did, fmt.Errorf("janitor %s step: %w", j.ID, err)
	}
	return did, nil
}

func (w *World) replace(i int) error {
	id, err := w.svc.Create(context.Background(), service.CreateRequest{
		BusinessLine: simBusinessLine,
		EndUser:      w.users[i],
		TargetID:     simTargetID,
	})
	if err != nil {
		return err
	}
	w.sessions[i] = id
	return nil
}

func (w *World) closeSession() error {
	i := w.rng.IntN(len(w.sessions))
	sid := w.sessions[i]
	if err := w.svc.Close(context.Background(), sid, "sim", "test"); err != nil {
		if errors.Is(err, service.ErrNotFound) || errors.Is(err, sessionErrGone(err)) {
			return nil
		}
		return fmt.Errorf("close %s: %w", sid, err)
	}
	w.Stats.Closes++
	w.closed = append(w.closed, sid)
	w.tracef("close %s", sid)
	return w.replace(i)
}

func sessionErrGone(err error) error {
	if errors.Is(err, lifecycle.ErrNotFound) {
		return err
	}
	return nil
}

func (w *World) deleteSession() error {
	i := w.rng.IntN(len(w.sessions))
	sid := w.sessions[i]
	reason := "end_user"
	if w.chance(0.3) {
		reason = lifecycle.ReasonRetention
	} else if w.chance(0.3) {
		reason = lifecycle.ReasonErasure
	}
	w.CollectStats()
	if err := w.svc.Delete(context.Background(), sid, reason, ""); err != nil {
		if errors.Is(err, service.ErrNotFound) {
			return nil
		}
		return fmt.Errorf("delete %s: %w", sid, err)
	}
	w.Stats.Deletions++
	w.deleted = append(w.deleted, sid)
	w.tracef("delete %s (%s)", sid, reason)
	return w.replace(i)
}

func (w *World) checkDeleted(checkAll bool) error {
	ctx := context.Background()
	for _, sid := range w.deleted {
		tomb, err := w.deletions.Get(ctx, sid)
		if errors.Is(err, lifecycle.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if tomb.CompletedAt.IsZero() {
			if checkAll {
				return fmt.Errorf("invariant: deleted session %s never completed", sid)
			}
			continue
		}
		if !checkAll && w.verifiedDeleted[sid] {
			continue
		}
		if err := w.checkDeletedStore(ctx, sid); err != nil {
			return err
		}
		w.Stats.DeletedSessionVersionsChecked++
		if !w.verifiedDeleted[sid] {
			w.verifiedDeleted[sid] = true
			w.Stats.DeletionsCompleted++
		}
	}
	return nil
}

func (w *World) checkDeletedStore(ctx context.Context, sid string) error {
	if err := checkDeletedData(ctx, w.stores.Log, w.stores.Snapshots, sid); err != nil {
		return err
	}
	if _, err := w.stores.Index.LookupSession(ctx, sid); !errors.Is(err, lifecycle.ErrNotFound) {
		return fmt.Errorf("invariant: deleted session %s retains index entry: %w", sid, err)
	}
	if err := w.checkDeletedEffects(ctx, sid); err != nil {
		return err
	}
	if artifacts, err := w.artifacts.List(ctx, sid); err != nil || len(artifacts) != 0 {
		return fmt.Errorf("invariant: deleted session %s retains %d artifacts: %w", sid, len(artifacts), err)
	}
	return nil
}

func (w *World) checkDeletedEffects(ctx context.Context, sid string) error {
	if has, err := w.stores.Effects.HasSession(ctx, sid); err != nil || has {
		return fmt.Errorf("invariant: deleted session %s retains effects: %v, %w", sid, has, err)
	}
	if has, err := w.stores.ProposalReceipts.HasSession(ctx, sid); err != nil || has {
		return fmt.Errorf("invariant: deleted session %s retains proposal receipts: %v, %w", sid, has, err)
	}
	return nil
}

func (w *World) inboxUsers() []string {
	out := make([]string, 0, len(w.users)+len(w.deletedUsers))
	out = append(out, w.users...)
	out = append(out, w.deletedUsers...)
	return out
}
