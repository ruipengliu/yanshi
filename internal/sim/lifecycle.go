package sim

import (
	"context"
	"errors"
	"fmt"
	"time"

	"yanshi/internal/agent/memory"
	"yanshi/internal/eventlog"
	"yanshi/internal/janitor"
	"yanshi/internal/lifecycle"
	"yanshi/internal/modelgw/modelstream"
	"yanshi/internal/sandbox"
	"yanshi/internal/service"
	"yanshi/internal/workqueue"
)

// Session 生命周期的模拟（ADR-0015）：随机关闭与删除 Session——
// 可能发生在 Run 进行中、设备执行中、沙箱执行中——并在 Janitor 的任意清理阶段注入崩溃。
// 被关闭或删除的 Session 由同一 EndUser 的新 Session 替换，使其余路径的覆盖不受影响。

func (w *World) newJanitor() *janitor.Janitor {
	w.nextJ++
	j := w.core.Janitor(fmt.Sprintf("j%d", w.nextJ), w.provider, nil, 0)
	j.BeforeStage = func(context.Context, string) {
		if w.faults && w.crash != nil && w.chance(0.1) {
			w.crash()
		}
	}
	return j
}

func (w *World) stepJanitor(i int) error {
	_, err := w.stepJanitorDid(i)
	return err
}

// stepJanitorDid 推进一个 Janitor，并报告它是否做了事（清理队列为空时为 false）。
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

// replace 用同一 EndUser 的新 Session 替换 sessions[i]。
func (w *World) replace(i int) error {
	id, err := w.svc.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: w.users[i], Agent: "sim"})
	if err != nil {
		return err
	}
	w.sessions[i] = id
	return nil
}

func (w *World) closeSession() error {
	i := w.rng.IntN(len(w.sessions))
	return w.closeAt(i, w.svc.Close(context.Background(), w.sessions[i], "sim", "test"))
}

// closeAt 处理关闭第 i 个 Session 的结果 err：结果未知时客户端重试。
func (w *World) closeAt(i int, err error) error {
	sid := w.sessions[i]
	var cf cancelFault
	var sf *storeFault
	for range 6 {
		if !errors.As(err, &cf) && !errors.As(err, &sf) {
			break
		}
		// 关闭已写入、撤回委托失败，或写入的结果未知（存储故障）：客户端重试，关闭之后的步骤（撤回、索引、销毁工作区）
		// 须在重试中补上。
		w.tracef("close %s: %v; retrying", sid, err)
		err = w.svc.Close(context.Background(), sid, "sim", "test")
	}
	gaveUp := errors.As(err, &cf)
	if gaveUp {
		w.tracef("close %s: %v; giving up", sid, err)
		err = nil
	}
	if err != nil {
		return fmt.Errorf("close %s: %w", sid, err)
	}
	if !gaveUp {
		// 关闭之后的步骤都已完成：未了结的后台调用的投递已撤回，设备不得再执行它们（ADR-0035）。
		st, err := w.svc.Load(context.Background(), sid)
		if err != nil {
			return err
		}
		for id := range st.Background {
			w.withdrawn[id] = true
		}
	}
	if stream := w.callStreams[sid]; !gaveUp && stream != "" {
		if err := w.checkStaleCallFinal(context.Background(), sid, stream, service.ErrConflict); err != nil {
			return err
		}
		w.Stats.CallCloseFences++
	}

	w.Stats.Closes++
	w.closed = append(w.closed, sid)
	w.tracef("close %s", sid)
	return w.replace(i)
}

func (w *World) deleteSession() error {
	i := w.rng.IntN(len(w.sessions))
	sid := w.sessions[i]
	// 一部分删除是保留期到期（Janitor 的 Sweep 以 retention 为原因删除）：Session 写入的 Memory 保留（ADR-0052）。
	// 写过 Memory 的 Session 很少（多数 memory_save 被闸门要求审批或参数不合法），所以先以它的名义写入一条：每次到期删除
	// 都检验 Memory 是否保留。
	reason := "end_user"
	if w.chance(0.6) {
		reason = lifecycle.ReasonRetention
		if w.chance(0.5) {
			reason = lifecycle.ReasonErasure
		}
		w.nextInput++
		if _, err := w.memories.Save(context.Background(), memory.SaveRequest{BusinessLine: "bl", EndUser: w.users[i], SessionID: sid,
			CallID: fmt.Sprintf("retention-%d", w.nextInput), Category: "preference", Content: fmt.Sprintf("偏好 到期 %d", w.nextInput)}); err != nil {
			w.tracef("memory before retention %s: %v", sid, err) // 条数达到上限等：照常删除
		}
	}
	if reason == lifecycle.ReasonErasure {
		st, err := w.svc.Load(context.Background(), sid)
		if err != nil {
			return err
		}
		w.Stats.Erasures++
		if st.Active() != nil {
			w.Stats.ErasuresInFlight++
		}
	}
	// 给两类后端的删除差分留下真实的在途流记录。
	key := modelstream.Key{SessionID: sid, Key: "sim-stream", Generation: 1}
	if _, err := modelstream.Admit(context.Background(), w.stores.ModelStreams, key, modelstream.Model, "sim-gateway", time.Hour); err != nil {
		return fmt.Errorf("admit stream for deletion of %s: %w", sid, err)
	}
	if err := w.svc.Delete(context.Background(), sid, reason, ""); err != nil {
		return fmt.Errorf("delete %s: %w", sid, err)
	}
	if stream := w.callStreams[sid]; stream != "" {
		if err := w.checkStaleCallFinal(context.Background(), sid, stream, service.ErrNotFound); err != nil {
			return err
		}
		w.Stats.CallDeletionFences++
	}

	if lifecycle.KeepsMemory(reason) {
		w.nextInput++
		callID := fmt.Sprintf("late-%d", w.nextInput)
		_, err := w.memories.Save(context.Background(), memory.SaveRequest{BusinessLine: "bl", EndUser: w.users[i], SessionID: sid,
			CallID: callID, Category: "preference", Content: fmt.Sprintf("迟到写入 %d", w.nextInput)})
		if !errors.Is(err, memory.ErrNotFound) && !errors.Is(err, memory.ErrLimit) {
			return fmt.Errorf("late memory: %w", err)
		}
		memoryID, idErr := memory.CallMemoryID(memory.SaveRequest{BusinessLine: "bl", EndUser: w.users[i], SessionID: sid, CallID: callID})
		if idErr != nil {
			return idErr
		}
		if _, err := w.stores.Memories.Get(context.Background(), w.users[i], memoryID); !errors.Is(err, memory.ErrNotFound) {
			return fmt.Errorf("invariant: late memory survived deletion of %s", sid)
		}
		if reason == lifecycle.ReasonErasure && errors.Is(err, memory.ErrNotFound) {
			w.Stats.ErasureLateWithdrawn++
		}
	}
	w.Stats.Deletions++
	w.deleted = append(w.deleted, sid)
	w.tracef("delete %s (%s)", sid, reason)
	return w.replace(i)
}

// lifecycleDone 报告清理队列已空、全部删除都已完成、设备 Inbox 中不再有待投递项（含清除本地记录的请求）。
func (w *World) lifecycleDone() (bool, error) {
	ctx := context.Background()
	if pending, err := w.deletions.Pending(ctx, 1); err != nil || len(pending) > 0 {
		return false, err
	}
	if pending, err := w.deletions.PendingEndUsers(ctx, 1); err != nil || len(pending) > 0 {
		return false, err
	}
	for _, n := range w.nodes {
		if items, _, err := w.hub.Inbox.Pending(ctx, n.hello.GetEndUser(), n.id); err != nil || len(items) > 0 {
			return false, err
		}
	}
	return true, nil
}

// checkDeleted 检查已完成删除的 Session 在所有存储中都不再有数据，并且没有"复活"。
func (w *World) checkDeleted(final bool) error {
	if err := w.checkOutbox(); err != nil {
		return err
	}
	return w.checkDeletedStores(final)
}

// checkDeletedStores 检查已删除 Session 在各底层存储与队列中无残留，直接读存储而不使用日志缓存。
func (w *World) checkDeletedStores(final bool) error {
	ctx := context.Background()
	if err := w.checkEndUserDeleted(final); err != nil {
		return err
	}
	for _, sid := range w.deleted {
		if !final && w.opts.NewStores != nil && w.verifiedDeleted[sid] {
			continue
		}
		t, err := w.deletions.Get(ctx, sid)
		if err != nil {
			return fmt.Errorf("invariant: deleted session %s has no tombstone: %w", sid, err)
		}
		if t.CompletedAt.IsZero() {
			continue
		}
		parts := w.stores.Shards()
		if w.opts.CompareShards || len(parts) > 1 {
			for _, part := range parts {
				if err := w.checkDeletedShard(ctx, part, sid, lifecycle.KeepsMemory(t.Reason)); err != nil {
					return err
				}
			}
		} else {
			if err := checkDeletedEffects(ctx, w.stores, sid, w.possibleSessionOwners(sid)...); err != nil {
				return err
			}
			if err := checkSessionResidue(ctx, w.stores, sid); err != nil {
				return err
			}
		}
		if final {
			w.Stats.DeletedSessionVersionsChecked++
		}
		if q, ok := w.queue.(workqueue.Inspector); ok {
			has, err := q.Contains(ctx, sid)
			if err != nil {
				return err
			}
			if has {
				return fmt.Errorf("invariant: deleted session %s still in work queue or dues", sid)
			}
		}
		if events, _ := eventlog.ReadAll(ctx, w.log, sid, 0); len(events) > 0 {
			return fmt.Errorf("invariant: deleted session %s has %d events", sid, len(events))
		}
		if _, err := w.index.LookupSession(ctx, sid); !errors.Is(err, lifecycle.ErrNotFound) {
			return fmt.Errorf("invariant: deleted session %s is still indexed", sid)
		}
		if list, _ := w.artifacts.List(ctx, sid); len(list) > 0 {
			return fmt.Errorf("invariant: deleted session %s has %d artifacts", sid, len(list))
		}
		if w.provider.Exists(sandbox.NodeID(sid)) {
			return fmt.Errorf("invariant: deleted session %s still has a sandbox workspace", sid)
		}
		boxes := []string{sandbox.NodeID(sid)}
		for _, n := range w.nodes {
			boxes = append(boxes, n.id)
		}
		for _, user := range w.inboxUsers() {
			for _, b := range boxes {
				items, _, err := w.hub.Inbox.Pending(ctx, user, b)
				if err != nil {
					return err
				}
				for _, it := range items {
					if it.GetSessionId() == sid {
						return fmt.Errorf("invariant: deleted session %s has call %s pending on %s", sid, it.GetCallId(), b)
					}
				}
			}
		}
		if snap, err := w.store.Snapshots.Get(ctx, sid); err != nil {
			return err
		} else if snap != nil {
			return fmt.Errorf("invariant: deleted session %s still has a projection snapshot", sid)
		}
		// 按保留期到期删除时 Memory 保留，其余删除一并清除（ADR-0052）。账号注销另行删除该用户的全部 Memory。
		if s, ok := w.stores.Memories.(*memory.MemStore); ok && s.HasSession(sid) {
			if !lifecycle.KeepsMemory(t.Reason) {
				return fmt.Errorf("invariant: deleted session %s still has memories", sid)
			}
			if final {
				if t.Reason == lifecycle.ReasonErasure {
					w.Stats.ErasureKeptMemories++
				} else {
					w.Stats.RetentionKeptMemories++
				}
			}
		}
		if exists, err := w.ledger.HasSession(sid); err != nil {
			return err
		} else if exists {
			return fmt.Errorf("invariant: deleted session %s still in the sandbox ledger", sid)
		}
		if final {
			// 收敛后设备都已上线并处理了清除请求。
			for _, n := range w.nodes {
				if n.ledger.HasSession(sid) {
					return fmt.Errorf("invariant: device %s still holds records of deleted session %s", n.id, sid)
				}
			}
		} else if w.opts.NewStores != nil {
			if w.verifiedDeleted == nil {
				w.verifiedDeleted = map[string]bool{}
			}
			w.verifiedDeleted[sid] = true
		}
	}
	if final {
		for _, sid := range w.closed {
			if w.provider.Exists(sandbox.NodeID(sid)) {
				return fmt.Errorf("invariant: closed session %s still has a sandbox workspace", sid)
			}
		}
	}
	return nil
}

// inboxUsers 包含注销前保留的设备归属与替换 Session 的用户；日志删后仍能检查所有 Inbox。
func (w *World) inboxUsers() []string {
	users := append([]string(nil), w.users...)
	users = append(users, w.deletedUsers...)
	for _, n := range w.nodes {
		users = append(users, n.hello.GetEndUser())
	}
	return users
}
