// Package janitor 在后台回收已关闭与已删除 Session 的资源。
//
// Janitor 以工作队列认领 Session（键为 Session ID），与 Worker 一样以 Step 推进、可被任意进程接管。
// 每个清理阶段都是幂等的；删除流程的最后再扫一遍，清除"先写、后查"窗口中漏进来的写入。
package janitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type Janitor struct {
	// ContinueIndependent 只由多分片装配启用；跨片删除步骤仍须全部确认。
	ContinueIndependent bool
	Outbox              outbox.Maintainer
	ID                  string
	Queue               workqueue.Queue // 清理队列（pgqueue.Janitor）
	// Service 用于保留策略触发的关闭与删除。
	Service *service.Service
	Store   *session.Store
	// Data 是除日志与索引之外存放 Session 数据的全部地方，删除 Session 时按顺序清除（app.SessionData）。
	Data      []lifecycle.Holder
	Artifacts *artifact.Service
	// Workspaces 在 Session 关闭时销毁其沙箱工作区（删除时它也在 Data 中）。
	Workspaces sandbox.Workspaces
	// Inbox 与 Nodes 用于请求设备清除本地记录。
	Inbox node.Inbox
	Nodes node.Directory
	// Ledger 是沙箱控制器共享的去重账本，定期清理过期记录。
	Ledger sandbox.Ledger
	// WorkQueue 持有执行租约。删除时在设备清理和级联删除之前先撤销它。
	WorkQueue workqueue.Queue
	Index     lifecycle.Index
	Deletions lifecycle.Deletions
	// EndUserGrace 在全部 Session 与 EndUser 数据清除完成之后起算。
	EndUserGrace time.Duration
	// EndUserData 在到期屏障移除前再清理，失败保留屏障，下一轮重试。
	EndUserData []lifecycle.EndUserHolder
	// Retention 是各业务线的保留策略，键为业务线名。
	Retention map[string]lifecycle.Retention
	// Usage 非 nil 时清理早于 UsageRetention 的用量。
	Usage          usage.Store
	UsageRetention time.Duration
	// Presence 非 nil 时清理过期的在场记录。
	Presence         presence.Store
	ReapModelStreams func(context.Context) error
	Clock            clock.Clock
	Logger           *slog.Logger

	LeaseTTL time.Duration
	IdleWait time.Duration
	// SweepEvery 是保留策略与兜底扫描的间隔。
	SweepEvery time.Duration
	// PromoteBudget 是一次 Sweep 迁移全部队列的时间预算，默认 SweepEvery / 2。
	// 在批次边界检查，给保留策略留出时间；已开始的一批允许完成。
	PromoteBudget time.Duration
	// StatsEvery 是统计各队列积压（yanshi_queue_ready、yanshi_queue_oldest_wait_seconds）的间隔，默认 15 秒。
	// 统计可能扫描整个队列，因此只由 Janitor 所在的少数进程做。
	StatsEvery time.Duration
	// BeforeStage 是测试钩子：每个清理阶段开始前调用，模拟测试在此注入崩溃。
	BeforeStage func(ctx context.Context, stage string)

	// 按 ID 前进，长期有效的定时不能把后面的陈旧索引永久挡住。
	scheduleCursors map[string]string
	lease           *workqueue.Lease
	renewed         time.Time
}

func (j *Janitor) init() {
	if j.LeaseTTL == 0 {
		j.LeaseTTL = 30 * time.Second
	}
	if j.IdleWait == 0 {
		j.IdleWait = time.Second
	}
	if j.SweepEvery == 0 {
		j.SweepEvery = time.Minute
	}
	if j.PromoteBudget <= 0 {
		j.PromoteBudget = j.SweepEvery / 2
	}
	if j.StatsEvery == 0 {
		j.StatsEvery = 15 * time.Second
	}
	if j.Logger == nil {
		j.Logger = slog.New(slog.DiscardHandler)
	}
}

// Run 持续执行 Step，并周期性执行 Sweep，直到 ctx 结束。
func (j *Janitor) Run(ctx context.Context) {
	j.init()
	defer j.release(ctx)
	var lastSweep, lastStats time.Time
	for ctx.Err() == nil {
		if now := j.Clock.Now(); now.Sub(lastStats) >= j.StatsEvery {
			lastStats = now
			j.sampleDepths(ctx)
		}
		did, err := j.Step(ctx)
		if err != nil && ctx.Err() == nil {
			j.Logger.Warn("janitor step failed", "janitor", j.ID, "err_code", tracing.ErrorCode(err))
		}
		if now := j.Clock.Now(); now.Sub(lastSweep) >= j.SweepEvery {
			lastSweep = now
			if err := j.Sweep(ctx); err != nil && ctx.Err() == nil {
				j.Logger.Warn("janitor sweep failed", "err_code", tracing.ErrorCode(err))
			}
		}
		if !did || err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(j.IdleWait):
			}
		}
	}
}

// 固定扫描顺序，避免共享的到期迁移预算受 map 遍历顺序影响。
type namedQueue struct {
	name  string
	queue workqueue.Queue
}

func (j *Janitor) queues() [3]namedQueue {
	return [3]namedQueue{{"sessions", j.WorkQueue}, {"sandboxes", j.Workspaces.Queue}, {"janitor", j.Queue}}
}

// sampleDepths 统计 Session、沙箱与清理队列的积压，写入指标。
func (j *Janitor) sampleDepths(ctx context.Context) {
	if j.Outbox != nil {
		emit := func(label string, st outbox.Stats) {
			metrics.OutboxWatermarkLag.WithLabelValues(label).Set(float64(st.WatermarkLag))
			metrics.OutboxOldestTransaction.WithLabelValues(label).Set(st.OldestTransaction.Seconds())
			metrics.OutboxRows.WithLabelValues(label).Set(float64(st.Rows))
			metrics.OutboxBytes.WithLabelValues(label).Set(float64(st.Bytes))
		}
		if ss, ok := j.Outbox.(interface {
			ShardStats(context.Context) (map[int]outbox.Stats, error)
		}); ok {
			byShard, err := ss.ShardStats(ctx)
			for _, shardID := range slices.Sorted(maps.Keys(byShard)) {
				emit(strconv.Itoa(shardID), byShard[shardID])
			}
			if err != nil {
				j.Logger.Warn("outbox stats unavailable")
			}
		} else if st, err := j.Outbox.Stats(ctx); err == nil {
			emit("0", st)
		} else {
			j.Logger.Warn("outbox stats unavailable")
		}
	}
	metrics.QueueReady.Reset()
	metrics.QueueOldestWait.Reset()
	for _, item := range j.queues() {
		name, q := item.name, item.queue
		st, ok := q.(workqueue.Stats)
		if !ok {
			continue
		}
		depths, err := st.Depths(ctx)
		if err != nil {
			j.Logger.Warn("queue depth sampling failed", "queue", name, "err_code", tracing.ErrorCode(err))
			continue
		}
		for _, d := range depths {
			metrics.QueueReady.WithLabelValues(name, d.Class.BusinessLine, d.Class.Priority.String()).Set(float64(d.Ready))
			metrics.QueueOldestWait.WithLabelValues(name, d.Class.BusinessLine, d.Class.Priority.String()).Set(d.OldestWait.Seconds())
		}
	}
}

// release 在停机时归还持有的租约，使其他 Janitor 立即接手。清理是可重复的，接手者从头再做一遍。
func (j *Janitor) release(ctx context.Context) {
	if j.lease == nil || j.Queue == nil {
		j.lease = nil
		return
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := j.Queue.Release(rctx, j.lease, false); err != nil && !errors.Is(err, workqueue.ErrLeaseLost) {
		j.Logger.Warn("janitor release failed", "janitor", j.ID, "err_code", tracing.ErrorCode(err))
	}
	j.lease = nil
}

// Step 认领并处理一个 Session；返回 false 表示无事可做。处理失败时保留租约，下一步重试。
func (j *Janitor) Step(ctx context.Context) (bool, error) {
	j.init()
	if j.Queue == nil {
		return false, nil
	}
	if j.lease == nil {
		l, err := j.Queue.Claim(ctx, j.ID, j.LeaseTTL, workqueue.Pool{})
		if errors.Is(err, workqueue.ErrEmpty) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		j.lease = l
		if j.Clock != nil {
			j.renewed = j.Clock.Now()
		}
	} else if err := j.renewLease(ctx); err != nil {
		if errors.Is(err, workqueue.ErrLeaseLost) {
			j.lease, j.renewed = nil, time.Time{}
			return true, nil
		}
		return false, err
	}
	if err := j.process(ctx, j.lease.SessionID); err != nil {
		return true, err
	}
	err := j.Queue.Release(ctx, j.lease, true)
	j.lease, j.renewed = nil, time.Time{}
	if errors.Is(err, workqueue.ErrLeaseLost) {
		err = nil
	}
	return true, err
}

func (j *Janitor) renewLease(ctx context.Context) error {
	if j.lease == nil || j.Clock == nil || j.Queue == nil {
		return nil
	}
	now := j.Clock.Now()
	if now.Sub(j.renewed) < j.LeaseTTL/3 {
		return nil
	}
	if err := j.Queue.Renew(ctx, j.lease, j.LeaseTTL); err != nil {
		if errors.Is(err, workqueue.ErrLeaseLost) {
			j.lease, j.renewed = nil, time.Time{}
		}
		return err
	}
	j.renewed = now
	return nil
}

func (j *Janitor) stage(ctx context.Context, name string) error {
	if j.BeforeStage != nil {
		j.BeforeStage(ctx, name)
	}
	return ctx.Err()
}

func (j *Janitor) process(ctx context.Context, sid string) error {
	deleted, err := lifecycle.Deleted(ctx, j.Deletions, sid)
	if err != nil {
		return err
	}
	st, err := j.Store.Load(ctx, sid)
	if err != nil {
		return err
	}
	switch {
	case deleted:
		t, err := j.Deletions.Get(ctx, sid)
		if err != nil {
			return err
		}
		return j.delete(ctx, sid, st, t.Reason)
	case st.Closed != nil:
		// 关闭：销毁沙箱工作区，其余数据保留至删除。
		if err := j.stage(ctx, "close"); err != nil {
			return err
		}
		return j.Workspaces.DeleteSession(ctx, sid)
	}
	return nil
}

// delete 清除 Session 的数据；retention 与 erasure 保留登记为 KeepOnRetention 的既有 Memory。
func (j *Janitor) delete(ctx context.Context, sid string, st *session.State, reason string) error {
	if j.Artifacts != nil {
		if err := j.Artifacts.BlockSession(ctx, sid); err != nil {
			return err
		}
	}
	endUser := st.Created.GetEndUser()
	// 日志可能已在上次清扫中删除；删除记录不保留 EndUser，只能从尚存的真实索引行恢复。
	if endUser == "" && j.Index != nil {
		entry, err := j.Index.LookupSession(ctx, sid)
		if err != nil && !errors.Is(err, lifecycle.ErrNotFound) {
			return err
		}
		if err == nil {
			endUser = entry.EndUser
		}
	}
	// 1. 墓碑已禁止追加。撤销租约使在途 Worker 无法续租，后续两遍清扫仍会撤回迟到的唤醒。
	if err := j.stage(ctx, "interrupt"); err != nil {
		return err
	}
	if err := j.renewLease(ctx); err != nil {
		return err
	}
	if j.WorkQueue != nil {
		if err := j.WorkQueue.Remove(ctx, sid); err != nil {
			return err
		}
	}
	// 2. 请求曾执行过调用的设备清除本地记录（设备离线时上线后送达）。
	if err := j.stage(ctx, "forget"); err != nil {
		return err
	}
	if err := j.renewLease(ctx); err != nil {
		return err
	}
	if err := j.forgetOnDevices(ctx, sid, st); err != nil {
		return err
	}
	// 2'. 委托派生的子 Session 一并删除：它们各自由 Janitor 清理，子的子同样级联。
	if err := j.stage(ctx, "children"); err != nil {
		return err
	}
	if err := j.renewLease(ctx); err != nil {
		return err
	}
	if err := j.deleteChildren(ctx, sid, st, reason); err != nil {
		return err
	}
	// 3～5. 撤回待投递调用、移出队列、销毁沙箱、删除工件。
	if err := j.stage(ctx, "withdraw"); err != nil {
		return err
	}
	if err := j.renewLease(ctx); err != nil {
		return err
	}
	if err := j.sweep(ctx, sid, reason, endUser); err != nil {
		return err
	}
	// 6. 删除日志与快照；索引保留到第二遍清扫结束，供 Inbox 取得真实 EndUser。
	if err := j.stage(ctx, "log"); err != nil {
		return err
	}
	if err := j.renewLease(ctx); err != nil {
		return err
	}
	if err := j.Store.Log.Delete(ctx, sid); err != nil {
		return err
	}
	if j.Store.Snapshots != nil {
		if err := j.Store.Snapshots.Delete(ctx, sid); err != nil {
			return err
		}
	}
	// 7. 再扫一遍：清除"先写、后查"窗口中漏进来的写入。
	if err := j.stage(ctx, "sweep"); err != nil {
		return err
	}
	if err := j.renewLease(ctx); err != nil {
		return err
	}
	if err := j.sweep(ctx, sid, reason, endUser); err != nil {
		return err
	}
	// 保留归属到两遍清扫结束；此后崩溃重试由 Inbox 的离线逐 EndUser 路径恢复。
	if endUser != "" && j.Index != nil {
		if err := j.Index.Delete(ctx, endUser, sid); err != nil {
			return err
		}
	}
	if j.Deletions != nil {
		if err := j.Deletions.Complete(ctx, sid, j.Clock.Now()); err != nil {
			return err
		}
	}
	j.Logger.Info("session deleted")
	return nil
}

// forgetOnDevices 请求曾执行过该 Session 调用的设备清除本地记录。
func (j *Janitor) forgetOnDevices(ctx context.Context, sid string, st *session.State) error {
	if j.Nodes == nil || j.Inbox == nil {
		return nil
	}
	seen := map[string]bool{}
	var nodes []string
	err := session.ScanLog(ctx, j.Store.Log, sid, func(e *v2.Event) bool {
		if d := e.GetEffectDispatched(); d != nil && d.GetAdapterId() == effect.NodeAdapterID {
			if id := d.GetRecipient(); id != "" && !sandbox.IsNode(id) && !delegation.IsNode(id) && id != capname.UserNodeID && !seen[id] {
				seen[id] = true
				nodes = append(nodes, id)
			}
		}
		return e.GetSeq() < st.Seq
	})
	if err != nil {
		return err
	}
	endUser, businessLine := st.Created.GetEndUser(), st.Created.GetBusinessLine()
	for _, id := range nodes {
		info, err := j.Nodes.Get(ctx, endUser, id)
		if errors.Is(err, node.ErrNotFound) {
			continue // Node 已随 EndUser 注销而删除
		} else if err != nil {
			return err
		}
		if info.Scope.BusinessLine != businessLine {
			continue // 删除后同名 Node 已在另一业务线登记，不向新 Scope 投递旧调用。
		}
		item := ForgetItem(sid)
		if err := j.Inbox.PutItem(ctx, endUser, id, item); err != nil {
			return err
		}
		// 注销和跨业务线复用都可能发生在读取登记与投递之间。
		info, err = j.Nodes.Get(ctx, endUser, id)
		missing := errors.Is(err, node.ErrNotFound)
		if missing || (err == nil && info.Scope.BusinessLine != businessLine) {
			err = j.withdrawForget(context.WithoutCancel(ctx), endUser, id, item.GetForgetSession(), missing)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// 设备可能已重新登记。只撤回原清除请求，不能按同名 ID 误删新设备的受控调用。
func (j *Janitor) withdrawForget(ctx context.Context, endUser, id string, fs *v2.ForgetSession, missing bool) error {
	items, _, err := j.Inbox.PendingItems(ctx, endUser, id)
	if err != nil {
		return err
	}
	for _, item := range items {
		callID, _, _ := node.InboxItemMeta(item)
		if callID == fs.GetCallId() && !proto.Equal(item.GetForgetSession(), fs) {
			return nil
		}
	}
	if missing {
		return j.Inbox.RemoveAndDropEmptyVersion(ctx, endUser, id, fs.GetCallId())
	}
	return j.Inbox.Remove(ctx, endUser, id, fs.GetCallId())
}

// deleteChildren 删除委托派生的子 Session：子 Session ID 记在父日志的 EffectDispatched 中（委托目标）。
func (j *Janitor) deleteChildren(ctx context.Context, sid string, st *session.State, reason string) error {
	var children []string
	endUser := st.Created.GetEndUser()
	err := session.ScanLog(ctx, j.Store.Log, sid, func(e *v2.Event) bool {
		if d := e.GetEffectDispatched(); d != nil && d.GetAdapterId() == effect.ChildExecutionAdapterID {
			var child string
			if id := d.GetRecipient(); delegation.IsNode(id) {
				child = delegation.ChildSession(id)
			} else if cid, err := delegation.ChildSessionID(sid, d.GetEffectId(), endUser); err == nil {
				child = cid
			}
			if child != "" && !slices.Contains(children, child) {
				children = append(children, child)
			}
		}
		return e.GetSeq() < st.Seq
	})
	if err != nil {
		return err
	}
	childReason := "parent_deleted"
	if lifecycle.KeepsMemory(reason) {
		childReason = reason
	}
	for _, child := range children {
		if err := j.Service.Delete(ctx, child, childReason, ""); err != nil && !errors.Is(err, service.ErrNotFound) {
			return err
		}
	}
	return nil
}

// ForgetItem 是请求设备清除某 Session 本地记录的收件箱条目。它本身不属于任何 Session，
// 因此不会随 Session 的清理被撤回。
func ForgetItem(sessionID string) *v2.InboxItem {
	return &v2.InboxItem{Item: &v2.InboxItem_ForgetSession{ForgetSession: &v2.ForgetSession{
		CallId: "forget_" + sessionID, SessionId: sessionID,
	}}}
}

// sweep 按登记顺序清除除日志与索引之外的全部数据；幂等，可重复执行。retention 与 erasure 都跳过 KeepOnRetention 的数据。
func (j *Janitor) sweep(ctx context.Context, sid, reason, endUser string) error {
	for _, h := range j.Data {
		if h.KeepOnRetention && lifecycle.KeepsMemory(reason) {
			continue
		}
		var err error
		if endUser != "" && h.DeleteSessionForEndUser != nil {
			err = h.DeleteSessionForEndUser(ctx, endUser, sid)
		} else {
			err = h.DeleteSession(ctx, sid)
		}
		if err != nil {
			return fmt.Errorf("delete %s: %w", h.Name, err)
		}
	}
	return nil
}
