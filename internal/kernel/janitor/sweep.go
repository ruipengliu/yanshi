package janitor

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const (
	outboxMaintainBatch = 1000
	maxOutboxBatches    = 16
	archiveSweepBatch   = 100
)

type batchMaintainer interface {
	MaintainBatch(ctx context.Context, now func() time.Time, batch int) (int, error)
}

func (j *Janitor) maintainOutbox(ctx context.Context) error {
	bm, ok := j.Outbox.(batchMaintainer)
	if !ok {
		return j.Outbox.Maintain(ctx, j.Clock.Now, outboxMaintainBatch)
	}
	for range maxOutboxBatches {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := bm.MaintainBatch(ctx, j.Clock.Now, outboxMaintainBatch)
		if err != nil {
			return err
		}
		if n < outboxMaintainBatch {
			return nil
		}
	}
	return nil
}

func archiveRuleKey(bl string, filter lifecycle.TargetFilter) string {
	if filter.Only != "" {
		return bl + "\x00only:" + filter.Only
	}
	return bl + "\x00default:" + strings.Join(filter.Except, ",")
}

func pruneCursorMap(m map[string]string, active map[string]bool) {
	for k := range m {
		if !active[k] {
			delete(m, k)
		}
	}
}

func (j *Janitor) archiveCutoff(ctx context.Context, now time.Time, age, extraLag time.Duration) time.Time {
	cutoff := now.Add(-age - extraLag)
	if j.OutboxSafety != nil {
		if oldest, err := j.OutboxSafety(ctx); err == nil && oldest > 0 {
			safe := now.Add(-oldest - time.Second)
			if safe.Before(cutoff) {
				cutoff = safe
			}
		}
	}
	return cutoff
}

func (j *Janitor) recordArchiveOutcome(trigger, result string, start time.Time, prevSeq uint64, manifest storage.ArchiveManifest, compacted bool) {
	metrics.ArchiveCompactionsTotal.WithLabelValues(trigger, result).Inc()
	if compacted {
		metrics.ArchiveCompactionDuration.WithLabelValues().Observe(time.Since(start).Seconds())
		if manifest.ArchivedThroughSeq > prevSeq {
			metrics.ArchiveCompactedEventsTotal.WithLabelValues().Add(float64(manifest.ArchivedThroughSeq - prevSeq))
		}
		if manifest.SizeBytes > 0 {
			metrics.ArchiveCompactedBytesTotal.WithLabelValues().Add(float64(manifest.SizeBytes))
		}
	}
}

func (j *Janitor) compactArchiveSession(ctx context.Context, trigger, sid string, prevSeq, throughSeq uint64, start time.Time) {
	manifest, ok, err := j.Store.ArchiveSession(ctx, sid, throughSeq)
	if err != nil {
		if errors.Is(err, session.ErrArchiveTooLarge) || errors.Is(err, session.ErrGone) || errors.Is(err, eventlog.ErrConflict) {
			j.recordArchiveOutcome(trigger, "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
			return
		}
		j.Logger.Warn("archive compaction failed", "trigger", trigger, "err_code", tracing.ErrorCode(err))
		j.recordArchiveOutcome(trigger, "error", start, prevSeq, storage.ArchiveManifest{}, false)
		return
	}
	if !ok {
		j.recordArchiveOutcome(trigger, "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
		return
	}
	j.recordArchiveOutcome(trigger, "compacted", start, prevSeq, manifest, true)
}

func (j *Janitor) sweepArchiveClosed(ctx context.Context, bl string, r lifecycle.RetentionRule, now time.Time, key string) {
	if j.archiveClosedCursors == nil {
		j.archiveClosedCursors = map[string]string{}
	}
	cutoff := j.archiveCutoff(ctx, now, r.ArchiveAfterClose, 0)
	cur := j.archiveClosedCursors[key]
	ids, err := j.Index.ClosedBefore(storage.WithScanAfter(ctx, cur), bl, r.Targets, cutoff, archiveSweepBatch)
	if err != nil {
		j.Logger.Warn("archive closed scan failed", "err_code", tracing.ErrorCode(err))
		return
	}
	if len(ids) == archiveSweepBatch {
		j.archiveClosedCursors[key] = ids[len(ids)-1]
	} else {
		j.archiveClosedCursors[key] = ""
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		prev, hasPrev, err := j.Store.Archives.GetManifest(ctx, id)
		if err != nil {
			j.recordArchiveOutcome("closed", "error", start, 0, storage.ArchiveManifest{}, false)
			continue
		}
		var prevSeq uint64
		if hasPrev {
			prevSeq = prev.ArchivedThroughSeq
		}
		// 快速跳过已完成全量冷归档的已关闭会话，避免水合冷段。
		if hasPrev && prev.ArchivedThroughSeq > 0 {
			if err := eventlog.CheckHead(ctx, j.Store.Log, id, prev.ArchivedThroughSeq); err == nil {
				j.recordArchiveOutcome("closed", "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
				continue
			}
		}
		st, err := j.Store.Load(ctx, id)
		if err != nil {
			if errors.Is(err, service.ErrNotFound) || errors.Is(err, session.ErrGone) {
				j.recordArchiveOutcome("closed", "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
				continue
			}
			j.recordArchiveOutcome("closed", "error", start, prevSeq, storage.ArchiveManifest{}, false)
			continue
		}
		if st.Closed == nil || st.Seq == 0 || (hasPrev && prev.ArchivedThroughSeq >= st.Seq) {
			j.recordArchiveOutcome("closed", "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
			continue
		}
		j.compactArchiveSession(ctx, "closed", id, prevSeq, st.Seq, start)
	}
}

func (j *Janitor) sweepArchiveIdle(ctx context.Context, bl string, r lifecycle.RetentionRule, now time.Time, key string) {
	if j.archiveIdleCursors == nil {
		j.archiveIdleCursors = map[string]string{}
	}
	hotTail := r.ArchiveHotTail
	if hotTail <= 0 {
		hotTail = lifecycle.DefaultArchiveHotTail
	}
	cutoff := j.archiveCutoff(ctx, now, r.ArchiveAfterIdle, lifecycle.TouchEvery)
	cur := j.archiveIdleCursors[key]
	ids, err := j.Index.IdleBefore(storage.WithScanAfter(ctx, cur), bl, r.Targets, cutoff, archiveSweepBatch)
	if err != nil {
		j.Logger.Warn("archive idle scan failed", "err_code", tracing.ErrorCode(err))
		return
	}
	if len(ids) == archiveSweepBatch {
		j.archiveIdleCursors[key] = ids[len(ids)-1]
	} else {
		j.archiveIdleCursors[key] = ""
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		prev, hasPrev, err := j.Store.Archives.GetManifest(ctx, id)
		if err != nil {
			j.recordArchiveOutcome("idle", "error", start, 0, storage.ArchiveManifest{}, false)
			continue
		}
		var prevSeq uint64
		if hasPrev {
			prevSeq = prev.ArchivedThroughSeq
		}
		st, err := j.Store.Load(ctx, id)
		if err != nil {
			if errors.Is(err, service.ErrNotFound) || errors.Is(err, session.ErrGone) {
				j.recordArchiveOutcome("idle", "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
				continue
			}
			j.recordArchiveOutcome("idle", "error", start, prevSeq, storage.ArchiveManifest{}, false)
			continue
		}
		if st.Closed != nil || st.Seq <= uint64(hotTail) {
			j.recordArchiveOutcome("idle", "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
			continue
		}
		throughSeq := st.Seq - uint64(hotTail)
		skip := false
		for _, ex := range st.Executions.All {
			if ex == nil || !ex.Active {
				continue
			}
			if ex.ConsumedSeq == 0 {
				skip = true
				break
			}
			if ex.ConsumedSeq < throughSeq {
				throughSeq = ex.ConsumedSeq
			}
		}
		if skip || throughSeq < prevSeq+lifecycle.DefaultArchiveMinDelta {
			j.recordArchiveOutcome("idle", "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
			continue
		}
		j.compactArchiveSession(ctx, "idle", id, prevSeq, throughSeq, start)
	}
}

// Sweep 执行保留策略（自动关闭、删除与冷归档压缩）、Outbox 维护、队列到期推进，以及重新入队未完成的删除。
func (j *Janitor) Sweep(ctx context.Context) error {
	j.init()

	if j.Outbox != nil {
		if err := j.stage(ctx, "outbox"); err != nil {
			return err
		}
		if err := j.maintainOutbox(ctx); err != nil {
			return err
		}
	}
	deadline := j.Clock.Now().Add(j.PromoteBudget)
	// 默认 Horizon 一小时覆盖多轮一分钟的 Sweep；停摆超过它会晚到，不能提前执行。
	for _, item := range j.queues() {
		if d, ok := item.queue.(workqueue.Deferrer); ok {
			for {
				now := j.Clock.Now()
				if !now.Before(deadline) {
					break
				}
				n, err := d.Promote(ctx, now.Add(d.Horizon()), 1000)
				metrics.QueuePromoted.WithLabelValues().Add(float64(n))
				if err != nil {
					return err
				}
				if n < 1000 {
					break
				}
			}
		}
	}
	now := j.Clock.Now()
	if err := j.sweepEndUsers(ctx, now); err != nil {
		return err
	}
	// 绝对期限独立于 Retention 配置：未配置保留策略的业务线也必须清理。
	if j.Index != nil {
		due, err := j.Index.DueBefore(ctx, "", now, 100)
		if err != nil {
			return err
		}
		for _, id := range due {
			if err := j.Service.Delete(ctx, id, lifecycle.ReasonRetention, ""); err != nil && !errors.Is(err, service.ErrNotFound) {
				return err
			}
		}
		retentions := j.Retention
		if j.RetentionLookup != nil {
			retentions = j.RetentionLookup()
		}
		activeClosedKeys := make(map[string]bool)
		activeIdleKeys := make(map[string]bool)
		canArchive := j.Store != nil && j.Store.Archives != nil && j.Store.Blobs != nil
		for bl, retention := range retentions {
			if err := j.reconcileSchedules(ctx, bl); err != nil {
				return err
			}
			// 第一遍：先执行 CloseAfterIdle 与 DeleteAfterClose，避免无谓归档即将删除的会话。
			for _, r := range retention.Rules() {
				if r.CloseAfterIdle > 0 {
					ids, err := j.Index.IdleBefore(ctx, bl, r.Targets, now.Add(-r.CloseAfterIdle-lifecycle.TouchEvery), 100)
					if err != nil {
						return err
					}
					for _, id := range ids {
						st, err := j.Service.Load(ctx, id)
						if errors.Is(err, service.ErrNotFound) {
							continue
						}
						if err != nil {
							return err
						}
						if err := j.Service.SyncScheduleIndex(ctx, st); err != nil {
							return err
						}
						if _, active := st.NextScheduleDue(); active {
							continue
						}
						if err := j.Service.Close(ctx, id, "retention", "idle"); err != nil && !errors.Is(err, service.ErrNotFound) {
							return err
						}
					}
				}
				if r.DeleteAfterClose > 0 {
					ids, err := j.Index.ClosedBefore(ctx, bl, r.Targets, now.Add(-r.DeleteAfterClose), 100)
					if err != nil {
						return err
					}
					for _, id := range ids {
						if err := j.Service.Delete(ctx, id, lifecycle.ReasonRetention, ""); err != nil && !errors.Is(err, service.ErrNotFound) {
							return err
						}
					}
				}
			}
			// 第二遍：策略驱动的自动封存冷归档。单会话故障与超限按会话隔离，不阻塞删除与对象对账。
			if canArchive {
				for _, r := range retention.Rules() {
					key := archiveRuleKey(bl, r.Targets)
					if r.ArchiveAfterClose > 0 {
						activeClosedKeys[key] = true
						j.sweepArchiveClosed(ctx, bl, r, now, key)
					}
					if r.ArchiveAfterIdle > 0 {
						activeIdleKeys[key] = true
						j.sweepArchiveIdle(ctx, bl, r, now, key)
					}
				}
			}
		}
		pruneCursorMap(j.archiveClosedCursors, activeClosedKeys)
		pruneCursorMap(j.archiveIdleCursors, activeIdleKeys)
	}
	if j.Deletions != nil && j.Queue != nil {
		pending, err := j.Deletions.Pending(ctx, 100)
		if err != nil {
			return err
		}
		for _, id := range pending {
			if err := j.Queue.Enqueue(ctx, id, workqueue.Class{Priority: workqueue.Background}); err != nil {
				return err
			}
		}
	}
	if j.Store != nil {
		if err := j.stage(ctx, "archive_reconcile"); err != nil {
			return err
		}
		if _, err := j.Store.ReconcileArchiveObjects(ctx, 100); err != nil {
			return err
		}
	}
	return nil
}

// reconcileSchedules 修复取消或耗尽写日志后、更新索引前崩溃留下的非零值。
// 每轮至多一页；游标走到底后回到开头，进程重启也可安全从头重扫。
func (j *Janitor) reconcileSchedules(ctx context.Context, businessLine string) error {
	if j.scheduleCursors == nil {
		j.scheduleCursors = map[string]string{}
	}
	ids, err := j.Index.ScheduledAfter(ctx, businessLine, j.scheduleCursors[businessLine], 100)
	if err != nil {
		return err
	}
	for _, id := range ids {
		st, err := j.Service.Load(ctx, id)
		if errors.Is(err, service.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if err := j.Service.SyncScheduleIndex(ctx, st); err != nil {
			return err
		}
	}
	if len(ids) == 100 {
		j.scheduleCursors[businessLine] = ids[len(ids)-1]
	} else {
		j.scheduleCursors[businessLine] = ""
	}
	return nil
}
