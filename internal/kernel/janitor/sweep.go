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
		if n, err := bm.MaintainBatch(ctx, j.Clock.Now, outboxMaintainBatch); err != nil || n < outboxMaintainBatch {
			return err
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

func (j *Janitor) archiveCutoff(ctx context.Context, now time.Time, age, extraLag time.Duration) (time.Time, bool) {
	cutoff := now.Add(-age - extraLag)
	if j.OutboxSafety != nil {
		oldest, err := j.OutboxSafety(ctx)
		if err != nil {
			j.Logger.Warn("archive skipped: outbox safety unavailable", "err_code", tracing.ErrorCode(err))
			return time.Time{}, false
		}
		if oldest > 0 {
			safe := now.Add(-oldest - time.Second)
			if safe.Before(cutoff) {
				cutoff = safe
			}
		}
	}
	return cutoff, true
}

func (j *Janitor) recordArchiveOutcome(trigger, result string, start time.Time, prevSeq uint64, manifest storage.ArchiveManifest, compacted bool) {
	metrics.ArchiveCompactionsTotal.WithLabelValues(trigger, result).Inc()
	if !compacted {
		return
	}
	metrics.ArchiveCompactionDuration.WithLabelValues().Observe(time.Since(start).Seconds())
	if manifest.ArchivedThroughSeq > prevSeq {
		metrics.ArchiveCompactedEventsTotal.WithLabelValues().Add(float64(manifest.ArchivedThroughSeq - prevSeq))
	}
	var compactedBytes int64
	for _, seg := range manifest.Segments {
		if seg.ToSeq > prevSeq && seg.SizeBytes > 0 {
			compactedBytes += seg.SizeBytes
		}
	}
	if compactedBytes > 0 {
		metrics.ArchiveCompactedBytesTotal.WithLabelValues().Add(float64(compactedBytes))
	}
}

func (j *Janitor) compactArchiveSession(ctx context.Context, trigger, sid string, prevSeq, throughSeq uint64, start time.Time) {
	manifest, ok, err := j.Store.ArchiveSession(ctx, sid, throughSeq)
	if err != nil {
		partial := ok && manifest.ArchivedThroughSeq > prevSeq
		if errors.Is(err, session.ErrArchiveTooLarge) || errors.Is(err, session.ErrGone) || errors.Is(err, eventlog.ErrConflict) || errors.Is(err, storage.ErrNotReady) {
			j.recordArchiveOutcome(trigger, "skipped", start, prevSeq, manifest, partial)
			return
		}
		j.Logger.Warn("archive compaction failed", "trigger", trigger, "err_code", tracing.ErrorCode(err))
		j.recordArchiveOutcome(trigger, "error", start, prevSeq, manifest, partial)
		return
	}
	if !ok {
		j.recordArchiveOutcome(trigger, "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
		return
	}
	j.recordArchiveOutcome(trigger, "compacted", start, prevSeq, manifest, true)
}

func (j *Janitor) sweepArchive(ctx context.Context, trigger string, cursors map[string]string, key string, cutoff time.Time, scan func(context.Context, string, time.Time) ([]string, error), fastSkip func(string, storage.ArchiveManifest, bool) bool, plan func(*session.State, storage.ArchiveManifest, uint64) uint64) {
	ids, err := scan(ctx, cursors[key], cutoff)
	if err != nil {
		j.Logger.Warn("archive scan failed", "trigger", trigger, "err_code", tracing.ErrorCode(err))
		return
	}
	if len(ids) == archiveSweepBatch {
		cursors[key] = ids[len(ids)-1]
	} else {
		cursors[key] = ""
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		prev, hasPrev, err := j.Store.Archives.GetManifest(ctx, id)
		if err != nil {
			j.recordArchiveOutcome(trigger, "error", start, 0, storage.ArchiveManifest{}, false)
			continue
		}
		prevSeq := prev.ArchivedThroughSeq
		if fastSkip != nil && fastSkip(id, prev, hasPrev) {
			j.recordArchiveOutcome(trigger, "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
			continue
		}
		st, err := j.Store.Load(ctx, id)
		if err != nil {
			res := "error"
			if errors.Is(err, service.ErrNotFound) || errors.Is(err, session.ErrGone) {
				res = "skipped"
			}
			j.recordArchiveOutcome(trigger, res, start, prevSeq, storage.ArchiveManifest{}, false)
			continue
		}
		throughSeq := plan(st, prev, prevSeq)
		if throughSeq == 0 {
			j.recordArchiveOutcome(trigger, "skipped", start, prevSeq, storage.ArchiveManifest{}, false)
			continue
		}
		j.compactArchiveSession(ctx, trigger, id, prevSeq, throughSeq, start)
	}
}

func (j *Janitor) sweepArchiveClosed(ctx context.Context, bl string, r lifecycle.RetentionRule, now time.Time, key string) {
	if j.archiveClosedCursors == nil {
		j.archiveClosedCursors = map[string]string{}
	}
	cutoff, ok := j.archiveCutoff(ctx, now, r.ArchiveAfterClose, 0)
	if !ok {
		return
	}
	j.sweepArchive(ctx, "closed", j.archiveClosedCursors, key, cutoff,
		func(ctx context.Context, afterID string, c time.Time) ([]string, error) {
			return j.Index.ClosedBefore(ctx, bl, r.Targets, c, afterID, archiveSweepBatch)
		},
		func(id string, prev storage.ArchiveManifest, hasPrev bool) bool {
			return hasPrev && prev.ArchivedThroughSeq > 0 && eventlog.CheckHead(ctx, j.Store.Log, id, prev.ArchivedThroughSeq) == nil
		},
		func(st *session.State, prev storage.ArchiveManifest, prevSeq uint64) uint64 {
			if st.Closed != nil && st.Seq > 0 {
				if t := min(st.Seq, prev.SafeThroughSeq); t > prevSeq {
					return t
				}
			}
			return 0
		})
}

func (j *Janitor) sweepArchiveIdle(ctx context.Context, bl string, r lifecycle.RetentionRule, now time.Time, key string) {
	if j.archiveIdleCursors == nil {
		j.archiveIdleCursors = map[string]string{}
	}
	hotTail := uint64(lifecycle.DefaultArchiveHotTail)
	if r.ArchiveHotTail > 0 {
		hotTail = uint64(r.ArchiveHotTail)
	}
	cutoff, ok := j.archiveCutoff(ctx, now, r.ArchiveAfterIdle, lifecycle.TouchEvery)
	if !ok {
		return
	}
	j.sweepArchive(ctx, "idle", j.archiveIdleCursors, key, cutoff,
		func(ctx context.Context, afterID string, c time.Time) ([]string, error) {
			return j.Index.IdleBefore(ctx, bl, r.Targets, c, afterID, archiveSweepBatch)
		},
		nil,
		func(st *session.State, prev storage.ArchiveManifest, prevSeq uint64) uint64 {
			if st.Closed != nil || st.Seq <= hotTail {
				return 0
			}
			throughSeq := min(st.Seq-hotTail, prev.SafeThroughSeq)
			for _, ex := range st.Executions.All {
				if ex != nil && ex.Active {
					if ex.ConsumedSeq == 0 {
						return 0
					}
					throughSeq = min(throughSeq, ex.ConsumedSeq)
				}
			}
			if throughSeq < prevSeq+lifecycle.DefaultArchiveMinDelta {
				return 0
			}
			return throughSeq
		})
}

func (j *Janitor) deleteRetentionSessions(ctx context.Context, ids []string) error {
	for _, id := range ids {
		if err := j.Service.Delete(ctx, id, lifecycle.ReasonRetention, ""); err != nil && !errors.Is(err, service.ErrNotFound) {
			return err
		}
	}
	return nil
}

func (j *Janitor) loadAndSyncSchedule(ctx context.Context, id string) (*session.State, bool, error) {
	st, err := j.Service.Load(ctx, id)
	if errors.Is(err, service.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return st, true, j.Service.SyncScheduleIndex(ctx, st)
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
	for _, item := range j.queues() {
		d, ok := item.queue.(workqueue.Deferrer)
		if !ok {
			continue
		}
		for now := j.Clock.Now(); now.Before(deadline); now = j.Clock.Now() {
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
	now := j.Clock.Now()
	if err := j.sweepEndUsers(ctx, now); err != nil {
		return err
	}
	if j.Index != nil {
		due, err := j.Index.DueBefore(ctx, "", now, "", 100)
		if err != nil {
			return err
		}
		if err := j.deleteRetentionSessions(ctx, due); err != nil {
			return err
		}
		retentions := j.Retention
		if j.RetentionLookup != nil {
			retentions = j.RetentionLookup()
		}
		activeClosedKeys, activeIdleKeys := make(map[string]bool), make(map[string]bool)
		canArchive := j.Store != nil && j.Store.Archives != nil && j.Store.Blobs != nil
		for bl, retention := range retentions {
			if err := j.reconcileSchedules(ctx, bl); err != nil {
				return err
			}
			// 第一遍：先执行 CloseAfterIdle 与 DeleteAfterClose，避免无谓归档即将删除的会话。
			for _, r := range retention.Rules() {
				if r.CloseAfterIdle > 0 {
					ids, err := j.Index.IdleBefore(ctx, bl, r.Targets, now.Add(-r.CloseAfterIdle-lifecycle.TouchEvery), "", 100)
					if err != nil {
						return err
					}
					for _, id := range ids {
						st, ok, err := j.loadAndSyncSchedule(ctx, id)
						if err != nil {
							return err
						}
						if !ok {
							continue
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
					ids, err := j.Index.ClosedBefore(ctx, bl, r.Targets, now.Add(-r.DeleteAfterClose), "", 100)
					if err != nil {
						return err
					}
					if err := j.deleteRetentionSessions(ctx, ids); err != nil {
						return err
					}
				}
			}
			// 第二遍：策略驱动的自动封存冷归档。单会话故障按会话隔离，不阻塞删除与对象对账。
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
		pending, err := j.Deletions.Pending(ctx, "", 100)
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
		_, err := j.Store.ReconcileArchiveObjects(ctx, 100)
		return err
	}
	return nil
}

// reconcileSchedules 修复取消或耗尽写日志后、更新索引前崩溃留下的非零值。
func (j *Janitor) reconcileSchedules(ctx context.Context, businessLine string) error {
	if j.scheduleCursors == nil {
		j.scheduleCursors = map[string]string{}
	}
	ids, err := j.Index.ScheduledAfter(ctx, businessLine, j.scheduleCursors[businessLine], 100)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, _, err := j.loadAndSyncSchedule(ctx, id); err != nil {
			return err
		}
	}
	j.scheduleCursors[businessLine] = ""
	if len(ids) == 100 {
		j.scheduleCursors[businessLine] = ids[len(ids)-1]
	}
	return nil
}
