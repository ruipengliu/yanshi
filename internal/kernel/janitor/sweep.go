package janitor

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

const (
	outboxMaintainBatch = 1000
	maxOutboxBatches    = 16
)

type batchMaintainer interface {
	MaintainBatch(ctx context.Context, clk clock.Clock, batch int) (int, error)
}

func (j *Janitor) maintainOutbox(ctx context.Context) error {
	bm, ok := j.Outbox.(batchMaintainer)
	if !ok {
		return j.Outbox.Maintain(ctx, j.Clock, outboxMaintainBatch)
	}
	for range maxOutboxBatches {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := bm.MaintainBatch(ctx, j.Clock, outboxMaintainBatch)
		if err != nil {
			return err
		}
		if n < outboxMaintainBatch {
			return nil
		}
	}
	return nil
}

// Sweep 执行保留策略（自动关闭与删除），重新入队未完成的删除（写入删除记录后、入队前崩溃的情况），
// 并按保留期清理沙箱账本。
func (j *Janitor) Sweep(ctx context.Context) (result error) {
	j.init()
	if j.ReapModelStreams != nil {
		result = errors.Join(result, j.ReapModelStreams(ctx))
	}
	if j.Service != nil {
		if err := j.Service.RecoverCalls(ctx, j.Clock.Now()); err != nil {
			result = errors.Join(result, err)
		}
	}

	if j.Outbox != nil {
		if err := j.stage(ctx, "outbox"); err != nil {
			if !j.ContinueIndependent {
				return err
			}
			result = errors.Join(result, err)
		}
		if err := j.maintainOutbox(ctx); err != nil {
			if !j.ContinueIndependent {
				return err
			}
			result = errors.Join(result, err)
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
					if !j.ContinueIndependent {
						return err
					}
					result = errors.Join(result, err)
					break
				}
				if n < 1000 {
					break
				}
			}
		}
	}
	now := j.Clock.Now()
	if err := j.sweepEndUsers(ctx, now); err != nil {
		if !j.ContinueIndependent {
			return err
		}
		result = errors.Join(result, err)
	}
	// 绝对期限独立于 Retention 配置：未配置保留策略的业务线也必须清理。
	if j.Index != nil {
		due, err := j.Index.DueBefore(ctx, "", now, 100)
		if err != nil {
			if !j.ContinueIndependent {
				return err
			}
			result = errors.Join(result, err)
		}
		for _, id := range due {
			if err := j.Service.Delete(ctx, id, lifecycle.ReasonRetention, ""); err != nil && !errors.Is(err, service.ErrNotFound) {
				if !j.ContinueIndependent {
					return err
				}
				result = errors.Join(result, err)
			}
		}
		for bl, retention := range j.Retention {
			if err := j.reconcileSchedules(ctx, bl); err != nil {
				if !j.ContinueIndependent {
					return err
				}
				result = errors.Join(result, err)
			}
			// 按 Target 覆盖的规则各查各的 Session，业务线的值作用于其余 Target。
			for _, r := range retention.Rules() {
				if r.CloseAfterIdle > 0 {
					// 索引中的最后输入时间至多滞后 TouchEvery：多等这么久，不提前关闭。
					ids, err := j.Index.IdleBefore(ctx, bl, r.Agents, now.Add(-r.CloseAfterIdle-lifecycle.TouchEvery), 100)
					if err != nil {
						if !j.ContinueIndependent {
							return err
						}
						result = errors.Join(result, err)
					}
					for _, id := range ids {
						st, err := j.Service.Load(ctx, id)
						if errors.Is(err, service.ErrNotFound) {
							continue
						}
						if err != nil {
							if !j.ContinueIndependent {
								return err
							}
							result = errors.Join(result, err)
							continue
						}
						if err := j.Service.SyncScheduleIndex(ctx, st); err != nil {
							if !j.ContinueIndependent {
								return err
							}
							result = errors.Join(result, err)
							continue
						}
						if _, active := st.NextScheduleDue(); active {
							continue
						}
						if err := j.Service.Close(ctx, id, "retention", "idle"); err != nil && !errors.Is(err, service.ErrNotFound) {
							if !j.ContinueIndependent {
								return err
							}
							result = errors.Join(result, err)
						}
					}
				}
				if r.DeleteAfterClose > 0 {
					ids, err := j.Index.ClosedBefore(ctx, bl, r.Agents, now.Add(-r.DeleteAfterClose), 100)
					if err != nil {
						if !j.ContinueIndependent {
							return err
						}
						result = errors.Join(result, err)
					}
					for _, id := range ids {
						if err := j.Service.Delete(ctx, id, lifecycle.ReasonRetention, ""); err != nil && !errors.Is(err, service.ErrNotFound) {
							if !j.ContinueIndependent {
								return err
							}
							result = errors.Join(result, err)
						}
					}
				}
			}
		}
	}
	if j.Deletions != nil && j.Queue != nil {
		pending, err := j.Deletions.Pending(ctx, 100)
		if err != nil {
			if !j.ContinueIndependent {
				return err
			}
			result = errors.Join(result, err)
		}
		for _, id := range pending {
			if err := j.Queue.Enqueue(ctx, id, workqueue.Class{Priority: workqueue.Background}); err != nil {
				if !j.ContinueIndependent {
					return err
				}
				result = errors.Join(result, err)
			}
		}
	}
	if j.Presence != nil {
		if err := j.Presence.Prune(ctx, now); err != nil {
			if !j.ContinueIndependent {
				return err
			}
			result = errors.Join(result, err)
		}
	}
	if j.Usage != nil && j.UsageRetention > 0 {
		if err := j.Usage.Prune(ctx, now.Add(-j.UsageRetention)); err != nil {
			if !j.ContinueIndependent {
				return err
			}
			result = errors.Join(result, err)
		}
	}
	err := sandbox.PruneWithContext(ctx, j.Ledger, now.Add(-nodesdk.DefaultLedgerRetention))
	return errors.Join(result, err)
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
			if j.ContinueIndependent {
				continue
			}
			return err
		}
		if err := j.Service.SyncScheduleIndex(ctx, st); err != nil {
			if j.ContinueIndependent {
				continue
			}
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
