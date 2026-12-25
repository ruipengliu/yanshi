package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

var (
	ErrExecutionConfiguration = errors.New("execution service is not configured")
	ErrProposalConflict       = fmt.Errorf("%w: proposal_id has another digest", ErrConflict)
)

// ExecutionStores 中的日志、队列、Outbox、提案回执、效果账本与摘要须在同一 Session 事务中生效。
type ExecutionStores struct {
	Store        *session.Store
	Proposals    effect.ProposalReceipts
	Effects      effect.Effects
	Summaries    summary.Store
	Interactions interaction.Store
}

// ExecutionTransaction 在单个 Session 分片中执行回调。回调失败须回滚全部写入。
type ExecutionTransaction func(context.Context, string, func(context.Context, ExecutionStores) error) error

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func executionID(prefix, sid string, parts ...string) (string, error) {
	// 长度前缀避免提案 ID 与意图 ID 的边界歧义。
	h := sha256.New()
	for _, part := range append([]string{sid}, parts...) {
		_, _ = fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	return ids.WithSession(prefix, hex.EncodeToString(h.Sum(nil)), sid)
}

func setExecutionTrace(span *tracing.Span, exec *session.Execution) {
	if exec != nil {
		span.Set(tracing.Run(exec.ExecID), tracing.BizVersion(exec.BizVersion), tracing.ExecEpoch(exec.ExecEpoch))
	}
}

func executionEnvelope(st *session.State, exec *session.Execution) *v2.EventEnvelope {
	e := &v2.EventEnvelope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
		Provenance: v2.Provenance_PROVENANCE_PLATFORM_SYSTEM}
	if exec != nil {
		e.ExecId, e.ExecEpoch, e.BizVersion = exec.ExecID, exec.ExecEpoch, exec.BizVersion
	}
	return e
}

func (s *Service) checkExecutionDeletion(ctx context.Context, sid string) error {
	if s.Deletions == nil {
		return nil
	}
	gone, err := lifecycle.Deleted(ctx, s.Deletions, sid)
	if gone {
		return session.ErrGone
	}
	return err
}

// errExecAppendConflict 让冲突先退出事务，下一次再重新读取日志并重算。
var errExecAppendConflict = errors.New("execution append conflict")

type executionLog struct{ eventlog.Log }

func (l executionLog) Append(ctx context.Context, sid string, seq uint64, out []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	return executionAppendResult(l.Log.Append(ctx, sid, seq, out, events...))
}

type executionWaking struct{ eventlog.WakingLog }

func (w executionWaking) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, class workqueue.Class, out []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	return executionAppendResult(w.WakingLog.AppendAndEnqueue(ctx, sid, seq, class, out, events...))
}

func executionAppendResult(seq uint64, err error) (uint64, error) {
	if errors.Is(err, eventlog.ErrConflict) {
		return 0, errExecAppendConflict
	}
	return seq, err
}

func (s *Service) updateExecution(ctx context.Context, sid string, decide func(context.Context, ExecutionStores, *session.State) (session.Decision, error)) error {
	if s.ExecutionTransaction == nil || s.Store == nil || s.Store.Log == nil || s.Store.Clock == nil || s.Effects == nil {
		return ErrExecutionConfiguration
	}
	for range session.MaxCommitRetries {
		if err := s.checkExecutionDeletion(ctx, sid); err != nil {
			return err
		}
		var st *session.State
		var baseSeq uint64
		err := s.ExecutionTransaction(ctx, sid, func(tx context.Context, stores ExecutionStores) error {
			if stores.Store == nil || stores.Store.Log == nil || stores.Store.IDs == nil ||
				stores.Store.Clock == nil || stores.Proposals == nil || stores.Effects == nil {
				return ErrExecutionConfiguration
			}
			store := *stores.Store
			// 事务内只读快照，用同一分片的日志校验锚点。写后删除复查留在事务外。
			store.DisableSnapshotWrite = true
			store.Outbox, store.Interactions = nil, nil
			store.Log = executionLog{store.Log}
			if store.Waking != nil {
				store.Waking = executionWaking{store.Waking}
			}
			stores.Store = &store
			var err error
			st, baseSeq, err = store.LoadReadOnly(tx, sid)
			if err != nil {
				return err
			}
			if st.Created == nil {
				return ErrNotFound
			}
			return store.Update(tx, st, func(st *session.State) (session.Decision, error) {
				return decide(tx, stores, st)
			})
		})
		if errors.Is(err, errExecAppendConflict) || errors.Is(err, eventlog.ErrConflict) {
			continue
		}
		if err == nil && st != nil {
			// Worker 续租后只做 Sync。锁释放后用已提交投影推进快照，
			// 缓存写入失败留待下次重试，不能把已提交的执行报告为失败。
			_ = s.Store.SnapshotIfDue(ctx, st, baseSeq)
		}
		// 即使事务返回丢回包之类的错误，也可能已经成功提交。
		return s.recheckExecutionDeletion(context.WithoutCancel(ctx), sid, err)
	}
	return session.ErrTooManyConflicts
}

func (s *Service) recheckExecutionDeletion(ctx context.Context, sid string, writeErr error) error {
	gone, err := lifecycle.Recheck(ctx, s.Deletions, sid, func(ctx context.Context) error {
		t, err := s.Deletions.Get(ctx, sid)
		if err != nil {
			return err
		}
		// 已完成的墓碑不会再出现在 Pending 中。先入队以清扫迟到的唤醒并重试失败的撤回。
		err = s.enqueueJanitor(ctx, sid, t.BusinessLine)
		err = errors.Join(err, s.Effects.DeleteSession(ctx, sid))
		if s.ProposalReceipts != nil {
			err = errors.Join(err, s.ProposalReceipts.DeleteSession(ctx, sid))
		}
		if s.Store.Outbox != nil {
			err = errors.Join(err, s.Store.Outbox.DeleteSession(ctx, sid))
		}
		if s.InputAcceptances != nil {
			err = errors.Join(err, s.InputAcceptances.DeleteSession(ctx, sid))
		}
		if index := s.interactionIndex(); index != nil {
			err = errors.Join(err, index.DeleteSession(ctx, sid))
		}
		if s.Summaries != nil {
			err = errors.Join(err, s.Summaries.DeleteSession(ctx, sid))
		}
		// 未完成的清扫仍需读取日志清理外部引用。
		if t.CompletedAt.IsZero() {
			return err
		}
		if s.Store.Snapshots != nil {
			err = errors.Join(err, s.Store.Snapshots.Delete(ctx, sid))
		}
		return errors.Join(err, s.Store.Log.Delete(ctx, sid))
	})
	if gone || errors.Is(writeErr, effect.ErrDeleted) {
		return errors.Join(session.ErrGone, err)
	}
	return errors.Join(writeErr, err)
}

func executionSourceRunOpen(st *session.State, exec *session.Execution) bool {
	if st == nil || exec == nil || st.Closed != nil || st.SupersededExecs[exec.ExecID] {
		return false
	}
	switch exec.Status {
	case session.ExecutionFailed, session.ExecutionInterrupted, session.ExecutionClosed:
		return false
	}
	return true
}
