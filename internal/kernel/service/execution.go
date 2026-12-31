package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

var (
	ErrExecutionConfiguration = tracing.NewError("execution_not_configured", "execution service is not configured")
	ErrProposalConflict       = fmt.Errorf("%w: proposal_id has another digest", ErrConflict)
)

// ExecutionStores 中的日志、队列、Outbox、提案回执、效果账本与交互索引须在同一 Session 事务中生效。
type ExecutionStores struct {
	Store        *session.Store
	Proposals    effect.ProposalReceipts
	Effects      effect.Effects
	Interactions interaction.Store
	// DeletionGuard 只在事务已持有会话锁且提交前会检查同库墓碑时提供。
	DeletionGuard eventlog.DeletionGuard
}

// ExecutionTransaction 在单个 Session 分片中执行回调。回调失败须回滚全部写入。
type ExecutionTransaction func(context.Context, lifecycle.Scope, func(context.Context, ExecutionStores) error) error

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
		span.Set(tracing.Exec(exec.ExecID), tracing.BizVersion(exec.BizVersion), tracing.ExecEpoch(exec.ExecEpoch))
	}
}

func executionEnvelope(st *session.State, exec *session.Execution) *v1.EventEnvelope {
	return transition.ExecutionEnvelope(st, exec)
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

// SessionScope 只读取不可变的创建事件。没有现成投影的回执、审批等也必须在选定
// 事务前知道用户归属，不能从适配器的收件人或会话索引推断。
func SessionScope(ctx context.Context, log eventlog.Log, sid string) (lifecycle.Scope, error) {
	events, err := log.Read(ctx, sid, 0, 1)
	if err != nil {
		return lifecycle.Scope{}, err
	}
	if len(events) != 1 || events[0].GetSessionId() != sid || events[0].GetSeq() != 1 {
		return lifecycle.Scope{}, ErrNotFound
	}
	head := &session.State{SessionID: sid, Created: events[0].GetSessionCreated()}
	if !hasSessionAccess(ctx, head) || head.Created.GetBusinessLine() == "" || head.Created.GetEndUser() == "" {
		return lifecycle.Scope{}, ErrNotFound
	}
	return head.LifecycleScope(), nil
}

func (s *Service) updateExecution(ctx context.Context, sid string, decide func(context.Context, ExecutionStores, *session.State) (session.Decision, error)) error {
	_, _, err := s.updateExecutionWithState(ctx, sid, nil, decide)
	return err
}

func (s *Service) updateExecutionWithState(ctx context.Context, sid string, known *session.State, decide func(context.Context, ExecutionStores, *session.State) (session.Decision, error)) (*session.State, []*v1.Event, error) {
	if s.ExecutionTransaction == nil || s.Store == nil || s.Store.Log == nil || s.Store.Clock == nil || s.Effects == nil {
		return nil, nil, ErrExecutionConfiguration
	}
	scope := lifecycle.Scope{SessionID: sid}
	if known != nil {
		if known.SessionID != sid || known.Created == nil {
			return nil, nil, ErrNotFound
		}
		scope = known.LifecycleScope()
	}
	curKnown := known
	for range session.MaxCommitRetries {
		var st *session.State
		var baseSeq uint64
		var committed []*v1.Event
		var guarded bool
		err := s.ExecutionTransaction(ctx, scope, func(tx context.Context, stores ExecutionStores) error {
			if stores.Store == nil || stores.Store.Log == nil || stores.Store.IDs == nil ||
				stores.Store.Clock == nil || stores.Proposals == nil || stores.Effects == nil {
				return ErrExecutionConfiguration
			}
			guarded = stores.DeletionGuard != nil && stores.DeletionGuard.CoversDeletions(s.Deletions)
			local := lifecycle.Scope{SessionID: sid}
			if guarded {
				local = scope
			}
			stores.Store = stores.Store.TransactionView()
			var err error
			st, baseSeq, err = stores.Store.LoadOrSyncReadOnly(tx, local, curKnown)
			if err != nil {
				return err
			}
			if !hasSessionAccess(tx, st) || st.Created.GetEndUser() == "" || st.Created.GetBusinessLine() == "" {
				return ErrNotFound
			}
			actual := st.LifecycleScope()
			if scope.EndUser != "" && actual != scope {
				return ErrNotFound
			}
			checkOwner := func() error {
				if gone, err := lifecycle.Blocked(tx, s.Deletions, actual); err != nil {
					return err
				} else if gone {
					return session.ErrGone
				}
				return nil
			}
			if !guarded || local.EndUser == "" {
				if err := checkOwner(); err != nil {
					return err
				}
			}
			scope = actual
			d, err := decide(tx, stores, st)
			if err != nil {
				return err
			}
			if len(d.Events) == 0 {
				return checkOwner()
			}
			if err := stores.Store.CommitDecision(tx, st, d); err != nil {
				return err
			}
			committed = d.Events
			return nil
		})
		if errors.Is(err, eventlog.ErrConflict) {
			metrics.CommitConflicts.WithLabelValues().Inc()
			curKnown = nil
			continue
		}
		if err == nil && st != nil {
			_ = s.Store.SnapshotIfDue(ctx, st, baseSeq)
		}
		if err == nil && guarded {
			return st, committed, nil
		}
		// 即使事务返回丢回包之类的错误，也可能已经成功提交。
		return st, committed, s.recheckExecutionDeletion(context.WithoutCancel(ctx), sid, err)
	}
	return nil, nil, session.ErrTooManyConflicts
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
