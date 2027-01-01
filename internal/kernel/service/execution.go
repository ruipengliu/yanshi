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
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	ErrExecutionConfiguration = tracing.NewError("execution_not_configured", "execution service is not configured")
	ErrProposalConflict       = fmt.Errorf("%w: proposal_id has another digest", ErrConflict)
)

// txPlan 是单会话声明式事务回调返回的纯规划结果，由 transactSession 编译为 storage.SessionCommit 原子提交。
type txPlan struct {
	Decision session.Decision
	Proposal *storage.ProposalCommit
	Effects  []storage.EffectMutation
}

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
func SessionScope(ctx context.Context, store *session.Store, sid string) (lifecycle.Scope, error) {
	events, err := store.ReadHistoryPage(ctx, sid, 0, 1)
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

func (s *Service) updateExecution(ctx context.Context, sid string, decide func(context.Context, storage.SessionView, *session.State) (txPlan, error)) error {
	_, _, err := s.updateExecutionWithState(ctx, sid, nil, decide)
	return err
}

func (s *Service) updateExecutionWithState(ctx context.Context, sid string, known *session.State, decide func(context.Context, storage.SessionView, *session.State) (txPlan, error)) (*session.State, []*v1.Event, error) {
	if !s.canWriteEffects() {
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
		var nextSt *session.State
		txStore := s.Store.TransactionView()
		res, err := s.SessionTx.Transact(ctx, scope, func(tx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
			if txStore == nil || txStore.Log == nil || txStore.IDs == nil ||
				txStore.Clock == nil || s.ProposalReceipts == nil || s.Effects == nil {
				return storage.SessionCommit{}, ErrExecutionConfiguration
			}
			guarded := view.CoversDeletions(s.Deletions)
			local := lifecycle.Scope{SessionID: sid}
			if guarded {
				local = scope
			}
			var err error
			st, baseSeq, err = txStore.LoadOrSyncInTx(tx, local, view, curKnown)
			if err != nil {
				return storage.SessionCommit{}, err
			}
			if !hasSessionAccess(tx, st) || st.Created.GetEndUser() == "" || st.Created.GetBusinessLine() == "" {
				return storage.SessionCommit{}, ErrNotFound
			}
			actual := st.LifecycleScope()
			if scope.EndUser != "" && actual != scope {
				return storage.SessionCommit{}, ErrNotFound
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
					return storage.SessionCommit{}, err
				}
			}
			scope = actual
			plan, err := decide(tx, view, st)
			if err != nil {
				return storage.SessionCommit{}, err
			}
			if len(plan.Decision.Events) == 0 && plan.Proposal == nil && len(plan.Effects) == 0 {
				if !guarded {
					if err := checkOwner(); err != nil {
						return storage.SessionCommit{}, err
					}
				}
				return storage.SessionCommit{Scope: actual}, nil
			}
			commit := storage.SessionCommit{
				Scope:       actual,
				ExpectedSeq: st.Seq,
				Proposal:    plan.Proposal,
				Effects:     plan.Effects,
			}
			if len(plan.Decision.Events) > 0 {
				prepared, err := txStore.PrepareCommit(st, plan.Decision)
				if err != nil {
					return storage.SessionCommit{}, err
				}
				commit.Events = prepared.Events
				commit.Outbox = prepared.Outbox
				commit.Wake = prepared.Wake
				nextSt = prepared.NextState
				committed = prepared.Events
			}
			return commit, nil
		})
		if errors.Is(err, eventlog.ErrConflict) {
			metrics.CommitConflicts.WithLabelValues().Inc()
			curKnown = nil
			continue
		}
		if err == nil && nextSt != nil {
			st = nextSt
		}
		if err == nil && st != nil {
			_ = s.Store.SnapshotIfDue(ctx, st, baseSeq)
		}
		if err == nil && res.TombstoneGuarded && s.Store.CoversDeletions(s.Deletions) {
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
	if !transition.ExecutionSourceRunOpen(st, exec) || st.Closed != nil {
		return false
	}
	return !executionAborted(exec.Status)
}
