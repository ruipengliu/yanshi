package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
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

func effectRecord(row storage.Effect) core.EffectRecord {
	return core.EffectRecord{
		SessionID: row.SessionID, EffectID: row.EffectID, ExecID: row.ExecID,
		AdapterID: row.AdapterID, CapabilityID: row.CapabilityID, CapabilityVersion: row.CapabilityVersion,
		ProposalID: row.ProposalID, IdempotencyWindowSeconds: row.IdempotencyWindowSeconds,
		DispatchStage: core.EffectDispatchStage(row.DispatchStage), OutcomeKnowledge: core.EffectOutcomeKnowledge(row.OutcomeKnowledge),
		CancelDisposition: core.EffectCancelDisposition(row.CancelDisposition),
		ParamsSHA256:      row.ParamsSHA256, ProjectionSHA256: row.ProjectionSHA256, ApprovalProofID: row.ApprovalProofID,
		DeliveryNo: row.DeliveryNo, DispatchEpoch: row.DispatchEpoch, Recipient: row.Recipient, Resource: row.Resource,
		ReconcileUntil: row.ReconcileUntil, DispatchedAt: row.DispatchedAt, ParamsJSON: row.ParamsJSON,
		PreparedCommand: row.PreparedCommand, DisplayManifestJCS: row.DisplayManifestJCS,
	}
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

// SessionScope 只读取不可变的创建事件，用于选定事务前确定用户归属。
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
	return session.LifecycleScope(head), nil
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
		scope = session.LifecycleScope(known)
	}
	curKnown, txCtx := known, ctx
	const maxColdHydrations = 64
	for conflicts, coldOps := 0, 0; conflicts < session.MaxCommitRetries; {
		var st, nextSt *session.State
		var baseSeq uint64
		var committed []*v1.Event
		txStore := s.Store.TransactionView()
		_, err := s.SessionTx.Transact(txCtx, scope, func(tx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
			if txStore == nil || txStore.Log == nil || txStore.IDs == nil || txStore.Clock == nil || s.ProposalReceipts == nil || s.Effects == nil {
				return storage.SessionCommit{}, ErrExecutionConfiguration
			}
			var err error
			if st, baseSeq, err = txStore.LoadOrSyncInTx(tx, scope, view, curKnown); err != nil {
				return storage.SessionCommit{}, err
			}
			if !hasSessionAccess(tx, st) || st.Created.GetEndUser() == "" || st.Created.GetBusinessLine() == "" {
				return storage.SessionCommit{}, ErrNotFound
			}
			actual := session.LifecycleScope(st)
			if scope.EndUser != "" && actual != scope {
				return storage.SessionCommit{}, ErrNotFound
			}
			if gone, err := view.Blocked(tx); err != nil {
				return storage.SessionCommit{}, err
			} else if gone {
				return storage.SessionCommit{}, session.ErrGone
			}
			if actual != scope {
				if gone, err := lifecycle.Blocked(tx, s.Deletions, actual); err != nil {
					return storage.SessionCommit{}, err
				} else if gone {
					return storage.SessionCommit{}, session.ErrGone
				}
			}
			scope = actual
			plan, err := decide(tx, view, st)
			if err != nil {
				return storage.SessionCommit{}, err
			}
			if len(plan.Decision.Events) == 0 && plan.Proposal == nil && len(plan.Effects) == 0 {
				return storage.SessionCommit{Scope: actual}, nil
			}
			commit := storage.SessionCommit{Scope: actual, ExpectedSeq: st.Seq, Proposal: plan.Proposal, Effects: plan.Effects}
			if len(plan.Decision.Events) > 0 {
				prepared, err := txStore.PrepareCommit(st, plan.Decision)
				if err != nil {
					return storage.SessionCommit{}, err
				}
				commit.Events, commit.Outbox, commit.Wake = prepared.Events, prepared.Outbox, prepared.Wake
				nextSt, committed = prepared.NextState, prepared.Events
			}
			return commit, nil
		})
		if varCold := new(session.ColdReadRequestError); errors.As(err, &varCold) {
			if coldOps++; coldOps > maxColdHydrations {
				return nil, nil, session.ErrArchiveUnavailable
			}
			if varCold.HydrateState || (varCold.Limit == 0 && varCold.After == 0) {
				hydrated, base, herr := s.Store.LoadReadOnly(ctx, sid)
				if herr != nil {
					return nil, nil, herr
				}
				_ = s.Store.SnapshotIfDue(ctx, hydrated, base)
				curKnown = hydrated
				continue
			}
			var perr error
			if txCtx, perr = s.Store.PrefetchColdHistory(txCtx, varCold.SessionID, varCold.After, varCold.Limit); perr != nil {
				return nil, nil, perr
			}
			continue
		}
		if errors.Is(err, eventlog.ErrConflict) {
			metrics.CommitConflicts.WithLabelValues().Inc()
			conflicts++
			curKnown = nil
			continue
		}
		if err == nil {
			if nextSt != nil {
				st = nextSt
			}
			if st != nil {
				_ = s.Store.SnapshotIfDue(ctx, st, baseSeq)
			}
		}
		if errors.Is(err, effect.ErrDeleted) {
			return st, committed, errors.Join(session.ErrGone, err)
		}
		return st, committed, err
	}
	return nil, nil, session.ErrTooManyConflicts
}

func executionSourceRunOpen(st *session.State, exec *session.Execution) bool {
	return core.ExecutionSourceRunOpen(st, exec) && st.Closed == nil && !executionAborted(exec.Status)
}
