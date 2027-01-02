// Package pgwiring assembles PostgreSQL-backed storage.CoreStores without coupling
// internal/kernel/wiring itself to PostgreSQL or pgxpool.
package pgwiring

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/pgartifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node/pgnode"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type pgSessionTx struct {
	pool         *pgxpool.Pool
	log          *pglog.Log
	queue        *pgqueue.Queue
	effects      *pgeffect.Backend
	deletions    pglifecycle.Deletions
	interactions pglog.InteractionIndex
	artifacts    pgartifact.Meta
	locks        *[256]sync.Mutex
}

func (m pgSessionTx) sessionLock(sid string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(sid))
	return &m.locks[h.Sum32()&255]
}

type lazyPGSessionTx struct {
	pool      *pgxpool.Pool
	sessionID string
	baseCtx   context.Context
	txCtx     context.Context
	tx        pgx.Tx
	verified  map[storage.Scope]bool
}

func (l *lazyPGSessionTx) ensure(callCtx context.Context) (context.Context, pgx.Tx, error) {
	if err := callCtx.Err(); err != nil {
		return nil, nil, err
	}
	if l.tx != nil {
		return l.txCtx, l.tx, nil
	}
	txCtx, tx, err := pg.BeginLockedSessionTx(l.baseCtx, l.pool, l.sessionID)
	if err != nil {
		return nil, nil, err
	}
	l.txCtx = txCtx
	l.tx = tx
	return txCtx, tx, nil
}

func (l *lazyPGSessionTx) markVerified(scope storage.Scope) {
	if l.verified == nil {
		l.verified = make(map[storage.Scope]bool, 2)
	}
	l.verified[scope] = true
	if scope.SessionID != "" {
		l.verified[storage.Scope{SessionID: scope.SessionID}] = true
	}
}

func (l *lazyPGSessionTx) isVerified(scope storage.Scope) bool {
	return l.verified != nil && l.verified[scope]
}

type pgSessionView struct {
	scope        storage.Scope
	lazy         *lazyPGSessionTx
	log          *pglog.Log
	effects      *pgeffect.Backend
	deletions    pglifecycle.Deletions
	interactions pglog.InteractionIndex
	artifacts    pgartifact.Meta
}

func (v pgSessionView) Scope() storage.Scope { return v.scope }

func (v pgSessionView) LoadProjection(ctx context.Context, includeSnapshot, skipIfDeleted bool) (storage.LogProjection, error) {
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return storage.LogProjection{}, err
	}
	p, err := v.log.LoadProjection(txCtx, v.scope.SessionID, includeSnapshot, skipIfDeleted)
	if err == nil && !p.Deleted {
		v.lazy.markVerified(storage.Scope{SessionID: v.scope.SessionID})
		if p.Live != (storage.Scope{}) {
			v.lazy.markVerified(p.Live)
		}
	}
	return p, err
}

func (v pgSessionView) SyncProjection(ctx context.Context, afterSeq uint64) (storage.LogProjectionDelta, error) {
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return storage.LogProjectionDelta{}, err
	}
	delta, err := v.log.SyncProjection(txCtx, v.scope, afterSeq)
	if err == nil && !delta.Deleted && delta.AnchorOK {
		v.lazy.markVerified(v.scope)
	}
	return delta, err
}

func (v pgSessionView) ReadEvents(ctx context.Context, after uint64, limit int) ([]*v1.Event, error) {
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return nil, err
	}
	return v.log.Read(txCtx, v.scope.SessionID, after, limit)
}

func (v pgSessionView) GetEffect(ctx context.Context, effectID string) (storage.Effect, error) {
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return storage.Effect{}, err
	}
	return v.effects.Get(txCtx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID})
}

func (v pgSessionView) GetEffectReceipt(ctx context.Context, effectID, receiptID string) (storage.EffectReceipt, bool, error) {
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return storage.EffectReceipt{}, false, err
	}
	return v.effects.GetReceipt(txCtx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID}, receiptID)
}

func (v pgSessionView) GetProposalReceipt(ctx context.Context, proposalID string) (storage.ProposalReceipt, error) {
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return storage.ProposalReceipt{}, err
	}
	return v.effects.GetProposalReceipt(txCtx, v.scope.SessionID, proposalID)
}

func (v pgSessionView) LookupInteraction(ctx context.Context, interactionID string, throughSeq uint64) (storage.InteractionRecord, error) {
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return storage.InteractionRecord{}, err
	}
	return v.interactions.Lookup(txCtx, v.scope.SessionID, interactionID, throughSeq)
}

func (v pgSessionView) Blocked(ctx context.Context, owner storage.Scope) (bool, error) {
	target := v.scope
	if owner != (storage.Scope{}) {
		if owner.SessionID == "" {
			owner.SessionID = v.scope.SessionID
		} else if owner.SessionID != v.scope.SessionID {
			return false, fmt.Errorf("%w: blocked scope mismatch", storage.ErrInvalid)
		}
		if err := owner.Validate(); err != nil {
			return false, err
		}
		target = owner
	}
	if v.lazy.isVerified(target) {
		return false, nil
	}
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return false, err
	}
	blocked, err := v.deletions.Blocked(txCtx, target)
	if err == nil && !blocked {
		v.lazy.markVerified(target)
	}
	return blocked, err
}

func (v pgSessionView) ArchiveSegments(ctx context.Context) ([]storage.ArchiveSegment, error) {
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return nil, err
	}
	return v.log.GetSegments(txCtx, v.scope.SessionID)
}

func (v pgSessionView) GetArtifactMeta(ctx context.Context, artifactID string) (*storage.ArtifactMeta, error) {
	txCtx, _, err := v.lazy.ensure(ctx)
	if err != nil {
		return nil, err
	}
	return v.artifacts.Get(txCtx, v.scope.SessionID, artifactID)
}

func (m pgSessionTx) Transact(ctx context.Context, scope storage.Scope, fn func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	if err := scope.Validate(); err != nil {
		return storage.SessionCommitResult{}, err
	}
	txEnterCtx, err := storage.EnterSessionTxContext(ctx, scope.SessionID)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	mu := m.sessionLock(scope.SessionID)
	mu.Lock()
	defer mu.Unlock()

	lazy := &lazyPGSessionTx{
		pool:      m.pool,
		sessionID: scope.SessionID,
		baseCtx:   txEnterCtx,
	}
	defer func() {
		if lazy.tx != nil {
			_ = lazy.tx.Rollback(context.WithoutCancel(ctx))
		}
	}()

	closed := &atomic.Bool{}
	view := pgSessionView{
		scope:        scope,
		lazy:         lazy,
		log:          m.log,
		effects:      m.effects,
		deletions:    m.deletions,
		interactions: m.interactions,
		artifacts:    m.artifacts,
	}
	commit, err := fn(txEnterCtx, storage.GuardSessionView(closed, view))
	closed.Store(true)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	effectiveScope, err := storage.ValidateSessionCommit(scope, commit)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	if commit.Empty() {
		if !lazy.isVerified(effectiveScope) {
			checkCtx := txEnterCtx
			if lazy.tx != nil {
				checkCtx = lazy.txCtx
			}
			blocked, berr := m.deletions.Blocked(checkCtx, effectiveScope)
			if berr != nil {
				return storage.SessionCommitResult{}, berr
			}
			if blocked {
				return storage.SessionCommitResult{}, storage.ErrGone
			}
		}
		return storage.SessionCommitResult{}, nil
	}
	// 1-RTT 盲追加快路径：回调未触发事务内 SQL 且仅写入事件/Outbox/Wake，直接单条原子 CTE 提交。
	if lazy.tx == nil && commit.Proposal == nil && len(commit.Effects) == 0 {
		head, err := m.log.CommitBatch(txEnterCtx, effectiveScope, commit.ExpectedSeq, m.queue, commit.Wake, commit.Outbox, commit.Events...)
		return storage.SessionCommitResult{HeadSeq: head}, err
	}

	txCtx, tx, err := lazy.ensure(ctx)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	var res storage.SessionCommitResult
	switch {
	case commit.Proposal != nil && len(commit.Effects) == 0 && len(commit.Events) > 0:
		// 提案回执/planned 效果行与事件追加合并为单次 pgx.Batch 往返。
		var batch pgx.Batch
		finishProposal, err := m.effects.EnqueueInsertBatch(txCtx, tx, &batch, commit.Proposal.Effects, commit.Proposal.Receipt)
		if err != nil {
			return storage.SessionCommitResult{}, err
		}
		queued, finishLog, err := m.log.EnqueueCommitBatch(txCtx, &batch, effectiveScope, commit.ExpectedSeq, m.queue, commit.Wake, commit.Outbox, commit.Events...)
		if err != nil {
			return storage.SessionCommitResult{}, err
		}
		closeErr := tx.SendBatch(txCtx, &batch).Close()
		if err := finishProposal(); err != nil {
			return storage.SessionCommitResult{}, err
		}
		if queued {
			head, err := finishLog()
			if err != nil {
				return storage.SessionCommitResult{}, err
			}
			if closeErr != nil {
				return storage.SessionCommitResult{}, closeErr
			}
			res.HeadSeq = head
		} else {
			if closeErr != nil {
				return storage.SessionCommitResult{}, closeErr
			}
			head, err := m.log.CommitBatch(txCtx, effectiveScope, commit.ExpectedSeq, m.queue, commit.Wake, commit.Outbox, commit.Events...)
			if err != nil {
				return storage.SessionCommitResult{}, err
			}
			res.HeadSeq = head
		}
	case commit.Proposal == nil && len(commit.Effects) == 1 && len(commit.Events) > 0:
		// 单效果更新（如本地输出一步完成或证据落盘）的写回与事件追加合并为单次 pgx.Batch 往返。
		var batch pgx.Batch
		key := storage.Key{SessionID: scope.SessionID, EffectID: commit.Effects[0].EffectID}
		finishEffect, err := m.effects.PrepareBatchUpdate(txCtx, tx, key, commit.Effects[0].Apply, &batch)
		if err != nil {
			return storage.SessionCommitResult{}, err
		}
		queued, finishLog, err := m.log.EnqueueCommitBatch(txCtx, &batch, effectiveScope, commit.ExpectedSeq, m.queue, commit.Wake, commit.Outbox, commit.Events...)
		if err != nil {
			return storage.SessionCommitResult{}, err
		}
		var closeErr error
		if batch.Len() > 0 {
			closeErr = tx.SendBatch(txCtx, &batch).Close()
		}
		if err := finishEffect(); err != nil {
			return storage.SessionCommitResult{}, err
		}
		if queued {
			head, err := finishLog()
			if err != nil {
				return storage.SessionCommitResult{}, err
			}
			if closeErr != nil {
				return storage.SessionCommitResult{}, closeErr
			}
			res.HeadSeq = head
		} else {
			if closeErr != nil {
				return storage.SessionCommitResult{}, closeErr
			}
			head, err := m.log.CommitBatch(txCtx, effectiveScope, commit.ExpectedSeq, m.queue, commit.Wake, commit.Outbox, commit.Events...)
			if err != nil {
				return storage.SessionCommitResult{}, err
			}
			res.HeadSeq = head
		}
	default:
		if commit.Proposal != nil {
			if err := m.effects.InsertBatch(txCtx, commit.Proposal.Effects, commit.Proposal.Receipt); err != nil {
				return storage.SessionCommitResult{}, err
			}
		}
		for _, mut := range commit.Effects {
			key := storage.Key{SessionID: scope.SessionID, EffectID: mut.EffectID}
			if _, err := m.effects.Update(txCtx, key, mut.Apply); err != nil {
				return storage.SessionCommitResult{}, err
			}
		}
		if len(commit.Events) > 0 {
			head, err := m.log.CommitBatch(txCtx, effectiveScope, commit.ExpectedSeq, m.queue, commit.Wake, commit.Outbox, commit.Events...)
			if err != nil {
				return storage.SessionCommitResult{}, err
			}
			res.HeadSeq = head
		} else if !lazy.isVerified(effectiveScope) {
			blocked, berr := m.deletions.Blocked(txCtx, effectiveScope)
			if berr != nil {
				return storage.SessionCommitResult{}, berr
			}
			if blocked {
				return storage.SessionCommitResult{}, storage.ErrGone
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return storage.SessionCommitResult{}, err
	}
	lazy.tx = nil
	return res, nil
}

// Postgres 返回单库纯 L0 PostgreSQL 存储集合（直接暴露公开 storage.CoreStores 契约）。
func Postgres(pool *pgxpool.Pool, n *pg.Notifier, clk clock.Clock) storage.CoreStores {
	o := pgoutbox.Store{Pool: pool, Notifier: n}
	inputs := pglog.NewInputIndex(pool)
	interactions := pglog.NewInteractionIndex(pool)
	l := pglog.New(pool, n).WithInputIndex(inputs).WithInteractionIndex(interactions)
	q := pgqueue.New(pool, clk, pgqueue.Sessions).WithNotifier(n)
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}
	effects := pgeffect.New(pool)
	snapshots := pgsnapshot.Store{Pool: pool}
	artifacts := pgartifact.Meta{Pool: pool, Notifier: n}

	var sessionTx storage.SessionTx
	if pool != nil {
		sessionTx = pgSessionTx{
			pool:         pool,
			log:          l,
			queue:        q,
			effects:      effects,
			deletions:    d,
			interactions: interactions,
			artifacts:    artifacts,
			locks:        new([256]sync.Mutex),
		}
	}

	return storage.CoreStores{
		Log:           l,
		Queue:         q,
		Deletions:     d,
		Outbox:        o,
		Effects:       effects,
		SessionTx:     sessionTx,
		Index:         pglifecycle.Index{Pool: pool},
		ArtifactMeta:  artifacts,
		Nodes:         pgnode.NewDirectory(pool, n, clk),
		Inbox:         pgnode.NewInbox(pool, n),
		InputIndex:    inputs,
		Interactions:  interactions,
		Snapshots:     snapshots,
		JanitorQueue:  pgqueue.New(pool, clk, pgqueue.Janitor).WithNotifier(n),
		Archives:      l,
		EventBus:      pg.NewEventBus(n),
		IsUnavailable: pg.IsUnavailable,
	}
}
