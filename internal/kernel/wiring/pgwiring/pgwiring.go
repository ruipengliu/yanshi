// Package pgwiring assembles PostgreSQL-backed wiring.Stores without coupling
// internal/kernel/wiring itself to PostgreSQL or pgxpool.
package pgwiring

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/pgartifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node/pgnode"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type pgProposalBatcher interface {
	InsertProposalBatch(ctx context.Context, other effect.ProposalReceipts, rows []effect.Effect, in effect.ProposalReceipt) error
}

type pgOutputFastCompleter interface {
	CompleteOutputFast(ctx context.Context, expected, updated effect.Effect, receiptID string, now time.Time) error
}

type pgSessionTx struct {
	pool         *pgxpool.Pool
	log          *pglog.Log
	logView      storage.EventLog
	waking       storage.WakingLog
	effects      storage.EffectBackend
	proposals    storage.ProposalStore
	deletions    lifecycle.Deletions
	interactions interaction.Store
}

func (m pgSessionTx) WithLogOverride(log storage.EventLog, waking storage.WakingLog) storage.SessionTx {
	if log != nil {
		m.logView = log
	}
	if waking != nil {
		m.waking = waking
	}
	return m
}

type pgSessionView struct {
	scope        storage.Scope
	pool         *pgxpool.Pool
	log          *pglog.Log
	logView      storage.EventLog
	effects      storage.EffectBackend
	proposals    storage.ProposalStore
	deletions    lifecycle.Deletions
	interactions interaction.Store
}

func (v pgSessionView) Scope() storage.Scope { return v.scope }

func (v pgSessionView) LoadProjection(ctx context.Context, includeSnapshot, skipIfDeleted bool) (storage.LogProjection, error) {
	if v.logView == nil || v.logView == v.log {
		return v.log.LoadProjection(ctx, v.scope.SessionID, includeSnapshot, skipIfDeleted)
	}
	if pl, ok := v.logView.(storage.ProjectionLoader); ok {
		return pl.LoadProjection(ctx, v.scope.SessionID, includeSnapshot, skipIfDeleted)
	}
	events, err := v.logView.Read(ctx, v.scope.SessionID, 0, 0)
	if err != nil {
		return storage.LogProjection{}, err
	}
	return storage.LogProjection{Events: events}, nil
}

func (v pgSessionView) SyncProjection(ctx context.Context, afterSeq uint64) (storage.LogProjectionDelta, error) {
	if v.logView == nil || v.logView == v.log {
		return v.log.SyncProjection(ctx, v.scope, afterSeq)
	}
	if pl, ok := v.logView.(storage.ProjectionLoader); ok {
		return pl.SyncProjection(ctx, v.scope, afterSeq)
	}
	return storage.LogProjectionDelta{AnchorOK: false}, nil
}

func (v pgSessionView) ReadEvents(ctx context.Context, after uint64, limit int) ([]*v1.Event, error) {
	lv := v.logView
	if lv == nil {
		lv = v.log
	}
	return lv.Read(ctx, v.scope.SessionID, after, limit)
}

func (v pgSessionView) GetEffect(ctx context.Context, effectID string) (storage.Effect, error) {
	return v.effects.Get(ctx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID})
}

func (v pgSessionView) GetEffectReceipt(ctx context.Context, effectID, receiptID string) (storage.EffectReceipt, bool, error) {
	return v.effects.GetReceipt(ctx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID}, receiptID)
}

func (v pgSessionView) GetProposalReceipt(ctx context.Context, proposalID string) (storage.ProposalReceipt, error) {
	return v.proposals.GetProposalReceipt(ctx, v.scope.SessionID, proposalID)
}

func (v pgSessionView) LookupInteraction(ctx context.Context, interactionID string, throughSeq uint64) (storage.InteractionRecord, error) {
	if v.interactions == nil {
		return storage.InteractionRecord{}, storage.ErrNotReady
	}
	return v.interactions.Lookup(ctx, v.scope.SessionID, interactionID, throughSeq)
}

func (v pgSessionView) Blocked(ctx context.Context) (bool, error) {
	return lifecycle.Blocked(ctx, v.deletions, v.scope)
}

func (v pgSessionView) CoversDeletions(d storage.TombstoneReader) bool {
	return (v.logView == nil || v.logView == v.log) && v.log != nil && v.log.UsesPool(v.pool) && v.log.CoversDeletions(d)
}

func (m pgSessionTx) Transact(ctx context.Context, scope storage.Scope, fn func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	if err := scope.Validate(); err != nil {
		return storage.SessionCommitResult{}, err
	}
	ctx, err := storage.EnterSessionTxContext(ctx, scope.SessionID)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	sid := scope.SessionID
	var res storage.SessionCommitResult
	err = pg.BeginSessionTx(ctx, m.pool, sid, func(txCtx context.Context, _ pgx.Tx) error {
		closed := &atomic.Bool{}
		logView := m.logView
		if logView == nil {
			logView = m.log
		}
		view := pgSessionView{
			scope:        scope,
			pool:         m.pool,
			log:          m.log,
			logView:      logView,
			effects:      m.effects,
			proposals:    m.proposals,
			deletions:    m.deletions,
			interactions: m.interactions,
		}
		commit, err := fn(txCtx, storage.GuardSessionView(closed, view))
		closed.Store(true)
		if err != nil {
			return err
		}
		effectiveScope, err := storage.ResolveCommitScope(scope, commit.Scope)
		if err != nil {
			return err
		}
		if commit.Empty() {
			return m.verifyTombstone(txCtx, effectiveScope, logView, &res)
		}
		if err := storage.ValidateSessionCommit(effectiveScope, commit); err != nil {
			return err
		}
		if commit.Proposal != nil {
			if batcher, ok := m.effects.(pgProposalBatcher); ok {
				if err := batcher.InsertProposalBatch(txCtx, m.proposals, commit.Proposal.Effects, commit.Proposal.Receipt); err != nil {
					return err
				}
			} else {
				stored, err := m.proposals.PutProposalReceipt(txCtx, commit.Proposal.Receipt)
				if err != nil {
					return err
				}
				if stored.ProposalDigest != commit.Proposal.Receipt.ProposalDigest {
					return effect.ErrProposalDigestConflict
				}
				if stored.AcceptedSeq != commit.Proposal.Receipt.AcceptedSeq {
					return storage.ErrConflict
				}
				for _, row := range commit.Proposal.Effects {
					if err := m.effects.Insert(txCtx, row); err != nil {
						return err
					}
				}
			}
		}
		for _, mut := range commit.Effects {
			key := storage.Key{SessionID: sid, EffectID: mut.EffectID}
			if mut.FastCAS != nil {
				fast, ok := m.effects.(pgOutputFastCompleter)
				if !ok {
					return storage.ErrInvalid
				}
				if err := fast.CompleteOutputFast(txCtx, mut.FastCAS.Expected, mut.FastCAS.Updated, mut.FastCAS.ReceiptID, mut.FastCAS.Now); err != nil {
					return err
				}
				continue
			}
			if _, err := m.effects.Update(txCtx, key, mut.Apply); err != nil {
				return err
			}
		}
		if len(commit.Events) > 0 {
			var head uint64
			if commit.Wake != nil {
				head, err = m.waking.AppendAndEnqueue(txCtx, effectiveScope, commit.ExpectedSeq, *commit.Wake, commit.Outbox, commit.Events...)
			} else {
				head, err = logView.Append(txCtx, effectiveScope, commit.ExpectedSeq, commit.Outbox, commit.Events...)
			}
			if err != nil {
				return err
			}
			res.HeadSeq = head
		}
		return m.verifyTombstone(txCtx, effectiveScope, logView, &res)
	})
	return res, err
}

func (m pgSessionTx) verifyTombstone(ctx context.Context, scope storage.Scope, logView storage.EventLog, res *storage.SessionCommitResult) error {
	guarded := logView == m.log && m.log.UsesPool(m.pool) && m.log.CoversDeletions(m.deletions)
	state := pg.SessionState(ctx, m.pool)
	if guarded && state != nil && state.LiveSessions[scope.SessionID] {
		res.TombstoneGuarded = true
		return nil
	}
	return wiring.CheckScopeTombstone(ctx, m.deletions, scope)
}

// Postgres 返回单库纯 L0 PostgreSQL 存储集合。
func Postgres(pool *pgxpool.Pool, n *pg.Notifier, clk clock.Clock) wiring.Stores {
	o := pgoutbox.Store{Pool: pool, Notifier: n}
	inputs := pginputindex.Store{Pool: pool}
	l := pglog.New(pool, n).WithInputIndex(inputs).WithInteractionIndex(pginteraction.Store{Pool: pool})
	q := pgqueue.New(pool, clk, pgqueue.Sessions).WithNotifier(n)
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}
	effects, proposals := pgeffect.New(pool, clk, d)
	snapshots := pgsnapshot.Store{Pool: pool}
	waking := l.Waking(q)
	interactions := l.InteractionIndex()

	var sessionTx storage.SessionTx
	if pool != nil {
		sessionTx = pgSessionTx{
			pool:         pool,
			log:          l,
			logView:      l,
			waking:       waking,
			effects:      effects.Backend(),
			proposals:    proposals.Backend(),
			deletions:    d,
			interactions: interactions,
		}
	}

	core := storage.CoreStores{
		Log:          l,
		Waking:       waking,
		Queue:        q,
		Deletions:    d,
		Outbox:       o,
		Effects:      effects.Backend(),
		Proposals:    proposals.Backend(),
		SessionTx:    sessionTx,
		Index:        pglifecycle.Index{Pool: pool},
		ArtifactMeta: pgartifact.Meta{Pool: pool, Notifier: n},
		Nodes:        pgnode.NewDirectory(pool, n, clk),
		Inbox:        pgnode.NewInbox(pool, n),
		InputIndex:   inputs,
		Interactions: interactions,
		Snapshots:    snapshots,
		JanitorQueue: pgqueue.New(pool, clk, pgqueue.Janitor).WithNotifier(n),
		Archives:     l,
	}
	stores := wiring.FromCoreStores(core, clk, pg.NewEventBus(n), pg.IsUnavailable)
	stores.Effects = effects
	stores.ProposalReceipts = proposals
	return stores
}
