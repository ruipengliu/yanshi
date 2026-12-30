package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// bridgeExternalStorage adapts any third-party spi/storage.Backend (which cannot
// import internal/kernel/*) into a wiring.Stores object graph with ZERO silent
// in-memory fallback.
//
// Required durable core stores (Log, Waking, Queue, Deletions, Outbox, Effects,
// SessionTx, Index, ArtifactMeta) must be supplied by backend.CoreStores().
// Optional domain stores (Dir, Inbox, Grants, Consents, Revocations, Usage,
// Tiers, Presence, Push, etc.) remain nil when not provided by the backend so
// unconfigured endpoints return 501 Not Implemented rather than silently
// degrading to single-process memory in multi-instance clusters.
func bridgeExternalStorage(backend storage.Backend, clk clock.Clock, prod spi.ProductionMode, roles map[spi.Role]bool, sandboxEnabled bool) (wiring.Stores, error) {
	if backend == nil {
		return wiring.Stores{}, errors.New("server: storage backend is nil")
	}
	if clk == nil {
		clk = clock.Real{}
	}
	core := backend.CoreStores()
	for _, req := range []struct {
		name string
		ok   bool
	}{
		{"Log", core.Log != nil},
		{"Waking", core.Waking != nil},
		{"Queue", core.Queue != nil},
		{"Deletions", core.Deletions != nil},
		{"Outbox", core.Outbox != nil},
		{"Effects", core.Effects != nil},
		{"SessionTx", core.SessionTx != nil},
		{"Index", core.Index != nil},
		{"ArtifactMeta", core.ArtifactMeta != nil},
	} {
		if !req.ok {
			return wiring.Stores{}, fmt.Errorf("server: storage backend missing required CoreStores.%s (silent in-memory fallback is disabled)", req.name)
		}
	}

	delLifecycle, hasDelLifecycle := core.Deletions.(storage.DeletionLifecycle)
	effLedger, hasEffLedger := core.Effects.(storage.EffectLedgerStore)
	if bool(prod) {
		if !hasEffLedger {
			return wiring.Stores{}, errors.New("server: production storage backend CoreStores.Effects must implement spi/storage.EffectLedgerStore")
		}
		if core.InputIndex == nil {
			return wiring.Stores{}, errors.New("server: production storage backend missing CoreStores.InputIndex required for idempotent input submission")
		}
		if core.Interactions == nil {
			return wiring.Stores{}, errors.New("server: production storage backend missing CoreStores.Interactions required for interaction responses")
		}
		if roles[spi.RoleJanitor] {
			if core.JanitorQueue == nil {
				return wiring.Stores{}, errors.New("server: production storage backend missing CoreStores.JanitorQueue required by janitor role")
			}
			if !hasDelLifecycle {
				return wiring.Stores{}, errors.New("server: production storage backend CoreStores.Deletions must implement spi/storage.DeletionLifecycle for janitor role")
			}
		}
		if roles[spi.RoleSandbox] && sandboxEnabled && core.SandboxQueue == nil {
			return wiring.Stores{}, errors.New("server: production storage backend missing CoreStores.SandboxQueue required by sandbox role")
		}
	}

	bus := backend.EventBus()
	delStore := &spiDeletionBridge{
		core:      core.Deletions,
		lifecycle: delLifecycle,
		bus:       bus,
		clk:       clk,
	}
	outMaint, _ := core.Outbox.(storage.OutboxMaintainer)

	var (
		effectsStore   effect.Effects
		proposalsStore effect.ProposalReceipts
	)
	if hasEffLedger {
		effectsStore = effect.NewLedger(spiEffectLedgerBridge{ledger: effLedger}, clk, delStore)
		proposalsStore = effect.NewProposals(spiProposalBridge{core: core.Effects, ledger: effLedger}, clk, delStore)
	} else {
		proposalsStore = effect.NewProposals(spiProposalBridge{core: core.Effects}, clk, delStore)
	}

	stores := wiring.Stores{
		EventBus:         bus,
		IsUnavailable:    backend.IsUnavailable,
		Log:              spiEventLogBridge{core: core.Log},
		Waking:           spiWakingLogBridge{core: core.Waking},
		Queue:            spiWorkQueueBridge{core: core.Queue},
		Deletions:        delStore,
		Outbox:           spiOutboxBridge{core: core.Outbox, maintainer: outMaint, bus: bus},
		Effects:          effectsStore,
		ProposalReceipts: proposalsStore,
		Index:            spiSessionIndexBridge{core: core.Index},
		ArtifactMeta:     spiArtifactMetaBridge{core: core.ArtifactMeta},
	}
	if core.Snapshots != nil {
		stores.Snapshots = spiSnapshotBridge{core: core.Snapshots}
	}
	if core.InputIndex != nil {
		stores.InputAcceptances = spiInputIndexBridge{core: core.InputIndex}
	}
	if core.Interactions != nil {
		stores.Interactions = spiInteractionIndexBridge{core: core.Interactions}
	}
	if core.JanitorQueue != nil {
		stores.JanitorQueue = spiWorkQueueBridge{core: core.JanitorQueue}
	}
	if core.SandboxQueue != nil {
		stores.SandboxQueue = spiWorkQueueBridge{core: core.SandboxQueue}
	}

	stores.ExecutionTxFactory = func(sessBase *session.Store) service.ExecutionTransaction {
		return func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
			return core.SessionTx.RunSessionTx(ctx, toSPIScope(scope), func(txCtx context.Context, tx storage.TxStores) error {
				st := *sessBase.TransactionView()
				if tx.Log != nil {
					st.Log = spiEventLogBridge{core: tx.Log}
				} else {
					st.Log = stores.Log
				}
				if tx.Waking != nil {
					st.Waking = spiWakingLogBridge{core: tx.Waking}
				} else {
					st.Waking = stores.Waking
				}
				txDel := lifecycle.Deletions(delStore)
				if tx.Deletions != nil {
					txDL, _ := tx.Deletions.(storage.DeletionLifecycle)
					txDel = &spiDeletionBridge{core: tx.Deletions, lifecycle: txDL, bus: bus, clk: clk}
				}
				st.Deletions = txDel
				if sessBase.Snapshots != nil {
					st.Snapshots = stores.Snapshots
				} else {
					st.Snapshots = nil
				}
				txEffects := stores.Effects
				txProposals := stores.ProposalReceipts
				if tx.Effects != nil {
					if txLedger, ok := tx.Effects.(storage.EffectLedgerStore); ok {
						txEffects = effect.NewLedger(spiEffectLedgerBridge{ledger: txLedger}, clk, txDel)
						txProposals = effect.NewProposals(spiProposalBridge{core: tx.Effects, ledger: txLedger}, clk, txDel)
					} else {
						txProposals = effect.NewProposals(spiProposalBridge{core: tx.Effects}, clk, txDel)
					}
				}
				exec := service.ExecutionStores{
					Store:        &st,
					Proposals:    txProposals,
					Effects:      txEffects,
					Summaries:    stores.Summaries,
					Interactions: stores.Interactions,
				}
				if err := fn(txCtx, exec); err != nil {
					return err
				}
				return wiring.CheckTombstone(txCtx, txDel, scope.SessionID)
			})
		}
	}
	return stores, nil
}

func mapSPIStorageErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, storage.ErrConflict):
		return errors.Join(eventlog.ErrConflict, effect.ErrConflict, err)
	case errors.Is(err, storage.ErrGone):
		return errors.Join(lifecycle.ErrGone, effect.ErrDeleted, err)
	case errors.Is(err, storage.ErrNotFound):
		return errors.Join(lifecycle.ErrNotFound, effect.ErrNotFound, artifact.ErrNotFound, err)
	case errors.Is(err, storage.ErrNotReady):
		return errors.Join(inputindex.ErrNotReady, interaction.ErrNotReady, err)
	case errors.Is(err, storage.ErrGap):
		return errors.Join(inputindex.ErrGap, interaction.ErrGap, err)
	case errors.Is(err, storage.ErrEmpty):
		return errors.Join(workqueue.ErrEmpty, err)
	case errors.Is(err, storage.ErrFull):
		return errors.Join(workqueue.ErrFull, err)
	case errors.Is(err, storage.ErrLeaseLost):
		return errors.Join(workqueue.ErrLeaseLost, err)
	case errors.Is(err, storage.ErrEpoch):
		return errors.Join(outbox.ErrEpoch, err)
	case errors.Is(err, storage.ErrSlotFenced):
		return errors.Join(shard.ErrSlotFenced, err)
	case errors.Is(err, storage.ErrUnavailable):
		return errors.Join(shard.ErrUnavailable, err)
	default:
		return err
	}
}

func toSPIScope(s lifecycle.Scope) storage.Scope {
	return storage.Scope{
		SessionID:    s.SessionID,
		EndUser:      s.EndUser,
		BusinessLine: s.BusinessLine,
	}
}

func toSPIEnvelopes(envs []outbox.Envelope) []storage.OutboxEnvelope {
	if len(envs) == 0 {
		return nil
	}
	out := make([]storage.OutboxEnvelope, len(envs))
	for i, e := range envs {
		out[i] = storage.OutboxEnvelope{
			EnvelopeID:        e.EnvelopeID,
			BusinessLine:      e.BusinessLine,
			EndUser:           e.EndUser,
			SessionID:         e.SessionID,
			Seq:               e.Seq,
			Kind:              string(e.Kind),
			ExecID:            e.ExecID,
			CallID:            e.CallID,
			TargetID:          e.TargetID,
			TargetVersion:     e.TargetVersion,
			Reason:            e.Reason,
			DeletionRequestID: e.DeletionRequestID,
			ProposalID:        e.ProposalID,
			EffectID:          e.EffectID,
		}
	}
	return out
}

func fromSPIEnvelope(e storage.OutboxEnvelope) outbox.Envelope {
	return outbox.Envelope{
		EnvelopeID:        e.EnvelopeID,
		BusinessLine:      e.BusinessLine,
		EndUser:           e.EndUser,
		SessionID:         e.SessionID,
		Seq:               e.Seq,
		Kind:              outbox.Kind(e.Kind),
		ExecID:            e.ExecID,
		CallID:            e.CallID,
		TargetID:          e.TargetID,
		TargetVersion:     e.TargetVersion,
		Reason:            e.Reason,
		DeletionRequestID: e.DeletionRequestID,
		ProposalID:        e.ProposalID,
		EffectID:          e.EffectID,
	}
}

type spiEventLogBridge struct{ core storage.EventLog }

func (l spiEventLogBridge) Append(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	head, err := l.core.Append(ctx, toSPIScope(scope), expectedSeq, toSPIEnvelopes(envelopes), events...)
	return head, mapSPIStorageErr(err)
}

func (l spiEventLogBridge) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v2.Event, error) {
	rows, err := l.core.Read(ctx, sessionID, after, limit)
	return rows, mapSPIStorageErr(err)
}

func (l spiEventLogBridge) Wait(ctx context.Context, sessionID string, after uint64) (uint64, error) {
	head, err := l.core.Wait(ctx, sessionID, after)
	return head, mapSPIStorageErr(err)
}

func (l spiEventLogBridge) Delete(ctx context.Context, sessionID string) error {
	return mapSPIStorageErr(l.core.Delete(ctx, sessionID))
}

type spiWakingLogBridge struct{ core storage.WakingLog }

func (w spiWakingLogBridge) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	sw := storage.Wake{
		Class: storage.WorkClass{
			BusinessLine: wake.Class.BusinessLine,
			Priority:     storage.Priority(wake.Class.Priority),
		},
		Admission: storage.Admission{
			MaxReady:         wake.Admission.MaxReady,
			MaxActivePerUser: wake.Admission.MaxActivePerUser,
			UserTag:          storage.UserTag(wake.Admission.UserTag),
		},
	}
	head, err := w.core.AppendAndEnqueue(ctx, toSPIScope(scope), expectedSeq, sw, toSPIEnvelopes(envelopes), events...)
	return head, mapSPIStorageErr(err)
}

type spiWorkQueueBridge struct{ core storage.WorkQueue }

func (q spiWorkQueueBridge) Remove(ctx context.Context, sessionID string) error {
	return mapSPIStorageErr(q.core.Remove(ctx, sessionID))
}

func (q spiWorkQueueBridge) Enqueue(ctx context.Context, sessionID string, class workqueue.Class) error {
	return mapSPIStorageErr(q.core.Enqueue(ctx, sessionID, storage.WorkClass{
		BusinessLine: class.BusinessLine,
		Priority:     storage.Priority(class.Priority),
	}))
}

func (q spiWorkQueueBridge) Claim(ctx context.Context, holder string, ttl time.Duration, pool workqueue.Pool) (*workqueue.Lease, error) {
	l, err := q.core.Claim(ctx, holder, ttl, storage.WorkPool{
		SessionID:     pool.SessionID,
		BusinessLines: slices.Clone(pool.BusinessLines),
		MinPriority:   storage.Priority(pool.MinPriority),
	})
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	return &workqueue.Lease{
		Shard:          l.Shard,
		Sharded:        l.Sharded,
		SessionID:      l.SessionID,
		Class:          workqueue.Class{BusinessLine: l.Class.BusinessLine, Priority: workqueue.Priority(l.Class.Priority)},
		Holder:         l.Holder,
		Token:          l.Token,
		Expires:        l.Expires,
		Waited:         l.Waited,
		HandledThrough: l.HandledThrough,
	}, nil
}

func (q spiWorkQueueBridge) Renew(ctx context.Context, lease *workqueue.Lease, ttl time.Duration) error {
	sl := toSPIWorkLease(lease)
	err := q.core.Renew(ctx, sl, ttl)
	if err == nil && sl != nil && lease != nil {
		lease.Expires = sl.Expires
	}
	return mapSPIStorageErr(err)
}

func (q spiWorkQueueBridge) Park(ctx context.Context, lease *workqueue.Lease, until time.Time) error {
	return mapSPIStorageErr(q.core.Park(ctx, toSPIWorkLease(lease), until))
}

func (q spiWorkQueueBridge) Release(ctx context.Context, lease *workqueue.Lease, done bool) error {
	return mapSPIStorageErr(q.core.Release(ctx, toSPIWorkLease(lease), done))
}

func (q spiWorkQueueBridge) Depths(ctx context.Context) ([]workqueue.Depth, error) {
	ds, err := q.core.Depths(ctx)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	out := make([]workqueue.Depth, len(ds))
	for i, d := range ds {
		out[i] = workqueue.Depth{
			Class:      workqueue.Class{BusinessLine: d.Class.BusinessLine, Priority: workqueue.Priority(d.Class.Priority)},
			Ready:      d.Ready,
			OldestWait: d.OldestWait,
		}
	}
	return out, nil
}

func toSPIWorkLease(l *workqueue.Lease) *storage.WorkLease {
	if l == nil {
		return nil
	}
	return &storage.WorkLease{
		Shard:          l.Shard,
		Sharded:        l.Sharded,
		SessionID:      l.SessionID,
		Class:          storage.WorkClass{BusinessLine: l.Class.BusinessLine, Priority: storage.Priority(l.Class.Priority)},
		Holder:         l.Holder,
		Token:          l.Token,
		Expires:        l.Expires,
		Waited:         l.Waited,
		HandledThrough: l.HandledThrough,
	}
}

// --- Zero-fallback DeletionStore bridge ---

type spiDeletionBridge struct {
	core      storage.DeletionStore
	lifecycle storage.DeletionLifecycle
	bus       eventbus.Bus
	clk       clock.Clock
}

func toSPITombstone(t *lifecycle.Tombstone) storage.SessionTombstone {
	if t == nil {
		return storage.SessionTombstone{}
	}
	return storage.SessionTombstone{
		SessionID:    t.SessionID,
		BusinessLine: t.BusinessLine,
		Reason:       t.Reason,
		RequestID:    t.RequestID,
		RequestedAt:  t.RequestedAt,
		CompletedAt:  t.CompletedAt,
	}
}

func fromSPITombstone(t storage.SessionTombstone) *lifecycle.Tombstone {
	return &lifecycle.Tombstone{
		SessionID:    t.SessionID,
		BusinessLine: t.BusinessLine,
		Reason:       t.Reason,
		RequestID:    t.RequestID,
		RequestedAt:  t.RequestedAt,
		CompletedAt:  t.CompletedAt,
	}
}

func toSPIEndUser(b *lifecycle.EndUserTombstone) storage.EndUserTombstone {
	if b == nil {
		return storage.EndUserTombstone{}
	}
	return storage.EndUserTombstone{
		BusinessLine: b.BusinessLine,
		EndUser:      b.EndUser,
		RequestID:    b.RequestID,
		RequestedAt:  b.RequestedAt,
		Sealed:       b.Sealed,
		Sessions:     slices.Clone(b.Sessions),
		Revision:     b.Revision,
		CompletedAt:  b.CompletedAt,
		ExpiresAt:    b.ExpiresAt,
	}
}

func fromSPIEndUser(b storage.EndUserTombstone) *lifecycle.EndUserTombstone {
	return &lifecycle.EndUserTombstone{
		BusinessLine: b.BusinessLine,
		EndUser:      b.EndUser,
		RequestID:    b.RequestID,
		RequestedAt:  b.RequestedAt,
		Sealed:       b.Sealed,
		Sessions:     slices.Clone(b.Sessions),
		Revision:     b.Revision,
		CompletedAt:  b.CompletedAt,
		ExpiresAt:    b.ExpiresAt,
	}
}

func (d *spiDeletionBridge) ConfirmCreationReplay(ctx context.Context, sessionID string) error {
	if d.lifecycle != nil {
		return mapSPIStorageErr(d.lifecycle.ConfirmCreationReplay(ctx, sessionID))
	}
	gone, err := d.core.Deleted(ctx, sessionID)
	if err != nil {
		return mapSPIStorageErr(err)
	}
	if gone {
		return lifecycle.ErrGone
	}
	return nil
}

func (d *spiDeletionBridge) WithdrawCreation(ctx context.Context, t *lifecycle.Tombstone) (bool, error) {
	if d.lifecycle != nil {
		ok, err := d.lifecycle.WithdrawCreation(ctx, toSPITombstone(t))
		return ok, mapSPIStorageErr(err)
	}
	if err := d.core.MarkDeleted(ctx, t.SessionID, t.BusinessLine, t.Reason, t.RequestID); err != nil {
		return false, mapSPIStorageErr(err)
	}
	return true, nil
}

func (d *spiDeletionBridge) Mark(ctx context.Context, t *lifecycle.Tombstone) (bool, error) {
	var (
		marked bool
		err    error
	)
	if d.lifecycle != nil {
		marked, err = d.lifecycle.MarkTombstone(ctx, toSPITombstone(t))
	} else {
		err = d.core.MarkDeleted(ctx, t.SessionID, t.BusinessLine, t.Reason, t.RequestID)
		marked = err == nil
	}
	if err != nil {
		return false, mapSPIStorageErr(err)
	}
	if marked && d.bus != nil {
		_ = d.bus.Publish(ctx, eventbus.TopicDeletions, t.SessionID)
		_ = d.bus.Publish(ctx, eventbus.TopicAuthority, "ses:"+t.SessionID)
	}
	return marked, nil
}

func (d *spiDeletionBridge) Get(ctx context.Context, sessionID string) (*lifecycle.Tombstone, error) {
	if d.lifecycle != nil {
		t, err := d.lifecycle.GetTombstone(ctx, sessionID)
		if err != nil {
			return nil, mapSPIStorageErr(err)
		}
		return fromSPITombstone(t), nil
	}
	gone, err := d.core.Deleted(ctx, sessionID)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	if !gone {
		return nil, lifecycle.ErrNotFound
	}
	return &lifecycle.Tombstone{SessionID: sessionID}, nil
}

func (d *spiDeletionBridge) Complete(ctx context.Context, sessionID string, at time.Time) error {
	if d.lifecycle == nil {
		return storage.ErrUnsupported
	}
	return mapSPIStorageErr(d.lifecycle.CompleteDeletion(ctx, sessionID, at))
}

func (d *spiDeletionBridge) Pending(ctx context.Context, limit int) ([]string, error) {
	if d.lifecycle == nil {
		return nil, nil
	}
	ids, err := d.lifecycle.PendingDeletions(ctx, limit)
	return ids, mapSPIStorageErr(err)
}

func (d *spiDeletionBridge) CreateRequest(ctx context.Context, r *lifecycle.Request) error {
	if d.lifecycle == nil {
		return storage.ErrUnsupported
	}
	return mapSPIStorageErr(d.lifecycle.CreateDeletionRequest(ctx, storage.DeletionRequest{
		ID:           r.ID,
		BusinessLine: r.BusinessLine,
		CreatedAt:    r.CreatedAt,
		Sessions:     r.Sessions,
		Completed:    r.Completed,
	}))
}

func (d *spiDeletionBridge) Request(ctx context.Context, id string) (*lifecycle.Request, error) {
	if d.lifecycle == nil {
		return nil, storage.ErrUnsupported
	}
	r, err := d.lifecycle.GetDeletionRequest(ctx, id)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	return &lifecycle.Request{
		ID:           r.ID,
		BusinessLine: r.BusinessLine,
		CreatedAt:    r.CreatedAt,
		Sessions:     r.Sessions,
		Completed:    r.Completed,
	}, nil
}

func (d *spiDeletionBridge) MarkEndUser(ctx context.Context, b *lifecycle.EndUserTombstone) (*lifecycle.EndUserTombstone, error) {
	if d.lifecycle != nil {
		out, err := d.lifecycle.MarkEndUser(ctx, toSPIEndUser(b))
		if err != nil {
			return nil, mapSPIStorageErr(err)
		}
		if d.bus != nil && b.EndUser != "" {
			_ = d.bus.Publish(ctx, eventbus.TopicAuthority, "eu:"+b.EndUser)
		}
		return fromSPIEndUser(out), nil
	}
	if err := d.core.MarkEndUserDeleted(ctx, b.BusinessLine, b.EndUser, "", b.RequestID); err != nil {
		return nil, mapSPIStorageErr(err)
	}
	if d.bus != nil && b.EndUser != "" {
		_ = d.bus.Publish(ctx, eventbus.TopicAuthority, "eu:"+b.EndUser)
	}
	return b, nil
}

func (d *spiDeletionBridge) GetEndUser(ctx context.Context, businessLine, endUser string) (*lifecycle.EndUserTombstone, error) {
	if d.lifecycle != nil {
		out, err := d.lifecycle.GetEndUser(ctx, businessLine, endUser)
		if err != nil {
			return nil, mapSPIStorageErr(err)
		}
		return fromSPIEndUser(out), nil
	}
	gone, err := d.core.EndUserDeleted(ctx, businessLine, endUser)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	if !gone {
		return nil, lifecycle.ErrNotFound
	}
	return &lifecycle.EndUserTombstone{BusinessLine: businessLine, EndUser: endUser}, nil
}

func (d *spiDeletionBridge) AddEndUserSessions(ctx context.Context, b *lifecycle.EndUserTombstone, sids []string) error {
	if d.lifecycle == nil {
		return storage.ErrUnsupported
	}
	return mapSPIStorageErr(d.lifecycle.AddEndUserSessions(ctx, toSPIEndUser(b), sids))
}

func (d *spiDeletionBridge) SealEndUser(ctx context.Context, b *lifecycle.EndUserTombstone) error {
	if d.lifecycle == nil {
		return storage.ErrUnsupported
	}
	return mapSPIStorageErr(d.lifecycle.SealEndUser(ctx, toSPIEndUser(b)))
}

func (d *spiDeletionBridge) PendingEndUsers(ctx context.Context, limit int) ([]*lifecycle.EndUserTombstone, error) {
	if d.lifecycle == nil {
		return nil, nil
	}
	rows, err := d.lifecycle.PendingEndUsers(ctx, limit)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	out := make([]*lifecycle.EndUserTombstone, len(rows))
	for i, r := range rows {
		out[i] = fromSPIEndUser(r)
	}
	return out, nil
}

func (d *spiDeletionBridge) CompleteEndUser(ctx context.Context, b *lifecycle.EndUserTombstone, at, expires time.Time) error {
	if d.lifecycle == nil {
		return storage.ErrUnsupported
	}
	return mapSPIStorageErr(d.lifecycle.CompleteEndUser(ctx, toSPIEndUser(b), at, expires))
}

func (d *spiDeletionBridge) PruneEndUsers(ctx context.Context, now time.Time, limit int, cleanup func(context.Context, string, string) error) error {
	if d.lifecycle == nil {
		return nil
	}
	return mapSPIStorageErr(d.lifecycle.PruneEndUsers(ctx, now, limit, cleanup))
}

// --- Zero-fallback OutboxStore bridge ---

type spiOutboxBridge struct {
	core       storage.OutboxStore
	maintainer storage.OutboxMaintainer
	bus        eventbus.Bus
}

func (o spiOutboxBridge) List(ctx context.Context, businessLine string) ([]outbox.Envelope, error) {
	rows, err := o.core.List(ctx, businessLine)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	out := make([]outbox.Envelope, len(rows))
	for i, e := range rows {
		out[i] = fromSPIEnvelope(e)
	}
	return out, nil
}

func (o spiOutboxBridge) DeleteSession(ctx context.Context, sessionID string) error {
	return mapSPIStorageErr(o.core.DeleteSession(ctx, sessionID))
}

func (o spiOutboxBridge) Read(ctx context.Context, req outbox.Request) (outbox.Page, error) {
	kinds := make([]string, len(req.Kinds))
	for i, k := range req.Kinds {
		kinds[i] = string(k)
	}
	page, err := o.core.Read(ctx, req.BusinessLine, req.After, kinds, req.Limit)
	if err != nil {
		return outbox.Page{}, mapSPIStorageErr(err)
	}
	out := outbox.Page{
		Events: make([]outbox.Envelope, len(page.Events)),
		Next:   page.NextCursor,
	}
	for i, e := range page.Events {
		out.Events[i] = fromSPIEnvelope(e)
	}
	return out, nil
}

func (o spiOutboxBridge) Head(ctx context.Context, req outbox.Request) (string, error) {
	page, err := o.Read(ctx, req)
	if err != nil {
		return "", err
	}
	return page.Next, nil
}

func (o spiOutboxBridge) Subscribe(_ string) (<-chan struct{}, func()) {
	// External backends rely on EventBus wakeups or httpapi's OutboxRecheck
	// timer for liveness; never maintain a hidden in-process memoutbox mirror.
	ch := make(chan struct{})
	return ch, func() {}
}

func (o spiOutboxBridge) Maintain(ctx context.Context, clk clock.Clock, batch int) error {
	if o.maintainer == nil {
		return nil
	}
	now := time.Now()
	if clk != nil {
		now = clk.Now()
	}
	return mapSPIStorageErr(o.maintainer.Maintain(ctx, now, batch))
}

func (o spiOutboxBridge) Stats(ctx context.Context) (outbox.Stats, error) {
	if o.maintainer == nil {
		return outbox.Stats{}, nil
	}
	st, err := o.maintainer.Stats(ctx)
	if err != nil {
		return outbox.Stats{}, mapSPIStorageErr(err)
	}
	return outbox.Stats{
		WatermarkLag:      st.WatermarkLag,
		OldestTransaction: st.OldestTransaction,
		Rows:              st.Rows,
		Bytes:             st.Bytes,
	}, nil
}

// Keep json import used in companion bridge file if refactored; verify compiler satisfaction.
var _ = json.Valid
