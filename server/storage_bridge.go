package server

import (
	"context"
	"errors"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// bridgeExternalStorage adapts any third-party spi/storage.Backend (which cannot
// import internal/kernel/*) into a complete wiring.Stores object graph.
// Built-in backends implement WiringStores() directly for zero-overhead fast paths.
func bridgeExternalStorage(backend storage.Backend, clk clock.Clock) wiring.Stores {
	if clk == nil {
		clk = clock.Real{}
	}
	base := wiring.Memory(clk)
	core := backend.CoreStores()
	bus := backend.EventBus()
	if bus == nil {
		bus = base.EventBus
	}
	base.EventBus = bus
	base.IsUnavailable = backend.IsUnavailable

	var delStore lifecycle.Deletions = base.Deletions
	if core.Deletions != nil {
		delStore = &spiDeletionBridge{
			fallback: base.Deletions,
			core:     core.Deletions,
			bus:      bus,
		}
		base.Deletions = delStore
	}
	if core.Log != nil {
		base.Log = spiEventLogBridge{core: core.Log}
	}
	if core.Waking != nil {
		base.Waking = spiWakingLogBridge{core: core.Waking}
	}
	if core.Queue != nil {
		base.Queue = spiWorkQueueBridge{core: core.Queue}
	}
	if core.Outbox != nil {
		base.Outbox = spiOutboxBridge{core: core.Outbox, fallback: base.Outbox}
	}
	if core.SessionTx != nil {
		base.ExecutionTxFactory = func(sessBase *session.Store) service.ExecutionTransaction {
			return func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
				return core.SessionTx.RunSessionTx(ctx, toSPIScope(scope), func(txCtx context.Context, tx storage.TxStores) error {
					st := *sessBase.TransactionView()
					if tx.Log != nil {
						st.Log = spiEventLogBridge{core: tx.Log}
					} else {
						st.Log = base.Log
					}
					if tx.Waking != nil {
						st.Waking = spiWakingLogBridge{core: tx.Waking}
					} else {
						st.Waking = base.Waking
					}
					st.Deletions = delStore
					if sessBase.Snapshots != nil {
						st.Snapshots = base.Snapshots
					} else {
						st.Snapshots = nil
					}
					exec := service.ExecutionStores{
						Store:        &st,
						Proposals:    base.ProposalReceipts,
						Effects:      base.Effects,
						Summaries:    base.Summaries,
						Interactions: base.Interactions,
					}
					if err := fn(txCtx, exec); err != nil {
						return err
					}
					return wiring.CheckTombstone(txCtx, delStore, scope.SessionID)
				})
			}
		}
	}
	return base
}

func mapSPIStorageErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, storage.ErrConflict):
		return errors.Join(eventlog.ErrConflict, err)
	case errors.Is(err, storage.ErrGone):
		return errors.Join(lifecycle.ErrGone, effect.ErrDeleted, err)
	case errors.Is(err, storage.ErrNotFound):
		return errors.Join(lifecycle.ErrNotFound, effect.ErrNotFound, err)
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

type spiDeletionBridge struct {
	fallback lifecycle.Deletions
	core     storage.DeletionStore
	bus      eventbus.Bus
}

func (d *spiDeletionBridge) ConfirmCreationReplay(ctx context.Context, sessionID string) error {
	if gone, err := d.core.Deleted(ctx, sessionID); err != nil {
		return mapSPIStorageErr(err)
	} else if gone {
		return lifecycle.ErrGone
	}
	return d.fallback.ConfirmCreationReplay(ctx, sessionID)
}

func (d *spiDeletionBridge) WithdrawCreation(ctx context.Context, t *lifecycle.Tombstone) (bool, error) {
	if err := d.core.MarkDeleted(ctx, t.SessionID, t.BusinessLine, t.Reason, t.RequestID); err != nil {
		return false, mapSPIStorageErr(err)
	}
	return d.fallback.WithdrawCreation(ctx, t)
}

func (d *spiDeletionBridge) Mark(ctx context.Context, t *lifecycle.Tombstone) (bool, error) {
	if err := d.core.MarkDeleted(ctx, t.SessionID, t.BusinessLine, t.Reason, t.RequestID); err != nil {
		return false, mapSPIStorageErr(err)
	}
	if d.bus != nil {
		_ = d.bus.Publish(ctx, eventbus.TopicDeletions, t.SessionID)
		_ = d.bus.Publish(ctx, eventbus.TopicAuthority, "ses:"+t.SessionID)
	}
	return d.fallback.Mark(ctx, t)
}

func (d *spiDeletionBridge) Get(ctx context.Context, sessionID string) (*lifecycle.Tombstone, error) {
	gone, err := d.core.Deleted(ctx, sessionID)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	if !gone {
		return nil, lifecycle.ErrNotFound
	}
	t, err := d.fallback.Get(ctx, sessionID)
	if err == nil {
		return t, nil
	}
	return &lifecycle.Tombstone{SessionID: sessionID}, nil
}

func (d *spiDeletionBridge) Complete(ctx context.Context, sessionID string, at time.Time) error {
	return d.fallback.Complete(ctx, sessionID, at)
}

func (d *spiDeletionBridge) Pending(ctx context.Context, limit int) ([]string, error) {
	return d.fallback.Pending(ctx, limit)
}

func (d *spiDeletionBridge) CreateRequest(ctx context.Context, r *lifecycle.Request) error {
	return d.fallback.CreateRequest(ctx, r)
}

func (d *spiDeletionBridge) Request(ctx context.Context, id string) (*lifecycle.Request, error) {
	return d.fallback.Request(ctx, id)
}

func (d *spiDeletionBridge) MarkEndUser(ctx context.Context, b *lifecycle.EndUserTombstone) (*lifecycle.EndUserTombstone, error) {
	if err := d.core.MarkEndUserDeleted(ctx, b.BusinessLine, b.EndUser, "", b.RequestID); err != nil {
		return nil, mapSPIStorageErr(err)
	}
	if d.bus != nil && b.EndUser != "" {
		_ = d.bus.Publish(ctx, eventbus.TopicAuthority, "eu:"+b.EndUser)
	}
	return d.fallback.MarkEndUser(ctx, b)
}

func (d *spiDeletionBridge) GetEndUser(ctx context.Context, businessLine, endUser string) (*lifecycle.EndUserTombstone, error) {
	gone, err := d.core.EndUserDeleted(ctx, businessLine, endUser)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	if !gone {
		return nil, lifecycle.ErrNotFound
	}
	b, err := d.fallback.GetEndUser(ctx, businessLine, endUser)
	if err == nil {
		return b, nil
	}
	return &lifecycle.EndUserTombstone{BusinessLine: businessLine, EndUser: endUser}, nil
}

func (d *spiDeletionBridge) AddEndUserSessions(ctx context.Context, b *lifecycle.EndUserTombstone, sids []string) error {
	return d.fallback.AddEndUserSessions(ctx, b, sids)
}

func (d *spiDeletionBridge) SealEndUser(ctx context.Context, b *lifecycle.EndUserTombstone) error {
	return d.fallback.SealEndUser(ctx, b)
}

func (d *spiDeletionBridge) PendingEndUsers(ctx context.Context, limit int) ([]*lifecycle.EndUserTombstone, error) {
	return d.fallback.PendingEndUsers(ctx, limit)
}

func (d *spiDeletionBridge) CompleteEndUser(ctx context.Context, b *lifecycle.EndUserTombstone, at, expires time.Time) error {
	return d.fallback.CompleteEndUser(ctx, b, at, expires)
}

func (d *spiDeletionBridge) PruneEndUsers(ctx context.Context, now time.Time, limit int, cleanup func(context.Context, string, string) error) error {
	return d.fallback.PruneEndUsers(ctx, now, limit, cleanup)
}

type spiOutboxBridge struct {
	core     storage.OutboxStore
	fallback outbox.Store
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

func (o spiOutboxBridge) Subscribe(businessLine string) (<-chan struct{}, func()) {
	return o.fallback.Subscribe(businessLine)
}

func (o spiOutboxBridge) Maintain(ctx context.Context, clk clock.Clock, batch int) error {
	return o.fallback.Maintain(ctx, clk, batch)
}

func (o spiOutboxBridge) Stats(ctx context.Context) (outbox.Stats, error) {
	return o.fallback.Stats(ctx)
}
