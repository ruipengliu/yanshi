package wiring

import (
	"context"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

type routedDir struct{ r *storeRouter }

var _ node.Directory = routedDir{}

func (x routedDir) SetOffline(ctx context.Context, endUser, nodeID string, gen uint64) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Dir.SetOffline(ctx, endUser, nodeID, gen)
	})
}

func (x routedDir) Get(ctx context.Context, endUser, nodeID string) (*node.Info, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (*node.Info, error) {
		return s.Dir.Get(ctx, endUser, nodeID)
	})
}

func (x routedDir) List(ctx context.Context, scope node.Scope) ([]*node.Info, error) {
	return routeValue(ctx, x.r, shard.EndUser, scope.EndUser, func(ctx context.Context, s *Stores) ([]*node.Info, error) {
		return s.Dir.List(ctx, scope)
	})
}

func (x routedDir) DeleteScope(ctx context.Context, scope node.Scope) ([]string, error) {
	return routeValue(ctx, x.r, shard.EndUser, scope.EndUser, func(ctx context.Context, s *Stores) ([]string, error) {
		return s.Dir.DeleteScope(ctx, scope)
	})
}

func (x routedDir) Register(ctx context.Context, info node.Info) (string, uint64, error) {
	return routePair(ctx, x.r, shard.EndUser, info.Scope.EndUser, func(ctx context.Context, s *Stores) (string, uint64, error) {
		return s.Dir.Register(ctx, info)
	})
}

type routedInbox struct{ r *storeRouter }

var _ node.Inbox = routedInbox{}

func (x routedInbox) Put(ctx context.Context, endUser, nodeID string, inv *v2.Invoke) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Inbox.Put(ctx, endUser, nodeID, inv)
	})
}

func (x routedInbox) PutItem(ctx context.Context, endUser, nodeID string, inv *v2.InboxItem) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Inbox.PutItem(ctx, endUser, nodeID, inv)
	})
}

func (x routedInbox) Remove(ctx context.Context, endUser, nodeID, callID string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Inbox.Remove(ctx, endUser, nodeID, callID)
	})
}

func (x routedInbox) RemoveAndDropEmptyVersion(ctx context.Context, endUser, nodeID, callID string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Inbox.RemoveAndDropEmptyVersion(ctx, endUser, nodeID, callID)
	})
}

func (x routedInbox) Pending(ctx context.Context, endUser, nodeID string) ([]*v2.Invoke, uint64, error) {
	return routePair(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*v2.Invoke, uint64, error) {
		return s.Inbox.Pending(ctx, endUser, nodeID)
	})
}

func (x routedInbox) PendingItems(ctx context.Context, endUser, nodeID string) ([]*v2.InboxItem, uint64, error) {
	return routePair(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*v2.InboxItem, uint64, error) {
		return s.Inbox.PendingItems(ctx, endUser, nodeID)
	})
}

func (x routedInbox) Wait(ctx context.Context, endUser, nodeID string, version uint64) error {
	s, err := x.r.pick(ctx, shard.EndUser, endUser)
	if err != nil {
		return err
	}
	return s.Inbox.Wait(ctx, endUser, nodeID, version)
}

type routedLedger struct{ r *storeRouter }

var _ sandbox.ContextLedger = routedLedger{}

func (x routedLedger) Get(sessionID, callID string) (*nodesdk.Record, error) {
	return x.GetContext(context.Background(), sessionID, callID)
}

func (x routedLedger) GetContext(ctx context.Context, sessionID, callID string) (*nodesdk.Record, error) {
	s, err := x.r.pick(ctx, shard.SessionData, sessionID)
	if err != nil {
		return nil, err
	}
	if cl, ok := s.Ledger.(sandbox.ContextLedger); ok {
		return cl.GetContext(ctx, sessionID, callID)
	}
	return s.Ledger.Get(sessionID, callID)
}

func (x routedLedger) ClaimStarted(sessionID, callID string, rec *nodesdk.Record) (bool, *nodesdk.Record, error) {
	return x.ClaimStartedContext(context.Background(), sessionID, callID, rec)
}

func (x routedLedger) ClaimStartedContext(ctx context.Context, sessionID, callID string, rec *nodesdk.Record) (bool, *nodesdk.Record, error) {
	s, err := x.r.pick(ctx, shard.SessionData, sessionID)
	if err != nil {
		return false, nil, err
	}
	if cl, ok := s.Ledger.(sandbox.ContextLedger); ok {
		return cl.ClaimStartedContext(ctx, sessionID, callID, rec)
	}
	return s.Ledger.ClaimStarted(sessionID, callID, rec)
}

func (x routedLedger) CompleteStarted(sessionID, callID string, record *nodesdk.Record) error {
	return x.CompleteStartedContext(context.Background(), sessionID, callID, record)
}

func (x routedLedger) CompleteStartedContext(ctx context.Context, sessionID, callID string, record *nodesdk.Record) error {
	s, err := x.r.pick(ctx, shard.SessionData, sessionID)
	if err != nil {
		return err
	}
	if cl, ok := s.Ledger.(sandbox.ContextLedger); ok {
		return cl.CompleteStartedContext(ctx, sessionID, callID, record)
	}
	return s.Ledger.CompleteStarted(sessionID, callID, record)
}

func (x routedLedger) Put(sessionID, callID string, record *nodesdk.Record) error {
	return x.PutContext(context.Background(), sessionID, callID, record)
}

func (x routedLedger) PutContext(ctx context.Context, sessionID, callID string, record *nodesdk.Record) error {
	s, err := x.r.pick(ctx, shard.SessionData, sessionID)
	if err != nil {
		return err
	}
	if cl, ok := s.Ledger.(sandbox.ContextLedger); ok {
		return cl.PutContext(ctx, sessionID, callID, record)
	}
	return s.Ledger.Put(sessionID, callID, record)
}

func (x routedLedger) Forget(sessionID string) error {
	return x.ForgetContext(context.Background(), sessionID)
}

func (x routedLedger) ForgetContext(ctx context.Context, sessionID string) error {
	s, err := x.r.pick(ctx, shard.SessionData, sessionID)
	if err != nil {
		return err
	}
	return sandbox.ForgetWithContext(ctx, s.Ledger, sessionID)
}

func (x routedLedger) HasSession(sessionID string) (bool, error) {
	return x.HasSessionContext(context.Background(), sessionID)
}

func (x routedLedger) HasSessionContext(ctx context.Context, sessionID string) (bool, error) {
	s, err := x.r.pick(ctx, shard.SessionData, sessionID)
	if err != nil {
		return false, err
	}
	return sandbox.HasSessionWithContext(ctx, s.Ledger, sessionID)
}

type routedActivity struct{ r *storeRouter }

var _ sandbox.Activity = routedActivity{}

func (x routedActivity) Touch(ctx context.Context, sessionID string, at time.Time) error {
	return routeErr(ctx, x.r, shard.SessionData, sandbox.SessionOf(sessionID), func(ctx context.Context, s *Stores) error {
		return s.Activity.Touch(ctx, sessionID, at)
	})
}

func (x routedActivity) Delete(ctx context.Context, sessionID string) error {
	return routeErr(ctx, x.r, shard.SessionData, sandbox.SessionOf(sessionID), func(ctx context.Context, s *Stores) error {
		return s.Activity.Delete(ctx, sessionID)
	})
}

func (x routedActivity) DeleteIfIdle(ctx context.Context, sessionID string, notAfter time.Time) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sandbox.SessionOf(sessionID), func(ctx context.Context, s *Stores) (bool, error) {
		return s.Activity.DeleteIfIdle(ctx, sessionID, notAfter)
	})
}

type routedArtifactMeta struct{ r *storeRouter }

var _ artifact.MetaStore = routedArtifactMeta{}

func (x routedArtifactMeta) Get(ctx context.Context, sessionID, id string) (*artifact.Meta, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (*artifact.Meta, error) {
		return s.ArtifactMeta.Get(ctx, sessionID, id)
	})
}

func (x routedArtifactMeta) List(ctx context.Context, sessionID string) ([]*artifact.Meta, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) ([]*artifact.Meta, error) {
		return s.ArtifactMeta.List(ctx, sessionID)
	})
}

func (x routedArtifactMeta) Delete(ctx context.Context, sessionID, id string) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.ArtifactMeta.Delete(ctx, sessionID, id)
	})
}

func (x routedArtifactMeta) Create(ctx context.Context, m *artifact.Meta) error {
	return routeErr(ctx, x.r, shard.SessionData, m.SessionID, func(ctx context.Context, s *Stores) error {
		return s.ArtifactMeta.Create(ctx, m)
	})
}

func (x routedArtifactMeta) BlockSession(ctx context.Context, sid string, at time.Time) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.ArtifactMeta.BlockSession(ctx, sid, at)
	})
}

func (x routedArtifactMeta) Lookup(ctx context.Context, id string) (*artifact.Meta, error) {
	return routeValue(ctx, x.r, shard.Object, id, func(ctx context.Context, s *Stores) (*artifact.Meta, error) {
		return s.ArtifactMeta.Lookup(ctx, id)
	})
}

type routedPresence struct{ r *storeRouter }

var _ presence.Store = routedPresence{}

func (x routedPresence) Touch(ctx context.Context, sessionID, connID string, expires time.Time) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Presence.Touch(ctx, sessionID, connID, expires)
	})
}

func (x routedPresence) Remove(ctx context.Context, sessionID, connID string) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Presence.Remove(ctx, sessionID, connID)
	})
}

func (x routedPresence) List(ctx context.Context, sessionID string, now time.Time) ([]*presence.Entry, uint64, error) {
	return routePair(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) ([]*presence.Entry, uint64, error) {
		return s.Presence.List(ctx, sessionID, now)
	})
}

func (x routedPresence) Wait(ctx context.Context, sessionID string, version uint64) error {
	s, err := x.r.pick(ctx, shard.SessionData, sessionID)
	if err != nil {
		return err
	}
	return s.Presence.Wait(ctx, sessionID, version)
}

func (x routedPresence) DeleteSession(ctx context.Context, sessionID string) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Presence.DeleteSession(ctx, sessionID)
	})
}

func (x routedPresence) Put(ctx context.Context, e *presence.Entry) error {
	return routeErr(ctx, x.r, shard.SessionData, e.SessionID, func(ctx context.Context, s *Stores) error {
		return s.Presence.Put(ctx, e)
	})
}

func (x routedPresence) RenewCall(ctx context.Context, sessionID, streamID string, now time.Time) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Presence.RenewCall(ctx, sessionID, streamID, now)
	})
}

func (x routedPresence) LockExpiredCall(ctx context.Context, sessionID, streamID string, now time.Time) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Presence.LockExpiredCall(ctx, sessionID, streamID, now)
	})
}

type routedPush struct{ r *storeRouter }

var _ notify.Registry = routedPush{}

func (x routedPush) Touch(ctx context.Context, businessLine, endUser, deviceID string, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Push.Touch(ctx, businessLine, endUser, deviceID, at)
	})
}

func (x routedPush) List(ctx context.Context, businessLine, endUser string) ([]*notify.Device, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*notify.Device, error) {
		return s.Push.List(ctx, businessLine, endUser)
	})
}

func (x routedPush) RejectToken(ctx context.Context, d notify.Device) error {
	return routeErr(ctx, x.r, shard.EndUser, d.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Push.RejectToken(ctx, d)
	})
}

func (x routedPush) Unregister(ctx context.Context, businessLine, endUser, deviceID string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Push.Unregister(ctx, businessLine, endUser, deviceID)
	})
}

func (x routedPush) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Push.DeleteEndUser(ctx, businessLine, endUser)
	})
}

func (x routedPush) Register(ctx context.Context, d *notify.Device, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, d.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Push.Register(ctx, d, at)
	})
}
