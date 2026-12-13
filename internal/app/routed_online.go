package app

import (
	"context"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/consent"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/inputindex"
	"yanshi/internal/interaction"
	"yanshi/internal/lifecycle"
	"yanshi/internal/memory"
	"yanshi/internal/node"
	"yanshi/internal/notify"
	"yanshi/internal/outbox"
	"yanshi/internal/presence"
	"yanshi/internal/revocation"
	"yanshi/internal/sandbox"
	"yanshi/internal/session"
	"yanshi/internal/shard"
	"yanshi/internal/summary"
	"yanshi/internal/usage"
	"yanshi/sdk/nodesdk"
)

// 普通在线调用的选片和存储操作共用一次超时，归属校验仍由底层负责。
// 长等待沿用调用方的期限，无上下文的沙箱账本也单独选片。
func routeErr(ctx context.Context, r *storeRouter, kind shard.Kind, key string, call func(context.Context, *Stores) error) error {
	ctx, cancel := r.attempt(ctx)
	defer cancel()
	s, err := r.pick(ctx, kind, key)
	if err != nil {
		return err
	}
	return call(ctx, s)
}

func routeValue[T any](ctx context.Context, r *storeRouter, kind shard.Kind, key string, call func(context.Context, *Stores) (T, error)) (T, error) {
	ctx, cancel := r.attempt(ctx)
	defer cancel()
	s, err := r.pick(ctx, kind, key)
	if err != nil {
		var zero T
		return zero, err
	}
	return call(ctx, s)
}

func routePair[T, U any](ctx context.Context, r *storeRouter, kind shard.Kind, key string, call func(context.Context, *Stores) (T, U, error)) (T, U, error) {
	ctx, cancel := r.attempt(ctx)
	defer cancel()
	s, err := r.pick(ctx, kind, key)
	if err != nil {
		var first T
		var second U
		return first, second, err
	}
	return call(ctx, s)
}

type routedLog struct{ r *storeRouter }

var _ eventlog.Log = routedLog{}

func (x routedLog) Append(ctx context.Context, sessionID string, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (uint64, error) {
		return s.Log.Append(ctx, sessionID, expectedSeq, envelopes, events...)
	})
}

func (x routedLog) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v1.Event, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) ([]*v1.Event, error) {
		return s.Log.Read(ctx, sessionID, after, limit)
	})
}

func (x routedLog) Wait(ctx context.Context, sessionID string, after uint64) (uint64, error) {
	s, err := x.r.pick(ctx, shard.SessionData, sessionID)
	if err != nil {
		return 0, err
	}
	return s.Log.Wait(ctx, sessionID, after)
}

func (x routedLog) Delete(ctx context.Context, sessionID string) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Log.Delete(ctx, sessionID)
	})
}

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

func (x routedInbox) Put(ctx context.Context, endUser, nodeID string, inv *v1.Invoke) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Inbox.Put(ctx, endUser, nodeID, inv)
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

func (x routedInbox) Pending(ctx context.Context, endUser, nodeID string) ([]*v1.Invoke, uint64, error) {
	return routePair(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*v1.Invoke, uint64, error) {
		return s.Inbox.Pending(ctx, endUser, nodeID)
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

var _ sandbox.Ledger = routedLedger{}

func (x routedLedger) Get(sessionID, callID string) (*nodesdk.Record, error) {
	s, err := x.r.pick(context.Background(), shard.SessionData, sessionID)
	if err != nil {
		return nil, err
	}
	return s.Ledger.Get(sessionID, callID)
}

func (x routedLedger) Put(sessionID, callID string, record *nodesdk.Record) error {
	s, err := x.r.pick(context.Background(), shard.SessionData, sessionID)
	if err != nil {
		return err
	}
	return s.Ledger.Put(sessionID, callID, record)
}

func (x routedLedger) Forget(sessionID string) error {
	s, err := x.r.pick(context.Background(), shard.SessionData, sessionID)
	if err != nil {
		return err
	}
	return s.Ledger.Forget(sessionID)
}

func (x routedLedger) HasSession(sessionID string) (bool, error) {
	s, err := x.r.pick(context.Background(), shard.SessionData, sessionID)
	if err != nil {
		return false, err
	}
	return s.Ledger.HasSession(sessionID)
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

type routedIndex struct{ r *storeRouter }

var _ lifecycle.Index = routedIndex{}

func (x routedIndex) Put(ctx context.Context, entry *lifecycle.Session) (bool, error) {
	return routeValue(ctx, x.r, shard.EndUser, entry.EndUser, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Index.Put(ctx, entry)
	})
}

func (x routedIndex) LookupSession(ctx context.Context, id string) (*lifecycle.Session, error) {
	return routeValue(ctx, x.r, shard.SessionIndex, id, func(ctx context.Context, s *Stores) (*lifecycle.Session, error) {
		return s.Index.LookupSession(ctx, id)
	})
}

func (x routedIndex) Get(ctx context.Context, endUser, id string) (*lifecycle.Session, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (*lifecycle.Session, error) {
		return s.Index.Get(ctx, endUser, id)
	})
}

func (x routedIndex) Delete(ctx context.Context, endUser, id string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Index.Delete(ctx, endUser, id)
	})
}

func (x routedIndex) ListStable(ctx context.Context, businessLine, endUser, cursor string, limit int) ([]*lifecycle.Session, string, error) {
	return routePair(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*lifecycle.Session, string, error) {
		return s.Index.ListStable(ctx, businessLine, endUser, cursor, limit)
	})
}

func (x routedIndex) ListStableVisible(ctx context.Context, businessLine, endUser, cursor string, limit int) ([]*lifecycle.Session, string, error) {
	return routePair(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*lifecycle.Session, string, error) {
		return s.Index.ListStableVisible(ctx, businessLine, endUser, cursor, limit)
	})
}

func (x routedIndex) IDsOf(ctx context.Context, businessLine, endUser string) ([]string, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]string, error) {
		return s.Index.IDsOf(ctx, businessLine, endUser)
	})
}

func (x routedIndex) Touch(ctx context.Context, endUser, id string, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Index.Touch(ctx, endUser, id, at)
	})
}

func (x routedIndex) SetNextDue(ctx context.Context, endUser, id string, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Index.SetNextDue(ctx, endUser, id, at)
	})
}

func (x routedIndex) MarkClosed(ctx context.Context, endUser, id string, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Index.MarkClosed(ctx, endUser, id, at)
	})
}

type routedDeletions struct{ r *storeRouter }

var _ lifecycle.Deletions = routedDeletions{}

func (x routedDeletions) Get(ctx context.Context, sessionID string) (*lifecycle.Tombstone, error) {
	// 空 ID 不可能有合法删除记录；保留不存在的读语义，不把无效键送去任一分片。
	if sessionID == "" {
		return nil, lifecycle.ErrNotFound
	}
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (*lifecycle.Tombstone, error) {
		return s.Deletions.Get(ctx, sessionID)
	})
}

func (x routedDeletions) Complete(ctx context.Context, sessionID string, at time.Time) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Deletions.Complete(ctx, sessionID, at)
	})
}

func (x routedDeletions) Mark(ctx context.Context, t *lifecycle.Tombstone) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, t.SessionID, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Deletions.Mark(ctx, t)
	})
}

func (x routedDeletions) GetEndUser(ctx context.Context, businessLine, endUser string) (*lifecycle.EndUserTombstone, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (*lifecycle.EndUserTombstone, error) {
		return s.Deletions.GetEndUser(ctx, businessLine, endUser)
	})
}

func (x routedDeletions) MarkEndUser(ctx context.Context, b *lifecycle.EndUserTombstone) (*lifecycle.EndUserTombstone, error) {
	return routeValue(ctx, x.r, shard.EndUser, b.EndUser, func(ctx context.Context, s *Stores) (*lifecycle.EndUserTombstone, error) {
		return s.Deletions.MarkEndUser(ctx, b)
	})
}

func (x routedDeletions) SealEndUser(ctx context.Context, b *lifecycle.EndUserTombstone) error {
	return routeErr(ctx, x.r, shard.EndUser, b.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Deletions.SealEndUser(ctx, b)
	})
}

func (x routedDeletions) AddEndUserSessions(ctx context.Context, b *lifecycle.EndUserTombstone, ids []string) error {
	return routeErr(ctx, x.r, shard.EndUser, b.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Deletions.AddEndUserSessions(ctx, b, ids)
	})
}

func (x routedDeletions) CompleteEndUser(ctx context.Context, b *lifecycle.EndUserTombstone, at, expires time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, b.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Deletions.CompleteEndUser(ctx, b, at, expires)
	})
}

type routedMemories struct{ r *storeRouter }

var _ memory.Store = routedMemories{}

func (x routedMemories) Get(ctx context.Context, endUser, id string) (*memory.Memory, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (*memory.Memory, error) {
		return s.Memories.Get(ctx, endUser, id)
	})
}

func (x routedMemories) Delete(ctx context.Context, endUser, id string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.Delete(ctx, endUser, id)
	})
}

func (x routedMemories) ForgetChain(ctx context.Context, businessLine, endUser, id string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.ForgetChain(ctx, businessLine, endUser, id)
	})
}

func (x routedMemories) EraseCategory(ctx context.Context, businessLine, endUser string, category memory.Category) (int, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (int, error) {
		return s.Memories.EraseCategory(ctx, businessLine, endUser, category)
	})
}

func (x routedMemories) Count(ctx context.Context, businessLine, endUser string, at time.Time) (int, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (int, error) {
		return s.Memories.Count(ctx, businessLine, endUser, at)
	})
}

func (x routedMemories) List(ctx context.Context, endUser string, scopes []memory.Scope, at time.Time, limit int) ([]*memory.Memory, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*memory.Memory, error) {
		return s.Memories.List(ctx, endUser, scopes, at, limit)
	})
}

func (x routedMemories) ListBySource(ctx context.Context, businessLine, endUser string, sessions []string, at time.Time) ([]*memory.Memory, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*memory.Memory, error) {
		return s.Memories.ListBySource(ctx, businessLine, endUser, sessions, at)
	})
}

func (x routedMemories) Nearest(ctx context.Context, endUser string, scopes []memory.Scope, at time.Time, vec memory.Vector, limit int) ([]memory.Hit, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]memory.Hit, error) {
		return s.Memories.Nearest(ctx, endUser, scopes, at, vec, limit)
	})
}

func (x routedMemories) Supersede(ctx context.Context, endUser, id, by string, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.Supersede(ctx, endUser, id, by, at)
	})
}

func (x routedMemories) Purge(ctx context.Context, businessLine, endUser string, supersededBefore, expiredBefore time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.Purge(ctx, businessLine, endUser, supersededBefore, expiredBefore)
	})
}

func (x routedMemories) DeleteSessionForEndUser(ctx context.Context, endUser, sessionID string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.DeleteSessionForEndUser(ctx, endUser, sessionID)
	})
}

func (x routedMemories) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.DeleteEndUser(ctx, businessLine, endUser)
	})
}

func (x routedMemories) Accesses(ctx context.Context, endUser, owner string, since time.Time, limit int) ([]memory.Access, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]memory.Access, error) {
		return s.Memories.Accesses(ctx, endUser, owner, since, limit)
	})
}

func (x routedMemories) InternalAccesses(ctx context.Context, endUser, owner string, since time.Time, limit int) ([]memory.Access, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]memory.Access, error) {
		return s.Memories.InternalAccesses(ctx, endUser, owner, since, limit)
	})
}

func (x routedMemories) Put(ctx context.Context, m *memory.Memory, vec *memory.Vector) error {
	return routeErr(ctx, x.r, shard.EndUser, m.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.Put(ctx, m, vec)
	})
}

func (x routedMemories) Insert(ctx context.Context, m *memory.Memory, vec *memory.Vector) error {
	return routeErr(ctx, x.r, shard.EndUser, m.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.Insert(ctx, m, vec)
	})
}

func (x routedMemories) PutReplacing(ctx context.Context, m *memory.Memory, vec *memory.Vector, old *memory.Memory, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, m.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.PutReplacing(ctx, m, vec, old, at)
	})
}

func (x routedMemories) ReplaceWithExisting(ctx context.Context, old, replacement *memory.Memory, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, replacement.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Memories.ReplaceWithExisting(ctx, old, replacement, at)
	})
}

type routedGrants struct{ r *storeRouter }

var _ memory.Grants = routedGrants{}

func (x routedGrants) Get(ctx context.Context, endUser, id string) (*memory.Grant, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (*memory.Grant, error) {
		return s.Grants.Get(ctx, endUser, id)
	})
}

func (x routedGrants) Revoke(ctx context.Context, endUser, id string, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Grants.Revoke(ctx, endUser, id, at)
	})
}

func (x routedGrants) List(ctx context.Context, endUser, businessLine string) ([]*memory.Grant, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*memory.Grant, error) {
		return s.Grants.List(ctx, endUser, businessLine)
	})
}

func (x routedGrants) ToReader(ctx context.Context, endUser, to string) ([]*memory.Grant, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) ([]*memory.Grant, error) {
		return s.Grants.ToReader(ctx, endUser, to)
	})
}

func (x routedGrants) DeleteBusinessLine(ctx context.Context, endUser, businessLine string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Grants.DeleteBusinessLine(ctx, endUser, businessLine)
	})
}

func (x routedGrants) Create(ctx context.Context, g *memory.Grant) error {
	return routeErr(ctx, x.r, shard.EndUser, g.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Grants.Create(ctx, g)
	})
}

type routedSnapshots struct{ r *storeRouter }

var _ session.Snapshots = routedSnapshots{}

func (x routedSnapshots) Get(ctx context.Context, sessionID string) (*v1.SessionSnapshot, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (*v1.SessionSnapshot, error) {
		return s.Snapshots.Get(ctx, sessionID)
	})
}

func (x routedSnapshots) Delete(ctx context.Context, sessionID string) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Snapshots.Delete(ctx, sessionID)
	})
}

func (x routedSnapshots) Put(ctx context.Context, snap *v1.SessionSnapshot) error {
	return routeErr(ctx, x.r, shard.SessionData, snap.GetSessionId(), func(ctx context.Context, s *Stores) error {
		return s.Snapshots.Put(ctx, snap)
	})
}

type routedUsage struct{ r *storeRouter }

var _ usage.Store = routedUsage{}

func (x routedUsage) Record(ctx context.Context, e *usage.Entry) error {
	return routeErr(ctx, x.r, shard.EndUser, e.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Usage.Record(ctx, e)
	})
}

func (x routedUsage) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Usage.DeleteEndUser(ctx, businessLine, endUser)
	})
}

func (x routedUsage) AnonymizeEntry(ctx context.Context, endUser, id string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Usage.AnonymizeEntry(ctx, endUser, id)
	})
}

type routedTiers struct{ r *storeRouter }

var _ usage.TierStore = routedTiers{}

func (x routedTiers) Get(ctx context.Context, businessLine, endUser string) (string, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (string, error) {
		return s.Tiers.Get(ctx, businessLine, endUser)
	})
}

func (x routedTiers) Put(ctx context.Context, businessLine, endUser, tier string, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Tiers.Put(ctx, businessLine, endUser, tier, at)
	})
}

func (x routedTiers) Delete(ctx context.Context, businessLine, endUser string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Tiers.Delete(ctx, businessLine, endUser)
	})
}

type routedConsents struct{ r *storeRouter }

var _ consent.Store = routedConsents{}

func (x routedConsents) Get(ctx context.Context, businessLine, endUser string, kind consent.Kind) (time.Time, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (time.Time, error) {
		return s.Consents.Get(ctx, businessLine, endUser, kind)
	})
}

func (x routedConsents) GetAuthoritative(ctx context.Context, businessLine, endUser string, kind consent.Kind) (time.Time, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (time.Time, error) {
		return consent.GetAuthoritative(ctx, s.Consents, businessLine, endUser, kind)
	})
}

func (x routedConsents) Put(ctx context.Context, businessLine, endUser string, kind consent.Kind, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Consents.Put(ctx, businessLine, endUser, kind, at)
	})
}

func (x routedConsents) Delete(ctx context.Context, businessLine, endUser string, kind consent.Kind) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Consents.Delete(ctx, businessLine, endUser, kind)
	})
}

func (x routedConsents) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Consents.DeleteEndUser(ctx, businessLine, endUser)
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

type routedOutbox struct{ r *storeRouter }

var _ outbox.Store = routedOutbox{}

func (x routedOutbox) DeleteSession(ctx context.Context, sessionID string) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Outbox.DeleteSession(ctx, sessionID)
	})
}

type routedEffects struct{ r *storeRouter }

var _ effect.Effects = routedEffects{}

func (x routedEffects) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Effects.HasSession(ctx, sid)
	})
}

func (x routedEffects) Create(ctx context.Context, e effect.Effect) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, e.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.Create(ctx, e)
	})
}

func (x routedEffects) Get(ctx context.Context, key effect.Key) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.Get(ctx, key)
	})
}

func (x routedEffects) Approve(ctx context.Context, key effect.Key, proof effect.VerifiedApproval) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.Approve(ctx, key, proof)
	})
}

func (x routedEffects) MarkDispatchStarted(ctx context.Context, key effect.Key, d effect.Dispatch) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.MarkDispatchStarted(ctx, key, d)
	})
}

func (x routedEffects) ConsumeApproval(ctx context.Context, key effect.Key, proof effect.VerifiedApproval) error {
	return routeErr(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) error {
		return s.Effects.ConsumeApproval(ctx, key, proof)
	})
}

func (x routedEffects) RequestCancel(ctx context.Context, key effect.Key) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.RequestCancel(ctx, key)
	})
}

func (x routedEffects) RecordEvidence(ctx context.Context, ev effect.Evidence) (effect.Effect, bool, error) {
	return routePair(ctx, x.r, shard.SessionData, ev.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, bool, error) {
		return s.Effects.RecordEvidence(ctx, ev)
	})
}

func (x routedEffects) FinishReconcile(ctx context.Context, key effect.Key, claim int64, next time.Time) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.FinishReconcile(ctx, key, claim, next)
	})
}

func (x routedEffects) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Effects.DeleteSession(ctx, sid)
	})
}

type routedProposalReceipts struct{ r *storeRouter }

var _ effect.ProposalReceipts = routedProposalReceipts{}

func (x routedProposalReceipts) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.ProposalReceipts.HasSession(ctx, sid)
	})
}

func (x routedProposalReceipts) GetProposalReceipt(ctx context.Context, sid, id string) (effect.ProposalReceipt, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (effect.ProposalReceipt, error) {
		return s.ProposalReceipts.GetProposalReceipt(ctx, sid, id)
	})
}

func (x routedProposalReceipts) PutProposalReceipt(ctx context.Context, receipt effect.ProposalReceipt) (effect.ProposalReceipt, error) {
	return routeValue(ctx, x.r, shard.SessionData, receipt.SessionID, func(ctx context.Context, s *Stores) (effect.ProposalReceipt, error) {
		return s.ProposalReceipts.PutProposalReceipt(ctx, receipt)
	})
}

func (x routedProposalReceipts) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.ProposalReceipts.DeleteSession(ctx, sid)
	})
}

type routedInputAcceptances struct{ r *storeRouter }

var _ inputindex.Store = routedInputAcceptances{}

func (x routedInputAcceptances) State(ctx context.Context, sid string) (inputindex.IndexState, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (inputindex.IndexState, error) {
		return s.InputAcceptances.State(ctx, sid)
	})
}

func (x routedInputAcceptances) Lookup(ctx context.Context, sid, id string, through uint64) ([]inputindex.Acceptance, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) ([]inputindex.Acceptance, error) {
		return s.InputAcceptances.Lookup(ctx, sid, id, through)
	})
}

func (x routedInputAcceptances) IndexAppend(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.InputAcceptances.IndexAppend(ctx, sid, after, events)
	})
}

func (x routedInputAcceptances) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.InputAcceptances.BackfillPage(ctx, sid, after, events)
	})
}

func (x routedInputAcceptances) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.InputAcceptances.DeleteSession(ctx, sid)
	})
}

func (x routedInputAcceptances) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.InputAcceptances.HasSession(ctx, sid)
	})
}

type routedInteractions struct{ r *storeRouter }

var _ interaction.Store = routedInteractions{}

func (x routedInteractions) Watermark(ctx context.Context, sid string) (uint64, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (uint64, error) {
		return s.Interactions.Watermark(ctx, sid)
	})
}

func (x routedInteractions) Lookup(ctx context.Context, sid, id string, through uint64) (interaction.Row, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (interaction.Row, error) {
		return s.Interactions.Lookup(ctx, sid, id, through)
	})
}

func (x routedInteractions) IndexAppend(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Interactions.IndexAppend(ctx, sid, after, events)
	})
}

func (x routedInteractions) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Interactions.BackfillPage(ctx, sid, after, events)
	})
}

func (x routedInteractions) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Interactions.DeleteSession(ctx, sid)
	})
}

func (x routedInteractions) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Interactions.HasSession(ctx, sid)
	})
}

type routedSummaries struct{ r *storeRouter }

var _ summary.Store = routedSummaries{}

func (x routedSummaries) Record(ctx context.Context, c summary.Checkpoint) error {
	return routeErr(ctx, x.r, shard.SessionData, c.SessionID, func(ctx context.Context, s *Stores) error {
		return s.Summaries.Record(ctx, c)
	})
}

func (x routedSummaries) ListValid(ctx context.Context, sid string, through uint64) ([]summary.Checkpoint, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) ([]summary.Checkpoint, error) {
		return s.Summaries.ListValid(ctx, sid, through)
	})
}

func (x routedSummaries) InvalidateBySource(ctx context.Context, sid, kind, id string, epoch uint64, reason string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Summaries.InvalidateBySource(ctx, sid, kind, id, epoch, reason)
	})
}

func (x routedSummaries) InvalidateBySummary(ctx context.Context, sid, id, reason string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Summaries.InvalidateBySummary(ctx, sid, id, reason)
	})
}

func (x routedSummaries) SweepInvalidated(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Summaries.SweepInvalidated(ctx, sid)
	})
}

func (x routedSummaries) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Summaries.DeleteSession(ctx, sid)
	})
}

func (x routedSummaries) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Summaries.HasSession(ctx, sid)
	})
}

type routedRevocations struct{ r *storeRouter }

func (x routedRevocations) Revoke(ctx context.Context, row revocation.Record) (revocation.Record, error) {
	return routeValue(ctx, x.r, shard.EndUser, row.EndUser, func(ctx context.Context, s *Stores) (revocation.Record, error) {
		return revocation.Unprotect(s.Revocations).Revoke(ctx, row)
	})
}

func (x routedRevocations) Get(ctx context.Context, k revocation.Key) (revocation.Record, bool, error) {
	return routePair(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) (revocation.Record, bool, error) {
		return revocation.Unprotect(s.Revocations).Get(ctx, k)
	})
}

func (x routedRevocations) DeleteSessionForEndUser(ctx context.Context, eu, sid string) error {
	return routeErr(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) error {
		return revocation.Unprotect(s.Revocations).DeleteSessionForEndUser(ctx, eu, sid)
	})
}

func (x routedRevocations) DeleteEndUser(ctx context.Context, bl, eu string) error {
	return routeErr(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) error {
		return revocation.Unprotect(s.Revocations).DeleteEndUser(ctx, bl, eu)
	})
}

func (x routedRevocations) HasEndUser(ctx context.Context, bl, eu string) (bool, error) {
	return routeValue(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) (bool, error) {
		return revocation.Unprotect(s.Revocations).HasEndUser(ctx, bl, eu)
	})
}

func (x routedRevocations) HasSessionForEndUser(ctx context.Context, eu, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) (bool, error) {
		return revocation.Unprotect(s.Revocations).HasSessionForEndUser(ctx, eu, sid)
	})
}

type routedBudgets struct{ r *storeRouter }

func (x routedBudgets) InitBudget(ctx context.Context, bl, eu, root, sid string, limits map[string]int64, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) error {
		return usage.UnprotectBudgets(s.Budgets).InitBudget(ctx, bl, eu, root, sid, limits, at)
	})
}

func (x routedBudgets) GetBudget(ctx context.Context, bl, eu, root string) (usage.ExecutionBudget, error) {
	return routeValue(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) (usage.ExecutionBudget, error) {
		return usage.UnprotectBudgets(s.Budgets).GetBudget(ctx, bl, eu, root)
	})
}

func (x routedBudgets) Reserve(ctx context.Context, req usage.BudgetReserveRequest) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, req.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).Reserve(ctx, req)
	})
}

func (x routedBudgets) ReserveBatch(ctx context.Context, reqs []usage.BudgetReserveRequest) ([]usage.BudgetReservation, error) {
	if len(reqs) == 0 {
		return nil, usage.ErrBudgetConflict
	}
	return routeValue(ctx, x.r, shard.EndUser, reqs[0].EndUser, func(ctx context.Context, s *Stores) ([]usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).ReserveBatch(ctx, reqs)
	})
}

func (x routedBudgets) GetReservation(ctx context.Context, k usage.BudgetReservationKey) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).GetReservation(ctx, k)
	})
}

func (x routedBudgets) ListReservations(ctx context.Context, k usage.BudgetKey, effectID string) ([]usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) ([]usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).ListReservations(ctx, k, effectID)
	})
}

func (x routedBudgets) OpenReservations(ctx context.Context, k usage.BudgetKey) ([]usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) ([]usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).OpenReservations(ctx, k)
	})
}

func (x routedBudgets) Settle(ctx context.Context, k usage.BudgetReservationKey, amount int64, at time.Time) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).Settle(ctx, k, amount, at)
	})
}

func (x routedBudgets) ReleaseUnstarted(ctx context.Context, k usage.BudgetReservationKey, at time.Time) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).ReleaseUnstarted(ctx, k, at)
	})
}

func (x routedBudgets) MarkUnknown(ctx context.Context, k usage.BudgetReservationKey, at time.Time) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).MarkUnknown(ctx, k, at)
	})
}

func (x routedBudgets) DeleteSessionForEndUser(ctx context.Context, eu, sid string) error {
	return routeErr(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) error {
		return usage.UnprotectBudgets(s.Budgets).DeleteSessionForEndUser(ctx, eu, sid)
	})
}

func (x routedBudgets) DeleteEndUser(ctx context.Context, bl, eu string) error {
	return routeErr(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) error {
		return usage.UnprotectBudgets(s.Budgets).DeleteEndUser(ctx, bl, eu)
	})
}

func (x routedBudgets) HasEndUser(ctx context.Context, bl, eu string) (bool, error) {
	return routeValue(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) (bool, error) {
		return usage.UnprotectBudgets(s.Budgets).HasEndUser(ctx, bl, eu)
	})
}

func (x routedBudgets) HasSessionForEndUser(ctx context.Context, eu, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) (bool, error) {
		return usage.UnprotectBudgets(s.Budgets).HasSessionForEndUser(ctx, eu, sid)
	})
}
