package app

import (
	"context"
	"time"

	"yanshi/internal/consent"
	"yanshi/internal/memory"
	"yanshi/internal/shard"
)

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
