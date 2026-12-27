package wiring

import (
	"context"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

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

func (x routedDeletions) IntegratedWithSessionShard() bool {
	if len(x.r.stores) == 0 {
		return false
	}
	for _, s := range x.r.stores {
		intg, ok := s.Deletions.(interface{ IntegratedWithSessionShard() bool })
		if !ok || !intg.IntegratedWithSessionShard() {
			return false
		}
	}
	return true
}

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
