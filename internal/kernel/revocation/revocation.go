// Package revocation 保存同一 EndUser 下的权威来源版本屏障。
package revocation

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

var (
	ErrInvalid = errors.New("revocation: invalid record")
	ErrDeleted = errors.New("revocation: owner deleted")
)

type Key struct{ BusinessLine, EndUser, Kind, ID string }

type Record struct {
	Key
	SessionID     string
	MinValidEpoch uint64
	RevokedAt     time.Time
	Reason        string
	UpdatedAt     time.Time
}

func (k Key) Valid() bool {
	return k.BusinessLine != "" && k.EndUser != "" && k.Kind != "" && k.ID != ""
}

func (r Record) Valid() bool {
	return r.Key.Valid() && r.MinValidEpoch <= math.MaxInt64 &&
		!r.RevokedAt.IsZero() && !r.UpdatedAt.IsZero()
}

type Store interface {
	Revoke(context.Context, Record) (Record, error)
	Get(context.Context, Key) (Record, bool, error)
	DeleteSessionForEndUser(ctx context.Context, endUser, sessionID string) error
	DeleteEndUser(ctx context.Context, bl, eu string) error
	HasEndUser(ctx context.Context, bl, eu string) (bool, error)
	HasSessionForEndUser(ctx context.Context, endUser, sessionID string) (bool, error)
}

// Checker 逐次查询来源与注销屏障，避免旧的授权结果跨请求复用。
type Checker struct {
	Store       Store
	Deletions   lifecycle.EndUserDeletions
	Additional  summary.RevocationChecker
	CheckSource func(context.Context, string, string, summary.SourceVersion) (bool, string, error)
}

func (c Checker) IsRevoked(ctx context.Context, bl, eu string, sources []summary.SourceVersion) (bool, string, error) {
	return c.CheckAuthoritative(ctx, bl, eu, sources)
}

func (c Checker) CheckAuthoritative(ctx context.Context, bl, eu string, sources []summary.SourceVersion) (bool, string, error) {
	if c.Store == nil {
		return false, "", ErrInvalid
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return false, "", err
	}
	for _, src := range sources {
		key := Key{BusinessLine: bl, EndUser: eu, Kind: src.Kind, ID: src.ID}
		if !key.Valid() || src.Epoch > math.MaxInt64 {
			return false, "", ErrInvalid
		}
		r, found, err := c.Store.Get(ctx, key)
		if err != nil {
			return false, "", err
		}
		if found && (r.MinValidEpoch == math.MaxInt64 || src.Epoch < r.MinValidEpoch) {
			return true, r.Reason, nil
		}
		if c.CheckSource != nil {
			revoked, reason, err := c.CheckSource(ctx, bl, eu, src)
			if revoked || err != nil {
				return revoked, reason, err
			}
		}
	}
	deleted, err := lifecycle.EndUserDeleted(ctx, c.Deletions, bl, eu)
	if deleted || err != nil {
		return deleted, "end_user_deleted", err
	}
	if c.Additional != nil {
		return c.Additional.IsRevoked(ctx, bl, eu, sources)
	}
	return false, "", nil
}

// Protect 在路由后的对象图上复查两个删除键，覆盖写入回包丢失的情况。
func Protect(store Store, d lifecycle.Deletions) Store {
	return protected{Store: store, deletions: d}
}

// Unprotect 供分片装配和模拟在底层之上重新安装唯一的删除屏障。
func Unprotect(store Store) Store {
	if p, ok := store.(protected); ok {
		return p.Store
	}
	return store
}

type protected struct {
	Store
	deletions lifecycle.Deletions
}

func (p protected) Revoke(ctx context.Context, r Record) (Record, error) {
	if err := pg.CheckPool(ctx, nil); err != nil {
		return Record{}, err
	}
	deleted, err := lifecycle.EndUserDeleted(ctx, p.deletions, r.BusinessLine, r.EndUser)
	if err != nil {
		return Record{}, err
	}
	if deleted {
		return Record{}, ErrDeleted
	}
	row, writeErr := p.Store.Revoke(ctx, r)
	post := context.WithoutCancel(ctx)
	userGone, userErr := lifecycle.RecheckEndUser(post, p.deletions, r.BusinessLine, r.EndUser, func(ctx context.Context, _ *lifecycle.EndUserTombstone) error {
		return p.DeleteEndUser(ctx, r.BusinessLine, r.EndUser)
	})
	sid := row.SessionID
	if sid == "" {
		sid = r.SessionID
	}
	gone, checkErr := lifecycle.Recheck(post, p.deletions, sid, func(ctx context.Context) error {
		return p.DeleteSessionForEndUser(ctx, r.EndUser, sid)
	})
	if userGone || gone {
		return Record{}, errors.Join(ErrDeleted, writeErr, userErr, checkErr)
	}
	return row, errors.Join(writeErr, userErr, checkErr)
}
