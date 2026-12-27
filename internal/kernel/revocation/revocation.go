// Package revocation 保存同一 EndUser 下的权威来源版本屏障。
package revocation

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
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

// Ref 只在同一业务线、同一用户内标识来源。多次引用同一来源可有不同的版本。
type Ref struct{ Kind, ID string }

// Barrier 是读侧判断撤回所需的最小信息。
type Barrier struct {
	MinValidEpoch uint64
	Reason        string
}

// OwnerStatus 表示本次来源读取对同一用户注销屏障的观察结果。
// 零值要求调用者去独立的权威源核实。没有查到来源本身不能证明用户未注销。
type OwnerStatus uint8

const (
	OwnerUnchecked OwnerStatus = iota
	OwnerUnmarked
	OwnerDeleted
)

type BarrierSet struct {
	Sources map[Ref]Barrier
	Owner   OwnerStatus
}

type Store interface {
	Revoke(context.Context, Record) (Record, error)
	Get(context.Context, Key) (Record, bool, error)
	// Barriers 只在与 d 共用同一读视图时附带注销状态。未命中也必须核验槽位归属。
	Barriers(ctx context.Context, bl, eu string, refs []Ref, d lifecycle.EndUserDeletions) (BarrierSet, error)
	DeleteSessionForEndUser(ctx context.Context, endUser, sessionID string) error
	DeleteEndUser(ctx context.Context, bl, eu string) error
	HasEndUser(ctx context.Context, bl, eu string) (bool, error)
	HasSessionForEndUser(ctx context.Context, endUser, sessionID string) (bool, error)
}

type SourceCheck func(context.Context, string, string, summary.SourceVersion) (bool, string, error)

// Checker 只在本次检查内合并同一归属的来源，不跨请求缓存放行结果。
type Checker struct {
	Store      Store
	Deletions  lifecycle.EndUserDeletions
	Additional summary.RevocationChecker
	Checks     map[string]SourceCheck
}

func (c Checker) IsRevoked(ctx context.Context, bl, eu string, sources []summary.SourceVersion) (bool, string, error) {
	return c.CheckAuthoritative(ctx, bl, eu, sources)
}

func (c Checker) CheckAuthoritative(ctx context.Context, bl, eu string, sources []summary.SourceVersion) (bool, string, error) {
	if c.Store == nil {
		return false, "", ErrInvalid
	}
	if err := txscope.RequireOutside(ctx); err != nil {
		return false, "", err
	}
	hooks := c.Additional != nil
	for _, src := range sources {
		key := Key{BusinessLine: bl, EndUser: eu, Kind: src.Kind, ID: src.ID}
		if !key.Valid() || src.Epoch > math.MaxInt64 {
			return false, "", ErrInvalid
		}
		hooks = hooks || c.Checks[src.Kind] != nil
	}
	if revoked, reason, err := c.checkStored(ctx, bl, eu, sources); revoked || err != nil || !hooks {
		return revoked, reason, err
	}
	for _, src := range sources {
		if check := c.Checks[src.Kind]; check != nil {
			if revoked, reason, err := check(ctx, bl, eu, src); revoked || err != nil {
				return revoked, reason, err
			}
		}
	}
	if c.Additional != nil {
		// 传值隔离，扩展不能改写稍后复查的依赖集合。
		if revoked, reason, err := c.Additional.IsRevoked(ctx, bl, eu, slices.Clone(sources)); revoked || err != nil {
			return revoked, reason, err
		}
	}
	// 来源检查可能跨库或调用外部提供者。等待期间用户可以撤回或注销。
	return c.checkStored(ctx, bl, eu, sources)
}

func (c Checker) checkStored(ctx context.Context, bl, eu string, sources []summary.SourceVersion) (bool, string, error) {
	if err := ctx.Err(); err != nil {
		return false, "", err
	}
	var owner OwnerStatus
	if len(sources) > 0 {
		// 存储可以就地整理入参。每次查询从原始依赖取键，返回后不再使用查询切片。
		refs := make([]Ref, len(sources))
		for i, src := range sources {
			refs[i] = Ref{Kind: src.Kind, ID: src.ID}
		}
		set, err := c.Store.Barriers(ctx, bl, eu, refs, c.Deletions)
		if err != nil {
			return false, "", err
		}
		// 按调用者顺序选择首个拒绝理由，不依赖 SQL 或 map 的遍历顺序。
		for _, src := range sources {
			ref := Ref{Kind: src.Kind, ID: src.ID}
			if b, ok := set.Sources[ref]; ok && (b.MinValidEpoch == math.MaxInt64 || src.Epoch < b.MinValidEpoch) {
				return true, b.Reason, nil
			}
		}
		owner = set.Owner
	}
	switch owner {
	case OwnerUnchecked:
		if deleted, err := lifecycle.EndUserDeleted(ctx, c.Deletions, bl, eu); deleted || err != nil {
			return deleted, "end_user_deleted", err
		}
	case OwnerDeleted:
		return true, "end_user_deleted", nil
	case OwnerUnmarked:
	default:
		return false, "", ErrInvalid
	}
	return false, "", ctx.Err()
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
	if err := txscope.RequireOutside(ctx); err != nil {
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
