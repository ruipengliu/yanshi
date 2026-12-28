// Package grant 提供领域中立的 L0 跨业务线授权。
// 授权范围（Scope）在 L0 视为不透明标识符，业务线可按自身数据域（记忆分类、文档空间、画像维度等）声明。
// L0 只守住身份域隔离（同身份域方可跨线授权）、有效期、撤销即时生效与 EndUser 注销级联清除。
package grant

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

var (
	ErrNotFound = errors.New("grant: not found")
	ErrInvalid  = errors.New("grant: invalid argument")
	ErrDenied   = errors.New("grant: cross-domain grant denied")
)

// Scope 是业务线自定义的不透明授权范围标识（如 "profile"、"claims.docs"）。
type Scope string

// ValidScope 校验不透明范围标识语法，不固化任何业务分类枚举。
func ValidScope(s Scope) bool {
	if len(s) < 1 || len(s) > 64 || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-' || c == ':' {
			continue
		}
		return false
	}
	return true
}

// Grant 是 EndUser 允许业务线 To 读取自己在业务线 From 中若干不透明 Scope 数据的授权。
type Grant struct {
	ID        string
	EndUser   string
	From, To  string
	Scopes    []Scope
	CreatedAt time.Time
	ExpiresAt time.Time
	RevokedAt time.Time
}

// ActiveAt 报告授权在 t 时刻是否有效。
func (g *Grant) ActiveAt(t time.Time) bool {
	return g != nil && g.RevokedAt.IsZero() && (g.ExpiresAt.IsZero() || t.Before(g.ExpiresAt))
}

// AllowsScope 报告该授权是否涵盖指定的不透明 Scope（Scopes 为空表示 From 的全部非特权范围）。
func (g *Grant) AllowsScope(scope Scope) bool {
	if g == nil {
		return false
	}
	if len(g.Scopes) == 0 {
		return true
	}
	return slices.Contains(g.Scopes, scope)
}

func (g *Grant) Clone() *Grant {
	if g == nil {
		return nil
	}
	cp := *g
	cp.Scopes = slices.Clone(g.Scopes)
	return &cp
}

// Store 持久化跨业务线授权，按 EndUser 分片。
type Store interface {
	Create(ctx context.Context, g *Grant) error
	Get(ctx context.Context, endUser, id string) (*Grant, error)
	Revoke(ctx context.Context, endUser, id string, at time.Time) error
	List(ctx context.Context, endUser, businessLine string) ([]*Grant, error)
	ToReader(ctx context.Context, endUser, to string) ([]*Grant, error)
	DeleteBusinessLine(ctx context.Context, endUser, businessLine string) error
}

// Authority 执行跨线身份域校验与 EndUser 注销屏障复查。
type Authority struct {
	Store          Store
	Deletions      lifecycle.Deletions
	Clock          clock.Clock
	IDs            ids.Generator
	IdentityDomain func(businessLine string) (domain string, known bool)
}

func (a *Authority) now() time.Time {
	if a.Clock != nil {
		return a.Clock.Now()
	}
	return time.Now()
}

func (a *Authority) sameIdentityDomain(from, to string) error {
	if a.IdentityDomain == nil {
		return fmt.Errorf("%w: identity domain resolver not configured", ErrDenied)
	}
	dFrom, okFrom := a.IdentityDomain(from)
	dTo, okTo := a.IdentityDomain(to)
	if !okFrom || !okTo || dFrom == "" || dFrom != dTo {
		return fmt.Errorf("%w: %q and %q do not share a declared identity domain", ErrDenied, from, to)
	}
	return nil
}

// Create 创建跨线授权；验证同身份域、Scope 语法与 EndUser 注销屏障。
func (a *Authority) Create(ctx context.Context, endUser, from, to string, scopes []Scope, expiresAt time.Time) (*Grant, error) {
	if a == nil || a.Store == nil {
		return nil, fmt.Errorf("%w: grant store not configured", ErrInvalid)
	}
	if endUser == "" || from == "" || to == "" || from == to {
		return nil, fmt.Errorf("%w: end_user, distinct from and to business_lines are required", ErrInvalid)
	}
	now := a.now()
	if !expiresAt.IsZero() && !expiresAt.After(now) {
		return nil, fmt.Errorf("%w: expires_at must be in the future", ErrInvalid)
	}
	dedup := make([]Scope, 0, len(scopes))
	for _, s := range scopes {
		if !ValidScope(s) {
			return nil, fmt.Errorf("%w: invalid scope %q", ErrInvalid, s)
		}
		if !slices.Contains(dedup, s) {
			dedup = append(dedup, s)
		}
	}
	if err := a.sameIdentityDomain(from, to); err != nil {
		return nil, err
	}
	if a.Deletions != nil {
		for _, line := range []string{from, to} {
			gone, err := lifecycle.EndUserDeleted(ctx, a.Deletions, line, endUser)
			if err != nil {
				return nil, err
			}
			if gone {
				return nil, ErrNotFound
			}
		}
	}
	gen := a.IDs
	if gen == nil {
		gen = ids.Random()
	}
	id, err := gen.ForEndUser("grt", endUser)
	if err != nil {
		return nil, err
	}
	g := &Grant{
		ID: id, EndUser: endUser, From: from, To: to,
		Scopes: dedup, CreatedAt: now, ExpiresAt: expiresAt,
	}
	writeErr := a.Store.Create(ctx, g)
	if a.Deletions != nil {
		checkCtx := context.WithoutCancel(ctx)
		for _, line := range []string{from, to} {
			deleted, checkErr := lifecycle.RecheckEndUser(checkCtx, a.Deletions, line, endUser, func(ctx context.Context, _ *lifecycle.EndUserTombstone) error {
				return a.Store.DeleteBusinessLine(ctx, endUser, line)
			})
			if checkErr != nil {
				return nil, errors.Join(writeErr, checkErr)
			}
			if deleted {
				return nil, errors.Join(ErrNotFound, writeErr)
			}
		}
	}
	if writeErr != nil {
		return nil, writeErr
	}
	return g.Clone(), nil
}

// Revoke 撤销指定授权；校验归属主体。
func (a *Authority) Revoke(ctx context.Context, businessLine, endUser, id string) error {
	if a == nil || a.Store == nil {
		return fmt.Errorf("%w: grant store not configured", ErrInvalid)
	}
	g, err := a.Store.Get(ctx, endUser, id)
	if err != nil {
		return err
	}
	if g.From != businessLine && g.To != businessLine {
		return ErrNotFound
	}
	return a.Store.Revoke(ctx, endUser, id, a.now())
}

// List 仅列出当前同域且双方均未注销的授权，保留已撤销和过期的审计记录。
func (a *Authority) List(ctx context.Context, businessLine, endUser string) ([]*Grant, error) {
	if a == nil || a.Store == nil {
		return nil, fmt.Errorf("%w: grant store not configured", ErrInvalid)
	}
	all, err := a.Store.List(ctx, endUser, businessLine)
	if err != nil {
		return nil, err
	}
	if gone, err := lifecycle.EndUserDeleted(ctx, a.Deletions, businessLine, endUser); err != nil || gone {
		return nil, err
	}
	// 同一对端可有多条历史记录，每次列举只查一次注销屏障。
	deleted := make(map[string]bool)
	var visible []*Grant
	for _, g := range all {
		if g == nil || g.EndUser != endUser || (g.From != businessLine && g.To != businessLine) ||
			a.sameIdentityDomain(g.From, g.To) != nil {
			continue
		}
		peer := g.From
		if peer == businessLine {
			peer = g.To
		}
		if _, ok := deleted[peer]; !ok {
			deleted[peer], err = lifecycle.EndUserDeleted(ctx, a.Deletions, peer, endUser)
			if err != nil {
				return nil, err
			}
		}
		if !deleted[peer] {
			visible = append(visible, g.Clone())
		}
	}
	return visible, nil
}

// DeleteEndUser 在 EndUser 注销时清除该业务线关联的全部授权。
func (a *Authority) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	if a == nil || a.Store == nil {
		return nil
	}
	return a.Store.DeleteBusinessLine(ctx, endUser, businessLine)
}

// ActiveForReader 返回当前时刻（含身份域复核与有效期内）允许 reader 读取的授权集合。
func (a *Authority) ActiveForReader(ctx context.Context, endUser, reader string) ([]*Grant, error) {
	if a == nil || a.Store == nil {
		return nil, nil
	}
	all, err := a.Store.ToReader(ctx, endUser, reader)
	if err != nil {
		return nil, err
	}
	now := a.now()
	var active []*Grant
	for _, g := range all {
		if !g.ActiveAt(now) {
			continue
		}
		if a.sameIdentityDomain(g.From, g.To) != nil {
			continue
		}
		if a.Deletions != nil {
			gone, err := lifecycle.EndUserDeleted(ctx, a.Deletions, g.From, endUser)
			if err != nil {
				return nil, err
			}
			if gone {
				continue
			}
		}
		active = append(active, g.Clone())
	}
	return active, nil
}

// MemStore 是内存实现的 Grant Store，供测试与单机模式使用。
type MemStore struct {
	mu     sync.Mutex
	grants map[string]*Grant
}

func NewMemStore() *MemStore {
	return &MemStore{grants: make(map[string]*Grant)}
}

func (m *MemStore) Create(_ context.Context, g *Grant) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.grants[g.ID] = g.Clone()
	return nil
}

func (m *MemStore) Get(_ context.Context, endUser, id string) (*Grant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.grants[id]
	if !ok || g.EndUser != endUser {
		return nil, ErrNotFound
	}
	return g.Clone(), nil
}

func (m *MemStore) Revoke(_ context.Context, endUser, id string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.grants[id]
	if !ok || g.EndUser != endUser {
		return ErrNotFound
	}
	if g.RevokedAt.IsZero() {
		g.RevokedAt = at
	}
	return nil
}

func (m *MemStore) List(_ context.Context, endUser, businessLine string) ([]*Grant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*Grant
	for _, g := range m.grants {
		if g.EndUser == endUser && (g.From == businessLine || g.To == businessLine) {
			out = append(out, g.Clone())
		}
	}
	sortGrantsDesc(out)
	return out, nil
}

func (m *MemStore) ToReader(_ context.Context, endUser, to string) ([]*Grant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*Grant
	for _, g := range m.grants {
		if g.EndUser == endUser && g.To == to {
			out = append(out, g.Clone())
		}
	}
	sortGrantsDesc(out)
	return out, nil
}

func (m *MemStore) DeleteBusinessLine(_ context.Context, endUser, businessLine string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, g := range m.grants {
		if g.EndUser == endUser && (g.From == businessLine || g.To == businessLine) {
			delete(m.grants, id)
		}
	}
	return nil
}

func sortGrantsDesc(gs []*Grant) {
	slices.SortFunc(gs, func(a, b *Grant) int {
		if !a.CreatedAt.Equal(b.CreatedAt) {
			if a.CreatedAt.After(b.CreatedAt) {
				return -1
			}
			return 1
		}
		return strings.Compare(b.ID, a.ID)
	})
}
