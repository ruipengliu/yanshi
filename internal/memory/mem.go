package memory

import (
	"context"
	"slices"
	"sort"
	"sync"
	"time"
)

// MemGrants 是 Grants 的进程内实现。
type MemGrants struct {
	mu sync.Mutex
	m  map[string]*Grant
}

func NewMemGrants() *MemGrants { return &MemGrants{m: map[string]*Grant{}} }

var _ Grants = (*MemGrants)(nil)

func cloneGrant(g *Grant) *Grant {
	cp := *g
	cp.Categories = slices.Clone(g.Categories)
	return &cp
}

func (s *MemGrants) Create(_ context.Context, g *Grant) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[g.ID]; !ok {
		s.m[g.ID] = cloneGrant(g)
	}
	return nil
}

func (s *MemGrants) Get(_ context.Context, endUser, id string) (*Grant, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.m[id]
	if g == nil || g.EndUser != endUser {
		return nil, ErrNotFound
	}
	return cloneGrant(g), nil
}

func (s *MemGrants) Revoke(_ context.Context, endUser, id string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if g := s.m[id]; g != nil && g.EndUser == endUser && g.RevokedAt.IsZero() {
		g.RevokedAt = at
	}
	return nil
}

func (s *MemGrants) filter(keep func(*Grant) bool) []*Grant {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*Grant
	for _, g := range s.m {
		if keep(g) {
			out = append(out, cloneGrant(g))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *MemGrants) List(_ context.Context, endUser, businessLine string) ([]*Grant, error) {
	return s.filter(func(g *Grant) bool {
		return g.EndUser == endUser && (g.From == businessLine || g.To == businessLine)
	}), nil
}

func (s *MemGrants) ToReader(_ context.Context, endUser, to string) ([]*Grant, error) {
	return s.filter(func(g *Grant) bool { return g.EndUser == endUser && g.To == to }), nil
}

func (s *MemGrants) DeleteBusinessLine(_ context.Context, endUser, businessLine string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, g := range s.m {
		if g.EndUser == endUser && (g.From == businessLine || g.To == businessLine) {
			delete(s.m, id)
		}
	}
	return nil
}
