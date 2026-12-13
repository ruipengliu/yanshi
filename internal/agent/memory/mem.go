package memory

import (
	"context"
	"slices"
	"sort"
	"sync"
	"time"

	kernel "yanshi/internal/memory"
)

// MemStore 是 Store 的进程内实现。
type MemStore struct {
	mu       sync.Mutex
	m        map[string]*Memory
	vecs     map[string]Vector
	accesses []Access
}

func NewMemStore() *MemStore { return &MemStore{m: map[string]*Memory{}, vecs: map[string]Vector{}} }

var _ Store = (*MemStore)(nil)

func (s *MemStore) Put(_ context.Context, m *Memory, vec *Vector) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.put(m, vec)
	return nil
}

func (s *MemStore) Insert(ctx context.Context, m *Memory, vec *Vector) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.m[m.ID] != nil {
		return kernel.ErrAlreadyExists
	}
	s.put(m, vec)
	return nil
}

func (s *MemStore) PutReplacing(ctx context.Context, m *Memory, vec *Vector, old *Memory, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.m[m.ID] != nil {
		return kernel.ErrAlreadyExists
	}
	prev := s.m[old.ID]
	if prev == nil || prev.EndUser != m.EndUser || prev.BusinessLine != m.BusinessLine || prev.Category != old.Category || !validAt(prev, at) {
		return ErrNotFound
	}
	s.put(m, vec)
	prev.SupersededBy, prev.SupersededAt = m.ID, at
	return nil
}

func (s *MemStore) ReplaceWithExisting(ctx context.Context, old, replacement *Memory, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	prev, next := s.m[old.ID], s.m[replacement.ID]
	if prev == nil || next == nil || prev == next || prev.EndUser != replacement.EndUser || prev.BusinessLine != replacement.BusinessLine ||
		next.EndUser != replacement.EndUser || next.BusinessLine != replacement.BusinessLine || prev.Category != old.Category ||
		next.Category != replacement.Category || !validAt(prev, at) || !validAt(next, at) {
		return ErrNotFound
	}
	prev.SupersededBy, prev.SupersededAt = next.ID, at
	return nil
}

func (s *MemStore) put(m *Memory, vec *Vector) {
	cp := *m
	s.m[m.ID] = &cp
	delete(s.vecs, m.ID)
	if vec != nil {
		s.vecs[m.ID] = Vector{Model: vec.Model, Values: slices.Clone(vec.Values)}
	}
}

func (s *MemStore) Get(_ context.Context, endUser, id string) (*Memory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.m[id]
	if m == nil || m.EndUser != endUser {
		return nil, ErrNotFound
	}
	cp := *m
	return &cp, nil
}

func (s *MemStore) Delete(_ context.Context, endUser, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.m[id]; m != nil && m.EndUser == endUser {
		s.remove(id)
	}
	return nil
}

// remove 删除 Memory 及其向量与访问记录；调用方持有锁。
func (s *MemStore) remove(id string) {
	delete(s.m, id)
	delete(s.vecs, id)
	s.accesses = slices.DeleteFunc(s.accesses, func(a Access) bool { return a.MemoryID == id })
}

func (s *MemStore) Count(_ context.Context, businessLine, endUser string, at time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, m := range s.m {
		if m.BusinessLine == businessLine && m.EndUser == endUser && validAt(m, at) {
			n++
		}
	}
	return n, nil
}

func (s *MemStore) Supersede(_ context.Context, endUser, id, by string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.m[id]; m != nil && m.EndUser == endUser {
		m.SupersededBy, m.SupersededAt = by, at
	}
	return nil
}

func (s *MemStore) Purge(_ context.Context, businessLine, endUser string, supersededBefore, expiredBefore time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleteRelated(businessLine, endUser, false, func(m *Memory) bool {
		return (m.SupersededBy != "" && m.SupersededAt.Before(supersededBefore)) ||
			(!m.ValidUntil.IsZero() && m.ValidUntil.Before(expiredBefore))
	})
	return nil
}

func (s *MemStore) ForgetChain(ctx context.Context, businessLine, endUser, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.deleteRelated(businessLine, endUser, true, func(m *Memory) bool { return m.ID == id }) == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *MemStore) EraseCategory(ctx context.Context, businessLine, endUser string, category Category) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return s.deleteRelated(businessLine, endUser, true, func(m *Memory) bool { return m.Category == category }), nil
}

// deleteRelated 在替换共用的锁内发现与删除所有目标，保留期清扫只向前驱扩展。
func (s *MemStore) deleteRelated(line, user string, successors bool, root func(*Memory) bool) int {
	belongs := func(m *Memory) bool { return m != nil && m.BusinessLine == line && m.EndUser == user }
	links := make(map[string][]string)
	seen := make(map[string]bool)
	var doomed []string
	for _, m := range s.m {
		if !belongs(m) {
			continue
		}
		if root(m) {
			doomed = append(doomed, m.ID)
			seen[m.ID] = true
		}
		if belongs(s.m[m.SupersededBy]) && m.SupersededBy != "" {
			links[m.SupersededBy] = append(links[m.SupersededBy], m.ID)
			if successors {
				links[m.ID] = append(links[m.ID], m.SupersededBy)
			}
		}
	}
	for i := 0; i < len(doomed); i++ {
		for _, id := range links[doomed[i]] {
			if !seen[id] {
				doomed = append(doomed, id)
				seen[id] = true
			}
		}
	}
	for _, id := range doomed {
		s.remove(id)
	}
	return len(doomed)
}

func (s *MemStore) inScope(endUser string, scopes []Scope, at time.Time) []*Memory {
	var out []*Memory
	for _, m := range s.m {
		if m.EndUser != endUser || (!at.IsZero() && !validAt(m, at)) {
			continue
		}
		for _, sc := range scopes {
			if sc.Allows(m) {
				cp := *m
				out = append(out, &cp)
				break
			}
		}
	}
	return out
}

func (s *MemStore) List(_ context.Context, endUser string, scopes []Scope, at time.Time, limit int) ([]*Memory, error) {
	s.mu.Lock()
	out := s.inScope(endUser, scopes, at)
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].UpdatedAt.After(out[j].UpdatedAt)
		}
		return out[i].ID < out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemStore) Nearest(_ context.Context, endUser string, scopes []Scope, at time.Time, vec Vector, limit int) ([]Hit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var hits []Hit
	for _, m := range s.inScope(endUser, scopes, at) {
		v, ok := s.vecs[m.ID]
		if !ok || v.Model != vec.Model {
			continue
		}
		hits = append(hits, Hit{Memory: m, Score: Cosine(v.Values, vec.Values)})
	}
	return rank(hits, limit), nil
}

func (s *MemStore) deleteWhere(keep func(*Memory) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, m := range s.m {
		if !keep(m) {
			s.remove(id)
		}
	}
}

func (s *MemStore) DeleteSession(_ context.Context, sessionID string) error {
	s.deleteWhere(func(m *Memory) bool { return m.SourceSession != sessionID })
	return nil
}

func (s *MemStore) DeleteSessionForEndUser(_ context.Context, endUser, sessionID string) error {
	s.deleteWhere(func(m *Memory) bool { return m.EndUser != endUser || m.SourceSession != sessionID })
	return nil
}

func (s *MemStore) DeleteEndUser(_ context.Context, businessLine, endUser string) error {
	s.deleteWhere(func(m *Memory) bool { return m.BusinessLine != businessLine || m.EndUser != endUser })
	return nil
}

// HasSession 报告是否仍有由该 Session 写入的 Memory（模拟测试检查删除是否彻底）。
func (s *MemStore) HasSession(sessionID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.m {
		if m.SourceSession == sessionID {
			return true
		}
	}
	return false
}

func (s *MemStore) RecordAccess(_ context.Context, accesses []Access) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range accesses {
		if m := s.m[a.MemoryID]; m != nil && m.EndUser == a.EndUser && m.BusinessLine == a.Owner {
			s.accesses = append(s.accesses, a)
		}
	}
	return nil
}

func (s *MemStore) Accesses(_ context.Context, endUser, owner string, since time.Time, limit int) ([]Access, error) {
	return s.accessesOf(endUser, owner, since, limit, false)
}

func (s *MemStore) InternalAccesses(_ context.Context, endUser, owner string, since time.Time, limit int) ([]Access, error) {
	return s.accessesOf(endUser, owner, since, limit, true)
}

func (s *MemStore) accessesOf(endUser, owner string, since time.Time, limit int, internal bool) ([]Access, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Access
	for _, a := range s.accesses {
		if a.InternalRead == internal && a.EndUser == endUser && a.Owner == owner && !a.At.Before(since) {
			out = append(out, a)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].At.Equal(out[j].At) {
			return out[i].At.After(out[j].At)
		}
		return out[i].MemoryID < out[j].MemoryID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemStore) ListBySource(_ context.Context, businessLine, endUser string, sessions []string, at time.Time) ([]*Memory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*Memory
	for _, m := range s.m {
		if m.BusinessLine == businessLine && m.EndUser == endUser && slices.Contains(sessions, m.SourceSession) && validAt(m, at) {
			cp := *m
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].UpdatedAt.After(out[j].UpdatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// HasSourceSession 包括过期与失效的 Memory，供各分片的删除不变量检查。
func (s *MemStore) HasSourceSession(_ context.Context, sessionID string) (bool, error) {
	return s.HasSession(sessionID), nil
}
