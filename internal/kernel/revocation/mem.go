package revocation

import (
	"context"
	"maps"
	"sync"
	"time"
)

type Mem struct {
	mu       sync.Mutex
	rows     map[Key]Record
	OnChange func(endUser string)
}

func NewMem() *Mem { return &Mem{rows: make(map[Key]Record)} }

func (m *Mem) Revoke(_ context.Context, r Record) (Record, error) {
	if !r.Valid() {
		return Record{}, ErrInvalid
	}
	m.mu.Lock()
	prior, ok := m.rows[r.Key]
	if ok {
		if prior.SessionID != "" && r.SessionID != "" && r.SessionID != prior.SessionID {
			m.mu.Unlock()
			return Record{}, ErrInvalid
		}
		sid := r.SessionID
		if r.MinValidEpoch <= prior.MinValidEpoch {
			r = prior
		}
		if prior.SessionID != "" {
			r.SessionID = prior.SessionID
		} else {
			r.SessionID = sid
		}
	}
	r.RevokedAt = r.RevokedAt.UTC().Truncate(time.Microsecond)
	r.UpdatedAt = r.UpdatedAt.UTC().Truncate(time.Microsecond)
	m.rows[r.Key] = r
	cb := m.OnChange
	m.mu.Unlock()
	if cb != nil {
		cb(r.EndUser)
	}
	return r, nil
}

func (m *Mem) Get(_ context.Context, k Key) (Record, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.rows[k]
	return r, ok, nil
}

func (m *Mem) DeleteSessionForEndUser(_ context.Context, eu, sid string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	maps.DeleteFunc(m.rows, func(k Key, r Record) bool { return k.EndUser == eu && sid != "" && r.SessionID == sid })
	return nil
}

func (m *Mem) DeleteEndUser(_ context.Context, bl, eu string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	maps.DeleteFunc(m.rows, func(k Key, _ Record) bool { return k.EndUser == eu && k.BusinessLine == bl })
	return nil
}

func (m *Mem) HasEndUser(_ context.Context, bl, eu string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k := range m.rows {
		if k.EndUser == eu && k.BusinessLine == bl {
			return true, nil
		}
	}
	return false, nil
}

func (m *Mem) HasSessionForEndUser(_ context.Context, eu, sid string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, r := range m.rows {
		if k.EndUser == eu && sid != "" && r.SessionID == sid {
			return true, nil
		}
	}
	return false, nil
}
