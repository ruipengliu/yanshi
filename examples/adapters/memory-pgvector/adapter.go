// Package memory demonstrates a standalone business-owned vector memory capability adapter:
//   - Owns its own memory schema, consent_kind taxonomy, and pgvector DDL (migrations/0001_memory_vector.sql)
//   - Guards high-risk cross-scope writes with sdk/go/adapter.ProofGuard (fail-closed)
//   - Cascades end_user_deleted and consent_revoked envelopes consumed from L0 Outbox v2
package memory

import (
	"context"
	"slices"
	"strings"
	"sync"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type Entry struct {
	ID           string
	BusinessLine string
	EndUser      string
	Scope        string
	ConsentKind  string
	Content      string
}

// Adapter is an in-memory reference implementation of a pluggable memory store
// (swap with migrations/0001_memory_vector.sql + pgvector in production).
type Adapter struct {
	mu      sync.RWMutex
	entries map[string]Entry
	Guard   *adapter.ProofGuard
}

func NewAdapter() *Adapter {
	return &Adapter{entries: make(map[string]Entry)}
}

func (a *Adapter) Save(e Entry) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.entries[e.ID] = e
}

// SaveProtected verifies an approval proof via ProofGuard before storing cross-scope entries.
func (a *Adapter) SaveProtected(ctx context.Context, req *v2.DispatchRequest, spec *v2.AdapterCapabilitySpec, cmd adapter.CommandInput, e Entry) error {
	if a.Guard != nil {
		if _, err := a.Guard.Authorize(ctx, req, spec, cmd); err != nil {
			return err
		}
	}
	a.Save(e)
	return nil
}

func (a *Adapter) Search(businessLine, endUser, query string, allowedScopes []string) []Entry {
	a.mu.RLock()
	defer a.mu.RUnlock()
	var out []Entry
	for _, e := range a.entries {
		if e.BusinessLine != businessLine || e.EndUser != endUser {
			continue
		}
		if len(allowedScopes) > 0 && !slices.Contains(allowedScopes, e.Scope) {
			continue
		}
		if query != "" && !strings.Contains(strings.ToLower(e.Content), strings.ToLower(query)) {
			continue
		}
		out = append(out, e)
	}
	return out
}

// ApplyOutboxEnvelope removes entries affected by L0 Outbox consent_revoked or end_user_deleted envelopes.
func (a *Adapter) ApplyOutboxEnvelope(env *v2.OutboxEnvelope) int {
	if env == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	removed := 0
	for id, e := range a.entries {
		if e.BusinessLine != env.GetBusinessLine() || e.EndUser != env.GetEndUser() {
			continue
		}
		switch env.GetKind() {
		case "end_user_deleted":
			delete(a.entries, id)
			removed++
		case "consent_revoked":
			if env.GetConsentKind() != "" && e.ConsentKind == env.GetConsentKind() {
				delete(a.entries, id)
				removed++
			}
		}
	}
	return removed
}
