// Package memory 演示业务侧独立的向量记忆能力适配器（独立于纯 L0 内核）：
//   - 业务自行定义记忆分类、同意类型（consent_kind）与 pgvector 存储
//   - 通过消费 L0 Outbox 的 consent_revoked / end_user_deleted 信封执行级联清除
package memory

import (
	"slices"
	"strings"
	"sync"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

type Entry struct {
	ID           string
	BusinessLine string
	EndUser      string
	Scope        string
	ConsentKind  string
	Content      string
}

// Adapter 是可插拔的业务侧记忆服务示例（内存后端，生产可替换为 migrations/0001_memory_vector.sql + pgvector）。
type Adapter struct {
	mu      sync.RWMutex
	entries map[string]Entry
}

func NewAdapter() *Adapter {
	return &Adapter{entries: make(map[string]Entry)}
}

func (a *Adapter) Save(e Entry) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.entries[e.ID] = e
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

// ApplyOutboxEnvelope 响应 L0 内核发出的同意撤回与 EndUser 注销级联信封。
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
