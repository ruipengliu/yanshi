package sandbox

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// Ledger 用真实 Session 隔离外部 call_id；槽位与 call_id 的外形都不能代替归属键。
type Ledger interface {
	ClaimStarted(sessionID, callID string, rec *nodesdk.Record) (bool, *nodesdk.Record, error)
	CompleteStarted(sessionID, callID string, rec *nodesdk.Record) error
	Get(sessionID, callID string) (*nodesdk.Record, error)
	Put(sessionID, callID string, r *nodesdk.Record) error
	Forget(sessionID string) error
	Prune(before time.Time) error
	// HasSession 包含过期未清理的记录，供删除不变量在内存与 PostgreSQL 上使用。
	HasSession(sessionID string) (bool, error)
}

// ContextLedger 为沙箱账本提供显式 context.Context 传播，支持请求取消、超时与分布式追踪透传。
type ContextLedger interface {
	Ledger
	ClaimStartedContext(ctx context.Context, sessionID, callID string, rec *nodesdk.Record) (bool, *nodesdk.Record, error)
	CompleteStartedContext(ctx context.Context, sessionID, callID string, rec *nodesdk.Record) error
	GetContext(ctx context.Context, sessionID, callID string) (*nodesdk.Record, error)
	PutContext(ctx context.Context, sessionID, callID string, r *nodesdk.Record) error
	ForgetContext(ctx context.Context, sessionID string) error
	PruneContext(ctx context.Context, before time.Time) error
	HasSessionContext(ctx context.Context, sessionID string) (bool, error)
}

// ForgetWithContext 在账本实现 ContextLedger 时沿用调用方上下文，否则退回无上下文 Forget。
func ForgetWithContext(ctx context.Context, l Ledger, sessionID string) error {
	if cl, ok := l.(ContextLedger); ok {
		return cl.ForgetContext(ctx, sessionID)
	}
	return l.Forget(sessionID)
}

// HasSessionWithContext 在账本实现 ContextLedger 时沿用调用方上下文。
func HasSessionWithContext(ctx context.Context, l Ledger, sessionID string) (bool, error) {
	if l == nil {
		return false, nil
	}
	if cl, ok := l.(ContextLedger); ok {
		return cl.HasSessionContext(ctx, sessionID)
	}
	return l.HasSession(sessionID)
}

// PruneWithContext 在账本实现 ContextLedger 时沿用调用方上下文。
func PruneWithContext(ctx context.Context, l Ledger, before time.Time) error {
	if l == nil {
		return nil
	}
	if cl, ok := l.(ContextLedger); ok {
		return cl.PruneContext(ctx, before)
	}
	return l.Prune(before)
}

// BindLedger 为一个沙箱的 Executor 固定 Session，保留三端 SDK 的账本契约。
func BindLedger(l Ledger, sessionID string) nodesdk.AtomicLedger {
	return boundLedger{Ledger: l, sessionID: sessionID}
}

// BindLedgerContext 在绑定 Session 的同时透传调用方上下文至 ContextLedger，保留 nodesdk.AtomicLedger 契约。
func BindLedgerContext(ctx context.Context, l Ledger, sessionID string) nodesdk.AtomicLedger {
	return boundLedger{Ledger: l, ctx: ctx, sessionID: sessionID}
}

type boundLedger struct {
	Ledger
	ctx       context.Context
	sessionID string
}

func (l boundLedger) context() context.Context {
	if l.ctx != nil {
		return l.ctx
	}
	return context.Background()
}

func (l boundLedger) Get(callID string) (*nodesdk.Record, error) {
	if cl, ok := l.Ledger.(ContextLedger); ok {
		return cl.GetContext(l.context(), l.sessionID, callID)
	}
	return l.Ledger.Get(l.sessionID, callID)
}

func (l boundLedger) ClaimStarted(callID string, rec *nodesdk.Record) (bool, *nodesdk.Record, error) {
	if rec == nil || l.sessionID == "" || rec.SessionID != l.sessionID {
		return false, nil, fmt.Errorf("sandbox ledger: session mismatch")
	}
	if cl, ok := l.Ledger.(ContextLedger); ok {
		return cl.ClaimStartedContext(l.context(), l.sessionID, callID, rec)
	}
	return l.Ledger.ClaimStarted(l.sessionID, callID, rec)
}

func (l boundLedger) CompleteStarted(callID string, r *nodesdk.Record) error {
	if r == nil || l.sessionID == "" || r.SessionID != l.sessionID {
		return nodesdk.ErrClaimLost
	}
	if cl, ok := l.Ledger.(ContextLedger); ok {
		return cl.CompleteStartedContext(l.context(), l.sessionID, callID, r)
	}
	return l.Ledger.CompleteStarted(l.sessionID, callID, r)
}

func (l boundLedger) Put(callID string, r *nodesdk.Record) error {
	if cl, ok := l.Ledger.(ContextLedger); ok {
		return cl.PutContext(l.context(), l.sessionID, callID, r)
	}
	return l.Ledger.Put(l.sessionID, callID, r)
}

func (l boundLedger) Forget(sessionID string) error {
	if sessionID != l.sessionID {
		return fmt.Errorf("sandbox ledger: session mismatch")
	}
	return ForgetWithContext(l.context(), l.Ledger, sessionID)
}

// MemLedger 每个 Session 共用一份 SDK 内存账本，控制器接管时仍能读到 started。
type MemLedger struct {
	mu       sync.Mutex
	sessions map[string]*nodesdk.MemLedger
}

func NewMemLedger() *MemLedger {
	return &MemLedger{sessions: map[string]*nodesdk.MemLedger{}}
}

var _ ContextLedger = (*MemLedger)(nil)

func (m *MemLedger) Get(sessionID, callID string) (*nodesdk.Record, error) {
	return m.GetContext(context.Background(), sessionID, callID)
}

func (m *MemLedger) GetContext(ctx context.Context, sessionID, callID string) (*nodesdk.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sessionID == "" {
		return nil, fmt.Errorf("sandbox ledger: Session is required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if l := m.sessions[sessionID]; l != nil {
		return l.Get(callID)
	}
	return &nodesdk.Record{}, nil
}

func (m *MemLedger) sessionLedger(sessionID string) *nodesdk.MemLedger {
	l := m.sessions[sessionID]
	if l == nil {
		l = nodesdk.NewMemLedger()
		m.sessions[sessionID] = l
	}
	return l
}

func (m *MemLedger) ClaimStarted(sessionID, callID string, rec *nodesdk.Record) (bool, *nodesdk.Record, error) {
	return m.ClaimStartedContext(context.Background(), sessionID, callID, rec)
}

func (m *MemLedger) ClaimStartedContext(ctx context.Context, sessionID, callID string, rec *nodesdk.Record) (bool, *nodesdk.Record, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	if sessionID == "" || rec == nil || rec.SessionID != sessionID {
		return false, nil, fmt.Errorf("sandbox ledger: session mismatch")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := *rec
	if cp.UpdatedAt.IsZero() {
		cp.UpdatedAt = time.Now()
	}
	return m.sessionLedger(sessionID).ClaimStarted(callID, &cp)
}

func (m *MemLedger) CompleteStarted(sessionID, callID string, r *nodesdk.Record) error {
	return m.CompleteStartedContext(context.Background(), sessionID, callID, r)
}

func (m *MemLedger) CompleteStartedContext(ctx context.Context, sessionID, callID string, r *nodesdk.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil || sessionID == "" || r.SessionID != sessionID {
		return nodesdk.ErrClaimLost
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	l := m.sessions[sessionID]
	if l == nil {
		return nodesdk.ErrClaimLost
	}
	cp := *r
	if cp.UpdatedAt.IsZero() {
		cp.UpdatedAt = time.Now()
	}
	return l.CompleteStarted(callID, &cp)
}

func (m *MemLedger) Put(sessionID, callID string, r *nodesdk.Record) error {
	return m.PutContext(context.Background(), sessionID, callID, r)
}

func (m *MemLedger) PutContext(ctx context.Context, sessionID, callID string, r *nodesdk.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sessionID == "" || r.SessionID != sessionID {
		return fmt.Errorf("sandbox ledger: session mismatch")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	l := m.sessionLedger(sessionID)
	cp := *r
	if cp.UpdatedAt.IsZero() {
		cp.UpdatedAt = time.Now()
	}
	return l.Put(callID, &cp)
}

func (m *MemLedger) Forget(sessionID string) error {
	return m.ForgetContext(context.Background(), sessionID)
}

func (m *MemLedger) ForgetContext(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.sessions, sessionID)
	return nil
}

func (m *MemLedger) Prune(before time.Time) error {
	return m.PruneContext(context.Background(), before)
}

func (m *MemLedger) PruneContext(ctx context.Context, before time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for sid, l := range m.sessions {
		if err := l.Prune(before); err != nil {
			return err
		}
		if !l.HasSession(sid) {
			delete(m.sessions, sid)
		}
	}
	return nil
}

func (m *MemLedger) HasSession(sessionID string) (bool, error) {
	return m.HasSessionContext(context.Background(), sessionID)
}

func (m *MemLedger) HasSessionContext(ctx context.Context, sessionID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	l := m.sessions[sessionID]
	return l != nil && l.HasSession(sessionID), nil
}
