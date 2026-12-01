package memory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"yanshi/internal/consent"
	"yanshi/internal/lifecycle"
	"yanshi/internal/policy"
	"yanshi/internal/session"
)

// Subject 由受信入口从已验证的对话或管理请求派生。
type Subject struct {
	BusinessLine, EndUser    string
	SessionID, RunID, CallID string
}

// Query 只决定候选形状。访问范围与时间由内核按主体决定。
type Query struct {
	Own, History    bool
	Category        Category
	ExcludeID       string
	Limit, PerScope int
	Vector          *Vector
}

// Reader 的每次读取均使用入口绑定的主体和上下文。
type Reader interface {
	Candidates(Query) ([]Hit, error)
	Read([]string, bool) ([]Hit, error)
}

type readView struct {
	ctx       context.Context
	authority *Authority
	subject   Subject
	auditMu   sync.Mutex
	audited   map[string]bool
}

func (s *Authority) Reader(ctx context.Context, who Subject) Reader {
	return s.reader(ctx, who)
}

func (s *Authority) reader(ctx context.Context, who Subject) *readView {
	return &readView{ctx: ctx, authority: s, subject: who, audited: make(map[string]bool)}
}

// OpenRecall 把候选读取与提交前权威复核绑定到同一个 Run。排序器仅取得 Reader。
func (s *Authority) OpenRecall(ctx context.Context, who Subject) (Reader, func([]string, int) ([]Hit, policy.TaintContext, error)) {
	r := s.reader(ctx, who)
	return r, func(ids []string, limit int) ([]Hit, policy.TaintContext, error) {
		if len(ids) > limit {
			ids = ids[:limit]
		}
		hits, taint, err := r.read(r.ctx, ids, false)
		// 即使排序失败或没有命中，也由内核确认 Session 是否仍然活跃。
		if checkErr := s.checkSession(r.ctx, who.SessionID); errors.Is(checkErr, ErrNotFound) {
			return nil, policy.TaintContext{}, session.ErrGone
		} else if checkErr != nil {
			return nil, policy.TaintContext{}, errors.Join(err, checkErr)
		}
		if err == nil {
			err = r.audit(r.ctx, hits, false)
		}
		return hits, taint, err
	}
}

func (r *readView) Candidates(q Query) ([]Hit, error) {
	hits, taint, err := r.candidates(q)
	if err == nil {
		policy.RecordRead(r.ctx, taint)
	}
	return hits, err
}

func (r *readView) candidates(q Query) ([]Hit, policy.TaintContext, error) {
	ctx := r.ctx
	var none policy.TaintContext
	if err := ctx.Err(); err != nil {
		return nil, none, err
	}
	s, who := r.authority, r.subject
	if s.Store == nil {
		return nil, none, policy.ErrDenied
	}
	scopes, err := s.scopes(ctx, who.EndUser, who.BusinessLine, s.Clock.Now(), q.Own)
	if err != nil || len(scopes) == 0 {
		return nil, none, err
	}
	if q.Category != "" {
		scopes = slices.DeleteFunc(scopes, func(sc Scope) bool {
			return len(sc.Categories) > 0 && !slices.Contains(sc.Categories, q.Category)
		})
		for i := range scopes {
			scopes[i].Categories = []Category{q.Category}
		}
	}
	if len(scopes) == 0 {
		return nil, none, nil
	}
	now := s.Clock.Now()
	at := now
	if q.History {
		at = Everything
	}
	limit := q.Limit
	if q.PerScope > 0 {
		limit = len(scopes) * q.PerScope
	}
	var hits []Hit
	if limit <= 0 {
		return nil, none, nil
	}
	if q.Vector != nil {
		hits, err = s.Store.Nearest(ctx, who.EndUser, scopes, at, *q.Vector, limit)
	} else {
		var rows []*Memory
		rows, err = s.Store.List(ctx, who.EndUser, scopes, at, limit)
		for _, m := range rows {
			hits = append(hits, Hit{Memory: m})
		}
	}
	if err != nil {
		return nil, none, err
	}
	if q.ExcludeID != "" {
		hits = slices.DeleteFunc(hits, func(h Hit) bool { return h.Memory != nil && h.ID == q.ExcludeID })
	}
	return r.authorizedHits(ctx, hits, scopes, q.History)
}

func (r *readView) inScope(m *Memory, scopes []Scope, history bool) bool {
	return m != nil && m.EndUser == r.subject.EndUser &&
		(history && m.BusinessLine == r.subject.BusinessLine || validAt(m, r.authority.Clock.Now())) &&
		slices.ContainsFunc(scopes, func(scope Scope) bool { return scope.Allows(m) })
}

func (r *readView) Read(ids []string, history bool) ([]Hit, error) {
	hits, taint, err := r.read(r.ctx, ids, history)
	if err == nil {
		policy.RecordRead(r.ctx, taint)
	}
	return hits, err
}

func (r *readView) read(ctx context.Context, ids []string, history bool) ([]Hit, policy.TaintContext, error) {
	var taint policy.TaintContext
	if err := ctx.Err(); err != nil {
		return nil, taint, err
	}
	if len(ids) == 0 {
		return nil, taint, nil
	}
	s, who := r.authority, r.subject
	if s.Store == nil {
		return nil, taint, policy.ErrDenied
	}
	scopes, err := s.Scopes(ctx, who.EndUser, who.BusinessLine, s.Clock.Now())
	if err != nil || len(scopes) == 0 {
		return nil, taint, err
	}
	var hits []Hit
	seen := make(map[string]bool)
	for _, id := range ids {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		m, err := s.Store.Get(ctx, who.EndUser, id)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, taint, err
		}
		if m == nil || m.ID != id {
			continue
		}
		h := Hit{Memory: m}
		if s.RecordedOn != nil {
			h.Recorded = s.RecordedOn(m.CreatedAt)
		}
		hits = append(hits, h)
	}
	return r.authorizedHits(ctx, hits, scopes, history)
}

func (r *readView) authorizedHits(ctx context.Context, hits []Hit, scopes []Scope, history bool) ([]Hit, policy.TaintContext, error) {
	s, who := r.authority, r.subject
	taints := make(map[string]policy.TaintContext, len(hits))
	out := hits[:0]
	for _, h := range hits {
		if !r.inScope(h.Memory, scopes, history) {
			continue
		}
		t, err := s.authorizeRead(ctx, who.BusinessLine, h.Memory)
		if err != nil {
			continue
		}
		copy := *h.Memory
		h.Memory = &copy
		out = append(out, h)
		taints[h.ID] = t
	}
	out, err := r.sealReads(ctx, out)
	var taint policy.TaintContext
	if err != nil {
		return nil, taint, err
	}
	for _, hit := range out {
		taint = policy.Merge(taint, taints[hit.ID])
	}
	if len(out) == 0 {
		return nil, taint, nil
	}
	// 授权和封读复查都会跳过行，底层数组不能跨过受管读取边界。
	return slices.Clip(slices.Clone(out)), taint, nil
}

// sealReads 复查读取与审计之间的封读屏障。失败时不交出正文。
func (r *readView) sealReads(ctx context.Context, hits []Hit) ([]Hit, error) {
	if len(hits) == 0 {
		return hits, nil
	}
	if err := r.audit(ctx, hits, true); err != nil {
		return nil, err
	}
	s, who := r.authority, r.subject
	if err := s.checkSession(ctx, who.SessionID); err != nil {
		return nil, err
	}
	if blocked, err := s.ReadBlocked(ctx, who.BusinessLine, who.EndUser); err != nil || blocked {
		return nil, err
	}
	blocked := map[string]bool{who.BusinessLine: false}
	out := hits[:0]
	for _, hit := range hits {
		gone, checked := blocked[hit.BusinessLine]
		if !checked {
			var err error
			gone, err = s.ReadBlocked(ctx, hit.BusinessLine, who.EndUser)
			if err != nil {
				return nil, err
			}
			blocked[hit.BusinessLine] = gone
		}
		if !gone {
			out = append(out, hit)
		}
	}
	return out, nil
}

func (r *readView) audit(ctx context.Context, hits []Hit, internal bool) error {
	s, who := r.authority, r.subject
	if who.SessionID == "" || who.RunID == "" {
		return nil
	}
	r.auditMu.Lock()
	defer r.auditMu.Unlock()
	var writes []Access
	for _, h := range hits {
		if !internal || !r.audited[h.ID] {
			writes = append(writes, Access{MemoryID: h.ID, Owner: h.BusinessLine, EndUser: who.EndUser, Reader: who.BusinessLine,
				SessionID: who.SessionID, RunID: who.RunID, At: s.Clock.Now(), InternalRead: internal})
		}
	}
	if err := s.RecordAccess(ctx, writes); err != nil {
		return err
	}
	if internal {
		for _, a := range writes {
			r.audited[a.MemoryID] = true
		}
	}
	return nil
}

// Editor 仅供绑定的写入调用使用，Reader 的具体类型没有写入方法。
type Editor interface {
	Reader
	Consent(consent.Kind) (bool, error)
	Save(WriteRequest, WriteOptions) (*Memory, error)
}

type editor struct {
	*readView
	command *writeCommand
}

func (s *Authority) Editor(ctx context.Context, who Subject) Editor {
	return &editor{readView: s.reader(ctx, who)}
}

func (e *editor) Consent(kind consent.Kind) (bool, error) {
	return e.authority.subjectConsent(e.ctx, e.subject, kind)
}

func (s *Authority) subjectConsent(ctx context.Context, who Subject, kind consent.Kind) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.consentAllowed(ctx, who.BusinessLine, who.EndUser, kind)
}

type consentCheckKey struct{}

// WithConsentCheck 只授权预检查读取主体的同意状态。
func (s *Authority) WithConsentCheck(ctx context.Context, who Subject) context.Context {
	ctx = WithReader(WithForgetter(ctx, nil), nil)
	return context.WithValue(ctx, consentCheckKey{}, func(kind consent.Kind) (bool, error) {
		return s.subjectConsent(ctx, who, kind)
	})
}

func CheckConsent(ctx context.Context, kind consent.Kind) (bool, error) {
	if check, ok := ctx.Value(consentCheckKey{}).(func(consent.Kind) (bool, error)); ok {
		return check(kind)
	}
	if e := EditorFromContext(ctx); e != nil {
		return e.Consent(kind)
	}
	return false, ErrRejected
}

type Forgetter interface {
	Forget(string) error
}

type forgetter struct {
	ctx       context.Context
	authority *Authority
	subject   Subject
	target    string
}

func (f forgetter) Forget(id string) error {
	ctx := f.ctx
	if err := ctx.Err(); err != nil {
		return err
	}
	if id != f.target {
		return ErrRejected
	}
	s, who := f.authority, f.subject
	if err := s.checkSession(ctx, who.SessionID); err != nil {
		return err
	}
	if blocked, err := s.ReadBlocked(ctx, who.BusinessLine, who.EndUser); err != nil || blocked {
		return errors.Join(ErrNotFound, err)
	}
	return s.Forget(ctx, who.BusinessLine, who.EndUser, id)
}

type forgetterKey struct{}

func WithForgetter(ctx context.Context, f Forgetter) context.Context {
	return context.WithValue(ctx, forgetterKey{}, f)
}

func ForgetterFromContext(ctx context.Context) Forgetter {
	f, _ := ctx.Value(forgetterKey{}).(Forgetter)
	return f
}

type readerKey struct{}

func WithReader(ctx context.Context, r Reader) context.Context {
	return context.WithValue(ctx, readerKey{}, r)
}

func ReaderFromContext(ctx context.Context) Reader {
	r, _ := ctx.Value(readerKey{}).(Reader)
	return r
}

func EditorFromContext(ctx context.Context) Editor {
	e, _ := ReaderFromContext(ctx).(Editor)
	return e
}

// validAt 为跨线受管读取拦截已失效或过期的历史。
func validAt(m *Memory, at time.Time) bool {
	return m.SupersededBy == "" && (m.ValidUntil.IsZero() || at.Before(m.ValidUntil))
}

// checkSession 与写后复查一样，兼容不带来源 Session 的导入和测试。
func (s *Authority) checkSession(ctx context.Context, sid string) error {
	if s.Deletions == nil || sid == "" {
		return nil
	}
	gone, err := lifecycle.Deleted(ctx, s.Deletions, sid)
	if gone {
		return fmt.Errorf("%w: session %s", ErrNotFound, sid)
	}
	return err
}
