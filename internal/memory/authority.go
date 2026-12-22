package memory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/policy"
	"yanshi/internal/summary"
)

type Deletions = lifecycle.Deletions

// WriteRequest 只携带披露裁决与来源绑定需要的写入身份和命令。
type WriteRequest struct {
	BusinessLine, EndUser string
	SessionID, CallID     string
	Category              Category
	Content               string
	// HasOptions 表示命令超出可绑定的新增语义。
	HasOptions bool
}

type DisclosureChecker interface {
	AuthorizeDisclosure(context.Context, policy.DisclosureRequest) (policy.DisclosureDecision, error)
}

// Authority 管理记忆的安全边界，分类标识由装配层登记。
type Authority struct {
	Store                       Store
	Grants                      Grants
	Deletions                   Deletions
	Clock                       clock.Clock
	IDs                         ids.Generator
	IdentityDomain              func(string) (string, bool)
	Disclosure                  DisclosureChecker
	Labels                      func(Category) ([]string, bool)
	ConsentAllowed              func(context.Context, string, string, consent.Kind) (bool, error)
	Classify                    func(Category, string) ([]string, bool)
	Categories                  []Category
	Duplicate                   func(string, string) bool
	RecordedOn                  func(time.Time) string
	KeepSuperseded, KeepExpired time.Duration
	ValidateReplacement         func(*Memory, Category, time.Time) error
}

// sameIdentityDomain 报告两条业务线能否互相创建或生效 Memory Grant（ADR-0064）。
// 未配置 IdentityDomain 时不限制；配置后双方都须已登记，且声明了相同的非空身份域。
// 身份域为空表示独占，不与任何其他业务线同域（即便另一方把 identity_domain 写成前者的名称）。
func (s Authority) sameIdentityDomain(a, b string) bool {
	if s.IdentityDomain == nil {
		return true
	}
	da, okA := s.IdentityDomain(a)
	db, okB := s.IdentityDomain(b)
	return okA && okB && da != "" && da == db
}

// ReadBlocked 检查账号擦除屏障，供受管索引和正文读取共用。
func (s Authority) ReadBlocked(ctx context.Context, line, user string) (bool, error) {
	return lifecycle.EndUserDeleted(ctx, s.Deletions, line, user)
}

// Scopes 返回业务线 reader 在 t 时可读取的范围：本业务线的全部，加上 EndUser 有效授权的类别。
// 授权在每次检索时实时读取，撤销立即生效（ADR-0016）。
func (s Authority) Scopes(ctx context.Context, endUser, reader string, t time.Time) ([]Scope, error) {
	return s.scopes(ctx, endUser, reader, t, false)
}

func (s Authority) scopes(ctx context.Context, endUser, reader string, t time.Time, own bool) ([]Scope, error) {
	if endUser == "" || reader == "" {
		return nil, nil
	}
	blocked, err := s.ReadBlocked(ctx, reader, endUser)
	if err != nil || blocked {
		return nil, err
	}
	scopes := []Scope{{BusinessLine: reader}}
	allowed, err := s.allowedCategories(ctx, reader, endUser, s.Categories)
	if err != nil {
		return nil, err
	}
	if len(s.Categories) != 0 {
		scopes[0].Categories = allowed
		if len(allowed) == 0 {
			scopes = scopes[:0]
		}
	}
	if own || s.Grants == nil {
		return scopes, nil
	}
	grants, err := s.Grants.ToReader(ctx, endUser, reader)
	if err != nil {
		return nil, err
	}
	byFrom := map[string][]Category{}
	var order []string
	for _, g := range grants {
		if g == nil || g.EndUser != endUser || g.To != reader || !g.ActiveAt(t) ||
			g.From == reader || !s.sameIdentityDomain(g.From, reader) {
			continue
		}
		if _, ok := byFrom[g.From]; !ok {
			order = append(order, g.From)
		}
		for _, c := range g.Categories {
			if !slices.Contains(byFrom[g.From], c) {
				byFrom[g.From] = append(byFrom[g.From], c)
			}
		}
	}
	slices.Sort(order)
	for _, from := range order {
		cats := byFrom[from]
		if len(cats) == 0 {
			continue
		}
		blocked, err := s.ReadBlocked(ctx, from, endUser)
		if err != nil {
			return nil, err
		}
		if !blocked {
			cats, err = s.allowedCategories(ctx, from, endUser, cats)
			if err != nil {
				return nil, err
			}
			if len(cats) > 0 {
				slices.Sort(cats)
				scopes = append(scopes, Scope{BusinessLine: from, Categories: cats})
			}
		}
	}
	return scopes, nil
}

// CreateGrant 记录 EndUser 允许业务线 to 读取自己在业务线 from 中 categories 类别的 Memory。
func (s Authority) CreateGrant(ctx context.Context, endUser, from, to string, categories []Category, expires time.Time, valid func(Category) bool) (*Grant, error) {
	if from == "" || to == "" || from == to {
		return nil, fmt.Errorf("%w: a grant needs two different business lines", ErrRejected)
	}
	if s.IdentityDomain != nil {
		fromDomain, fromKnown := s.IdentityDomain(from)
		if !fromKnown {
			return nil, fmt.Errorf("%w: unknown business line %q", ErrRejected, from)
		}
		toDomain, toKnown := s.IdentityDomain(to)
		if !toKnown {
			return nil, fmt.Errorf("%w: unknown business line %q", ErrRejected, to)
		}
		if fromDomain == "" || fromDomain != toDomain {
			return nil, fmt.Errorf("%w: business lines %q and %q must share an identity domain", ErrRejected, from, to)
		}
	}
	if len(categories) == 0 {
		return nil, fmt.Errorf("%w: at least one category is required", ErrRejected)
	}
	for _, c := range categories {
		if valid != nil && !valid(c) {
			return nil, fmt.Errorf("%w: unknown category %q", ErrRejected, c)
		}
	}
	id, err := s.IDs.ForEndUser("grant", endUser)
	if err != nil {
		return nil, err
	}
	g := &Grant{ID: id, EndUser: endUser, From: from, To: to, Categories: slices.Clone(categories),
		CreatedAt: s.Clock.Now(), ExpiresAt: expires}
	// 写入报错也继续复查，覆盖存储已生效但确认丢失的情况。
	createErr := s.Grants.Create(ctx, g)
	// Grant 涉及两个业务线；只查发起方会让另一方注销后留下实名授权。
	for _, businessLine := range []string{from, to} {
		withdraw := func(ctx context.Context, _ *lifecycle.EndUserTombstone) error {
			return s.Grants.DeleteBusinessLine(ctx, endUser, businessLine)
		}
		gone, err := lifecycle.RecheckEndUser(ctx, s.Deletions, businessLine, endUser, withdraw)
		if gone {
			return nil, errors.Join(ErrNotFound, err)
		}
		if err != nil {
			return nil, errors.Join(createErr, err)
		}
	}
	if createErr != nil {
		return nil, createErr
	}
	return g, nil
}

// DeleteEndUser 删除 EndUser 在业务线中的全部 Memory，以及涉及该业务线的全部授权（注销账号）。
func (s Authority) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	if s.Store != nil {
		if err := s.Store.DeleteEndUser(ctx, businessLine, endUser); err != nil {
			return err
		}
	}
	if s.Grants == nil {
		return nil
	}
	return s.Grants.DeleteBusinessLine(ctx, endUser, businessLine)
}

// RecordAccess 记录召回（不含内容）。
func (s Authority) RecordAccess(ctx context.Context, accesses []Access) error {
	if len(accesses) == 0 {
		return nil
	}
	return s.Store.RecordAccess(ctx, accesses)
}

// Accesses 返回 EndUser 在业务线 owner 中的 Memory 被读取的记录。
func (s Authority) Accesses(ctx context.Context, endUser, owner string, since time.Time, limit int) ([]Access, error) {
	if blocked, err := s.ReadBlocked(ctx, owner, endUser); err != nil || blocked {
		return nil, err
	}
	return s.Store.Accesses(ctx, endUser, owner, since, limit)
}

// ListGrants 返回 EndUser 涉及业务线 businessLine 的全部授权（含已撤销）。
// 配置了 IdentityDomain 时，跳过任一方未登记或不在同一身份域的授权（ADR-0064）。
func (s Authority) ListGrants(ctx context.Context, endUser, businessLine string) ([]*Grant, error) {
	if blocked, err := s.ReadBlocked(ctx, businessLine, endUser); err != nil || blocked {
		return nil, err
	}
	list, err := s.Grants.List(ctx, endUser, businessLine)
	if err != nil || s.IdentityDomain == nil {
		return list, err
	}
	out := make([]*Grant, 0, len(list))
	for _, g := range list {
		if s.sameIdentityDomain(g.From, g.To) {
			out = append(out, g)
		}
	}
	return out, nil
}

// RevokeGrant 撤销 EndUser 的一条授权；调用方所在的业务线须是授权的一方。撤销立即生效（ADR-0016）。
func (s Authority) RevokeGrant(ctx context.Context, endUser, businessLine, id string) error {
	g, err := s.Grants.Get(ctx, endUser, id)
	if err != nil || g.EndUser != endUser || (g.From != businessLine && g.To != businessLine) {
		return fmt.Errorf("%w: grant %s", ErrNotFound, id)
	}
	return s.Grants.Revoke(ctx, endUser, id, s.Clock.Now())
}

func (s Authority) AuthorizeWrite(ctx context.Context, r WriteRequest) (time.Time, error) {
	stored, known := s.classification(r.Category, r.BusinessLine)
	if !known || s.Classify == nil {
		return time.Time{}, policy.ErrDenied
	}
	labels, known := s.Classify(r.Category, r.Content)
	if !known || !s.persistableLabels(r, policy.DeclareConsentLabels(labels, r.BusinessLine)) {
		return time.Time{}, policy.ErrDenied
	}
	if err := s.checkCategoryConsent(ctx, r.BusinessLine, r.EndUser, stored.Labels); err != nil {
		return time.Time{}, err
	}
	t := policy.WriteContext(ctx, r.SessionID, r.CallID)
	check, bound := ctx.Value(sourceWriteKey{}).(sourceWriteCheck)
	if s.Disclosure == nil && !t.Restricted() && !bound {
		// 旧装配使用兼容组件的分类预检与运行时审批。
		return t.ExpiresAt, nil
	}
	req := policy.DisclosureRequest{Exit: policy.ExitMemoryScheduleWrite, TaintContext: t,
		SessionID: r.SessionID, BusinessLine: r.BusinessLine, EndUser: r.EndUser, Destination: "memory", Local: true}
	if bound {
		var err error
		req, err = check(ctx, r)
		if err != nil {
			return time.Time{}, errors.Join(policy.ErrDenied, err)
		}
		// 始末两次核验都只能收紧，开始时的风险标签和目的端上界仍然有效。
		t.Mandatory = nil
		req.TaintContext = policy.Merge(req.TaintContext, t)
	} else {
		req.TaintContext = policy.Merge(req.TaintContext, stored)
		req.ExplicitApproved, req.ApprovalExpiresAt = t.ExplicitApproved, t.ApprovalExpiresAt
	}
	if !s.persistableLabels(r, req.TaintContext) {
		return time.Time{}, policy.ErrDenied
	}
	checker := s.Disclosure
	if checker == nil {
		checker = &policy.Evaluator{Clock: s.Clock}
	}
	d, err := checker.AuthorizeDisclosure(ctx, req)
	if err != nil || d.Decision != policy.Allow {
		return time.Time{}, errors.Join(policy.ErrDenied, err)
	}
	if !s.persistableLabels(r, policy.TaintContext{Labels: d.Labels, ConsentOrigins: d.ConsentOrigins}) {
		return time.Time{}, policy.ErrDenied
	}
	return t.ExpiresAt, nil
}

func (s Authority) authorizeRead(ctx context.Context, reader string, m *Memory) (policy.TaintContext, error) {
	stored, err := s.historyClassification(ctx, m)
	if err != nil {
		return policy.TaintContext{}, err
	}
	if err := s.checkCategoryConsent(ctx, m.BusinessLine, m.EndUser, stored.Labels); err != nil {
		return policy.TaintContext{}, err
	}
	t := readTaint(reader, m, stored)
	if s.Disclosure == nil || (reader == m.BusinessLine && len(stored.Labels) == 0) {
		return t, nil
	}
	d, err := s.Disclosure.AuthorizeDisclosure(ctx, policy.DisclosureRequest{
		Exit: policy.ExitMemoryScheduleWrite, Local: reader == m.BusinessLine,
		BusinessLine: m.BusinessLine, EndUser: m.EndUser, SessionID: m.SourceSession,
		Destination: "memory:" + reader, DestinationBusinessLine: reader, AllowedLabels: t.Labels, TaintContext: t,
	})
	if err != nil || d.Decision != policy.Allow {
		return policy.TaintContext{}, errors.Join(policy.ErrDenied, err)
	}
	return t, nil
}

// historyClassification 合并同主体替换链上的全部类别约束。缺失或损坏的后继不能证明旧正文可读。
func (s Authority) historyClassification(ctx context.Context, m *Memory) (policy.TaintContext, error) {
	t, known := s.classification(m.Category, m.BusinessLine)
	if !known {
		return policy.TaintContext{}, policy.ErrDenied
	}
	if m.SupersededBy == "" {
		return t, nil
	}
	seen := map[string]bool{m.ID: true}
	for id := m.SupersededBy; id != ""; {
		if seen[id] {
			return policy.TaintContext{}, policy.ErrDenied
		}
		seen[id] = true
		next, err := s.Store.Get(ctx, m.EndUser, id)
		if errors.Is(err, ErrNotFound) || err == nil && (next == nil || next.ID != id || next.BusinessLine != m.BusinessLine || next.EndUser != m.EndUser) {
			return policy.TaintContext{}, policy.ErrDenied
		}
		if err != nil {
			return policy.TaintContext{}, err
		}
		labels, known := s.classification(next.Category, m.BusinessLine)
		if !known {
			return policy.TaintContext{}, policy.ErrDenied
		}
		t = policy.Merge(t, labels)
		id = next.SupersededBy
	}
	return t, nil
}

func readTaint(reader string, m *Memory, t policy.TaintContext) policy.TaintContext {
	t.Provenance = v1.Provenance_PROVENANCE_PLATFORM_SYSTEM
	if reader != m.BusinessLine {
		t.Labels = append(t.Labels, "origin:bl:"+m.BusinessLine)
	}
	if len(t.Labels) == 0 {
		return policy.TaintContext{}
	}
	t.Sources = []policy.SourceRef{{BusinessLine: m.BusinessLine, Kind: "memory", ID: m.ID, VersionRef: reader}}
	return t
}

func (s Authority) classification(category Category, owner string) (policy.TaintContext, bool) {
	if s.Labels == nil {
		return policy.TaintContext{}, false
	}
	labels, known := s.Labels(category)
	return policy.DeclareConsentLabels(labels, owner), known
}

func (s Authority) consentAllowed(ctx context.Context, line, user string, kind consent.Kind) (bool, error) {
	if s.ConsentAllowed == nil {
		return false, nil
	}
	return s.ConsentAllowed(ctx, line, user, kind)
}

func (s Authority) checkCategoryConsent(ctx context.Context, line, user string, labels []string) error {
	for _, kind := range policy.ConsentKinds(labels) {
		ok, err := s.consentAllowed(ctx, line, user, kind)
		if err != nil {
			return err
		}
		if !ok {
			return policy.ErrDenied
		}
	}
	return nil
}

func (s Authority) allowedCategories(ctx context.Context, line, user string, categories []Category) ([]Category, error) {
	var out []Category
	for _, cat := range categories {
		taint, known := s.classification(cat, line)
		if !known {
			continue
		}
		err := s.checkCategoryConsent(ctx, line, user, taint.Labels)
		if errors.Is(err, policy.ErrDenied) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, cat)
	}
	return out, nil
}

// persistableLabels 兼容存储仅能由写入方和分类恢复标签。A2A 专用禁发标签不限制记忆写入。
func (s Authority) persistableLabels(r WriteRequest, t policy.TaintContext) bool {
	stored, known := s.classification(r.Category, r.BusinessLine)
	if !known {
		return false
	}
	for _, label := range t.Labels {
		if label != policy.UntrustedExternal && label != policy.NoThirdPartyA2A &&
			label != "origin:bl:"+r.BusinessLine && !slices.Contains(stored.Labels, label) {
			return false
		}
	}
	for _, origin := range t.ConsentOrigins {
		if origin.BusinessLine != "" && origin.BusinessLine != r.BusinessLine {
			return false
		}
	}
	return true
}

// CheckSource 核验引用指向的记录仍存在，且跨线读取仍满足 Grant 与该记录的同意约束。
func (s Authority) CheckSource(ctx context.Context, bl, eu string, src summary.SourceVersion) (bool, string, error) {
	if s.Store == nil {
		return true, "source_erased", nil
	}
	m, err := s.Store.Get(ctx, eu, src.ID)
	if errors.Is(err, ErrNotFound) || (err == nil && (m == nil || m.BusinessLine != bl || m.EndUser != eu)) {
		return true, "source_erased", nil
	}
	if err != nil {
		return false, "", err
	}
	taint, err := s.historyClassification(ctx, m)
	if errors.Is(err, policy.ErrDenied) {
		return true, "unknown_memory_category", nil
	}
	if err != nil {
		return false, "", err
	}
	if err := s.checkCategoryConsent(ctx, bl, eu, taint.Labels); err != nil {
		if errors.Is(err, policy.ErrDenied) {
			return true, "memory_consent_withdrawn", nil
		}
		return false, "", err
	}
	reader := src.VersionRef
	if reader == "" || reader == bl {
		return false, "", nil
	}
	scopes, err := s.Scopes(ctx, eu, reader, s.Clock.Now())
	if err != nil {
		return false, "", err
	}
	for _, scope := range scopes {
		if !scope.Allows(m) {
			continue
		}

		return false, "", nil
	}
	return true, "memory_grant_withdrawn", nil
}

// ForgetSession 调用方须已确认来源 Session 的业务线归属。
func (s Authority) ForgetSession(ctx context.Context, sessionID string) error {
	return s.Store.DeleteSession(ctx, sessionID)
}

func (s Authority) RecheckSessionWrite(ctx context.Context, sid, user, id string) error {
	withdraw := func(ctx context.Context) error { return s.Store.Delete(ctx, user, id) }
	gone, err := lifecycle.Recheck(ctx, s.Deletions, sid, withdraw)
	if err != nil && !gone {
		_ = withdraw(context.WithoutCancel(ctx))
	}
	if gone {
		return fmt.Errorf("%w: session %s", ErrNotFound, sid)
	}
	return err
}

func (s Authority) RecheckEndUserWrite(ctx context.Context, line, user string) (bool, error) {
	withdraw := func(ctx context.Context, _ *lifecycle.EndUserTombstone) error {
		return s.DeleteEndUser(ctx, line, user)
	}
	return lifecycle.RecheckEndUser(ctx, s.Deletions, line, user, withdraw)
}
