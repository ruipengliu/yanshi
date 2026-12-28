package policy

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

var ErrDenied = tracing.NewError("policy_denied", "disclosure denied")

// ErrWithdrawn 表示权威查询确认缺少授权或来源已撤回，区别于暂时无法核验。
var ErrWithdrawn = tracing.NewError("authority_withdrawn", "authority withdrawn")

// ErrSnapshotUnavailable 表示必需的恢复快照未通过核验，不能仅省略当前证据正文。
var ErrSnapshotUnavailable = tracing.NewError("snapshot_unavailable", "snapshot unavailable")

// ErrCheckUnavailable 表示策略或转发核验因外部依赖暂时不可用而无法给出权威结论，调用方可退避重试。
var ErrCheckUnavailable = tracing.NewError("policy_check_unavailable", "policy check unavailable")

// RelayPolicy 判定目的端是否获准转发非敏感外部来源数据；返回非 nil 错误表示暂时无法完成核验。
type RelayPolicy func(ctx context.Context, businessLine, destination string) (bool, error)

type ExitKind uint8

const (
	ExitReplyArtifact ExitKind = iota + 1
	ExitInteractionCard
	ExitCapabilityAdapter
	ExitMemoryScheduleWrite
	ExitExternalLoop
	ExitThirdPartyA2A
)

type DisclosureRequest struct {
	Exit ExitKind
	TaintContext
	SessionID, BusinessLine, EndUser     string
	Destination, DestinationBusinessLine string
	Local                                bool
	AllowedLabels                        []string
	Capability                           *v2.CapabilityVersion
	ArtifactRefs                         []string
	MandatoryValidator                   v2.MandatoryValidator
	// 精确快照可为保留型工件，不能用普通附件权限核验。
	ExactSnapshotArtifactRef string
	// AllowUntrusted 仅适用于目的端显式允许的非敏感数据。
	AllowUntrusted bool
	// ReadOnly 区分读取既有定时与创建新写入。
	ReadOnly bool
}

type DisclosureDecision struct {
	ConsentOrigins       []ConsentOrigin
	Decision             Decision
	RequiredApproval     bool
	Labels               []string
	Destinations         []string
	RestrictDestinations bool
}

type RiskHook interface {
	TightenDisclosure(context.Context, DisclosureRequest, DisclosureDecision) (DisclosureDecision, error)
}

type AuthoritativeRevocations interface {
	CheckAuthoritative(context.Context, string, string, []summary.SourceVersion) (bool, string, error)
}

type ArtifactCheck func(context.Context, string, string) (*artifact.Meta, error)

// AuthorityWatch 跟踪与一次流式响应相关的权威变更信号（同意撤回、来源撤回、工件封禁或删除）。
type AuthorityWatch struct {
	// Poll 非阻塞报告自上次检查以来是否收到任何权威失效或连接中断信号。
	Poll    func() bool
	Stop    func()
	Trusted bool
}

// AuthorityWatcher 为指定会话与用户订阅权威变更信号。
type AuthorityWatcher func(ctx context.Context, sessionID, endUser string) AuthorityWatch

type Evaluator struct {
	Consents    consent.Store
	Revocations AuthoritativeRevocations
	// CheckMemorySource 核验记忆归属及授予读取方的当前授权。
	CheckMemorySource   func(context.Context, string, string, summary.SourceVersion) (bool, string, error)
	ArtifactBlocked     ArtifactCheck
	CheckSnapshotSource func(ctx context.Context, sessionID, businessLine, endUser, ref string) error
	WatchAuthority      AuthorityWatcher
	Clock               clock.Clock
	MandatoryValidator  v2.MandatoryValidator
	Hooks               []RiskHook
}

// DisclosureFailure 保留核验失败的原始错误，供调用方区分暂时故障和明确拒绝。
type DisclosureFailure struct {
	reason string
	Cause  error
}

func (e *DisclosureFailure) Error() string {
	return fmt.Sprintf("%s: %s: %v", ErrDenied, e.reason, e.Cause)
}
func (e *DisclosureFailure) Unwrap() []error { return []error{ErrDenied, e.Cause} }

func deny(reason string, err error) (DisclosureDecision, error) {
	return DisclosureDecision{Decision: Deny}, &DisclosureFailure{reason: reason, Cause: err}
}

func denied(reason string) (DisclosureDecision, error) {
	return DisclosureDecision{Decision: Deny}, fmt.Errorf("%w: %s", ErrDenied, reason)
}

// CheckBoundary 核对纯数据约束，可在 Session 事务内再次执行。
func CheckBoundary(req DisclosureRequest) ([]string, error) {
	if req.Exit < ExitReplyArtifact || req.Exit > ExitThirdPartyA2A || provenanceRank(req.Provenance) == 7 {
		return nil, fmt.Errorf("%w: unknown exit or provenance", ErrDenied)
	}
	labels, err := NormalizeLabels(req.AppendLabels(nil))
	if err != nil {
		return nil, err
	}
	if req.Exit == ExitThirdPartyA2A && slices.Contains(labels, NoThirdPartyA2A) {
		return nil, fmt.Errorf("%w: capture disclosure to a third-party agent is prohibited", ErrDenied)
	}
	if req.RestrictDestinations && (req.Destination == "" || !slices.Contains(req.Destinations, req.Destination)) {
		return nil, fmt.Errorf("%w: destination outside permitted scope", ErrDenied)
	}
	if req.RestrictCapabilities && req.Capability != nil && len(IntersectCapabilityScope(req.CapabilityScope, []*v2.CapabilityVersion{req.Capability})) == 0 {
		return nil, fmt.Errorf("%w: capability version outside permitted scope", ErrDenied)
	}
	line := req.DestinationBusinessLine
	if line == "" && req.Local {
		line = req.BusinessLine
	}
	local := req.Local && line == req.BusinessLine && req.Exit != ExitExternalLoop && req.Exit != ExitThirdPartyA2A
	ownerReply := local && req.EndUser != "" && req.Destination == req.EndUser &&
		(req.Exit == ExitReplyArtifact || req.Exit == ExitInteractionCard)
	var unbound []string
	if ownerReply {
		unbound = req.unboundOrigins()
	}
	for _, label := range labels {
		if label == NoThirdPartyA2A {
			continue
		}
		origin, fromLine := strings.CutPrefix(label, businessLinePrefix)
		foreign := fromLine && origin != line
		if foreign && ownerReply && !slices.Contains(unbound, origin) && slices.ContainsFunc(req.Sources, func(s SourceRef) bool {
			return s.Kind == "memory" && s.ID != "" && s.BusinessLine == origin && s.VersionRef == line
		}) {
			// 静态检查只认绑定的来源。权威检查随后验证这条记忆及其 Grant。
			foreign = false
		}
		if (!local || req.AllowedLabels != nil || foreign || label == ThirdParty) &&
			!slices.Contains(req.AllowedLabels, label) {
			return nil, fmt.Errorf("%w: destination does not admit data labels", ErrDenied)
		}
	}
	return labels, nil
}

// CheckWindow 在阻塞操作后复核取消与期限，只能收紧已经取得的授权。
func (e *Evaluator) CheckWindow(ctx context.Context, req DisclosureRequest) error {
	if err := ctx.Err(); err != nil {
		return &DisclosureFailure{reason: "evaluation cancelled", Cause: err}
	}
	if req.ExpiresAt.IsZero() && !req.ExplicitApproved {
		return nil
	}
	if e.Clock == nil {
		return fmt.Errorf("%w: clock unavailable", ErrDenied)
	}
	now := e.Clock.Now()
	if (!req.ExpiresAt.IsZero() && !now.Before(req.ExpiresAt)) || (req.ExplicitApproved && !now.Before(req.ApprovalExpiresAt)) {
		return fmt.Errorf("%w: disclosure or approval expired", ErrDenied)
	}
	return nil
}

func (e *Evaluator) AuthorizeDisclosure(ctx context.Context, req DisclosureRequest) (DisclosureDecision, error) {
	if e == nil {
		e = &Evaluator{}
	}
	if err := txscope.RequireOutside(ctx); err != nil {
		return deny("invalid storage context", err)
	}
	labels, err := CheckBoundary(req)
	if err != nil {
		return DisclosureDecision{Decision: Deny}, err
	}
	if err := e.CheckWindow(ctx, req); err != nil {
		return DisclosureDecision{Decision: Deny}, err
	}
	for _, c := range req.Mandatory {
		if !e.MandatoryValidator.Accepts(c) && !req.MandatoryValidator.Accepts(c) {
			return denied("unknown mandatory constraint")
		}
	}
	d := DisclosureDecision{Labels: labels, Destinations: slices.Clone(req.Destinations), RestrictDestinations: req.RestrictDestinations}
	if needsApproval(req, labels) {
		d.Decision, d.RequiredApproval = RequireApproval, true
	}
	for _, hook := range e.Hooks {
		if err := e.CheckWindow(ctx, req); err != nil {
			return DisclosureDecision{Decision: Deny}, err
		}
		if hook == nil {
			return denied("risk hook unavailable")
		}
		// Hook 只拿到可独立修改的值，基础裁决和实际请求仍由内核持有。
		view := cloneRequest(req)
		// 保留既有风控 Hook 对全部工件引用的可见性。
		if req.ExactSnapshotArtifactRef != "" {
			view.ArtifactRefs = append(view.ArtifactRefs, req.ExactSnapshotArtifactRef)
		}
		view.Labels = slices.Clone(d.Labels)
		view.Destinations, view.RestrictDestinations = slices.Clone(d.Destinations), d.RestrictDestinations
		current := d
		current.Labels, current.Destinations = slices.Clone(d.Labels), slices.Clone(d.Destinations)
		result, err := hook.TightenDisclosure(ctx, view, current)
		if err != nil {
			return deny("risk hook failed", err)
		}
		d = Tighten(d, result)
	}
	if d.Decision == Deny {
		return denied("risk hook denied disclosure")
	}
	req.TaintContext = req.BindConsentOrigins(req.BusinessLine)
	// 风控追加的标签由本次裁决所属业务线声明，不能借用混读材料的声明方。
	for _, kind := range ConsentKinds(d.Labels) {
		if !slices.Contains(labels, "consent:"+string(kind)) {
			req.ConsentOrigins = append(slices.Clone(req.ConsentOrigins), ConsentOrigin{Kind: kind, BusinessLine: req.BusinessLine})
		}
	}
	addedOrigins := slices.DeleteFunc(OriginBusinessLines(d.Labels), func(origin string) bool {
		return slices.Contains(labels, businessLinePrefix+origin)
	})
	req.UnboundOrigins = slices.Concat(req.UnboundOrigins, addedOrigins)
	req.Labels, req.Destinations, req.RestrictDestinations = d.Labels, d.Destinations, d.RestrictDestinations
	if _, err := CheckBoundary(req); err != nil {
		return DisclosureDecision{Decision: Deny}, err
	}
	if needsApproval(req, d.Labels) {
		d.Decision, d.RequiredApproval = RequireApproval, true
	}
	if len(e.Hooks) > 0 || len(req.Mandatory) > 0 {
		if err := e.CheckWindow(ctx, req); err != nil {
			return DisclosureDecision{Decision: Deny}, err
		}
	}
	if err := e.checkAuthorities(ctx, req); err != nil {
		return deny("authority check failed", err)
	}
	if err := e.CheckWindow(ctx, req); err != nil {
		return DisclosureDecision{Decision: Deny}, err
	}
	d.ConsentOrigins = slices.Clone(req.ConsentOrigins)
	if d.RequiredApproval && req.ExplicitApproved {
		d.Decision = Allow
	}
	return d, nil
}

// WatchStream 订阅流式响应依赖的权威变更信号。
// 存在风控 Hook、记忆来源引用或未配置推送源时返回 Trusted=false，由调用方回退至逐块复核。
func (e *Evaluator) WatchStream(ctx context.Context, req DisclosureRequest) AuthorityWatch {
	if e == nil || e.WatchAuthority == nil || len(e.Hooks) > 0 || req.SessionID == "" {
		return AuthorityWatch{Stop: func() {}}
	}
	if slices.ContainsFunc(req.Sources, func(s SourceRef) bool { return s.Kind == "memory" }) {
		return AuthorityWatch{Stop: func() {}}
	}
	return e.WatchAuthority(ctx, req.SessionID, req.EndUser)
}

func needsApproval(req DisclosureRequest, labels []string) bool {
	if req.Exit == ExitThirdPartyA2A {
		return true
	}
	if !req.Untrusted() && req.Provenance != v2.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE {
		return false
	}
	if req.Exit == ExitReplyArtifact || (req.Exit == ExitMemoryScheduleWrite && req.ReadOnly && req.Local) {
		return false
	}
	return !req.AllowUntrusted || sensitive(labels)
}

func (e *Evaluator) checkAuthorities(ctx context.Context, req DisclosureRequest) error {
	if ref := req.ExactSnapshotArtifactRef; ref != "" {
		if req.Exit != ExitExternalLoop || e.CheckSnapshotSource == nil {
			return ErrSnapshotUnavailable
		}
		if err := e.CheckSnapshotSource(ctx, req.SessionID, req.BusinessLine, req.EndUser, ref); err != nil {
			return errors.Join(ErrSnapshotUnavailable, err)
		}
	}
	checked := map[ConsentOrigin]bool{}
	for _, origin := range req.consentOrigins() {
		if origin.BusinessLine == "" {
			origin.BusinessLine = req.BusinessLine
		}
		if checked[origin] {
			continue
		}
		checked[origin] = true
		if err := e.checkConsent(ctx, origin.BusinessLine, req.EndUser, origin.Kind); err != nil {
			return err
		}
	}
	var artifacts []SourceRef
	refs := slices.Clone(req.ArtifactRefs)
	slices.Sort(refs)
	for _, ref := range slices.Compact(refs) {
		id, ok := artifact.ParseURI(ref)
		if !ok || e.ArtifactBlocked == nil || req.SessionID == "" {
			return errors.New("artifact check unavailable")
		}
		meta, err := e.ArtifactBlocked(ctx, req.SessionID, id)
		if err != nil {
			return err
		}
		if meta == nil || meta.ID != id || meta.SessionID != req.SessionID || meta.Blocked() {
			return artifact.ErrNotFound
		}
		if e.Revocations != nil {
			artifacts = append(artifacts, SourceRef{Kind: "artifact", ID: id, VersionRef: ref})
		}
	}
	return e.checkSourceBatches(ctx, req.BusinessLine, req.EndUser, authoritySources(req.Sources, artifacts))
}

// 来源已按原业务线排序。空业务线绑定到本次请求，可能与后面显式声明的同一条业务线合并。
// 批次按首次出现的次序核验，不让 map 的遍历顺序决定拒绝原因。
func (e *Evaluator) checkSourceBatches(ctx context.Context, businessLine, user string, sources []SourceRef) error {
	byLine := map[string][]summary.SourceVersion{}
	var lines []string
	for _, source := range sources {
		if source.Kind == "" || source.ID == "" {
			return errors.New("invalid source reference")
		}
		line := source.BusinessLine
		if line == "" {
			line = businessLine
		}
		if _, ok := byLine[line]; !ok {
			lines = append(lines, line)
			if sources[0].BusinessLine == sources[len(sources)-1].BusinessLine {
				byLine[line] = make([]summary.SourceVersion, 0, len(sources))
			}
		}
		byLine[line] = append(byLine[line], summary.SourceVersion{Kind: source.Kind, ID: source.ID,
			Epoch: source.Epoch, VersionRef: source.VersionRef})
	}
	for _, line := range lines {
		if err := e.checkSources(ctx, line, user, byLine[line]); err != nil {
			return err
		}
	}
	return nil
}

func (e *Evaluator) checkConsent(ctx context.Context, line, user string, kind consent.Kind) error {
	if e.Consents == nil || line == "" || user == "" {
		return errors.New("consent authority unavailable")
	}
	at, err := consent.GetAuthoritative(ctx, e.Consents, line, user, kind)
	if err != nil {
		return err
	}
	if at.IsZero() {
		return fmt.Errorf("%w: consent missing", ErrWithdrawn)
	}
	if store, ok := e.Consents.(interface {
		IsSyntheticConsent(string, consent.Kind) bool
	}); ok && store.IsSyntheticConsent(line, kind) {
		// 开发模式的授权没有持久代次，仍须核对 EndUser 删除屏障。
		return e.checkSources(ctx, line, user, nil)
	}
	return e.checkSources(ctx, line, user, []summary.SourceVersion{{Kind: "consent", ID: string(kind), Epoch: uint64(max(0, at.UnixMicro()))}})
}

func (e *Evaluator) checkSources(ctx context.Context, line, user string, src []summary.SourceVersion) error {
	if e.Revocations == nil || line == "" || user == "" {
		return errors.New("revocation authority unavailable")
	}
	// 撤回核验器可以改写它收到的切片。记忆授权独立核验，必须绑定原始来源。
	var memories []summary.SourceVersion
	for _, source := range src {
		if source.Kind == "memory" {
			memories = append(memories, source)
		}
	}
	revoked, _, err := e.Revocations.CheckAuthoritative(ctx, line, user, src)
	if err != nil {
		return err
	}
	if revoked {
		return fmt.Errorf("%w: source revoked", ErrWithdrawn)
	}
	for _, source := range memories {
		if e.CheckMemorySource == nil {
			return errors.New("memory grant authority unavailable")
		}
		revoked, _, err := e.CheckMemorySource(ctx, line, user, source)
		if err != nil {
			return err
		}
		if revoked {
			return fmt.Errorf("%w: memory source revoked", ErrWithdrawn)
		}
	}
	return nil
}

func cloneRequest(req DisclosureRequest) DisclosureRequest {
	req.Labels = slices.Clone(req.Labels)
	req.ConsentOrigins = slices.Clone(req.ConsentOrigins)
	req.UnboundOrigins = slices.Clone(req.UnboundOrigins)
	req.Destinations = slices.Clone(req.Destinations)
	req.AllowedLabels = slices.Clone(req.AllowedLabels)
	req.ArtifactRefs = slices.Clone(req.ArtifactRefs)
	req.Sources = slices.Clone(req.Sources)
	req.CapabilityScope = cloneCapabilities(req.CapabilityScope)
	if req.Capability != nil {
		req.Capability = cloneCapabilities([]*v2.CapabilityVersion{req.Capability})[0]
	}
	req.Mandatory = slices.Clone(req.Mandatory)
	for i, c := range req.Mandatory {
		if c != nil {
			req.Mandatory[i] = &v2.MandatoryConstraint{Kind: c.GetKind(), Version: c.GetVersion(), Value: slices.Clone(c.GetValue())}
		}
	}
	return req
}

func cloneCapabilities(scope []*v2.CapabilityVersion) []*v2.CapabilityVersion {
	out := make([]*v2.CapabilityVersion, len(scope))
	for i, c := range scope {
		out[i] = &v2.CapabilityVersion{CapabilityId: c.GetCapabilityId(), CapabilityVersion: c.GetCapabilityVersion()}
	}
	return out
}

// WriteContext 将已经在调用路径核对的参数绑定批准传给本地写入服务。
type writeContextKey struct{}

type writeContext struct {
	sessionID, callID string
	taint             TaintContext
}

func WithWriteContext(ctx context.Context, sessionID, callID string, taint TaintContext) context.Context {
	return context.WithValue(ctx, writeContextKey{}, writeContext{sessionID, callID, taint})
}

func WriteContext(ctx context.Context, sessionID, callID string) TaintContext {
	w, _ := ctx.Value(writeContextKey{}).(writeContext)
	if w.sessionID == sessionID && (callID == "" || w.callID == callID) {
		return w.taint
	}
	return TaintContext{}
}

type disclosureSinkKey struct{}

// WithDisclosureSink 标记实际交给调用方的数据，供调用结果提交时继承。
func WithDisclosureSink(ctx context.Context, sink func(TaintContext)) context.Context {
	return context.WithValue(ctx, disclosureSinkKey{}, sink)
}

func RecordRead(ctx context.Context, t TaintContext) {
	if sink, ok := ctx.Value(disclosureSinkKey{}).(func(TaintContext)); ok {
		sink(t)
	}
}
