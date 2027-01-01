package policy

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

var ErrDenied = tracing.NewError("policy_denied", "disclosure denied")

// ErrWithdrawn 表示权威查询确认缺少授权或来源已撤回，区别于暂时无法核验。
var ErrWithdrawn = tracing.NewError("authority_withdrawn", "authority withdrawn")

// ErrSnapshotUnavailable 表示必需的恢复快照未通过核验，不能仅省略当前证据正文。
var ErrSnapshotUnavailable = tracing.NewError("snapshot_unavailable", "snapshot unavailable")

// ErrCheckUnavailable 表示策略核验因外部依赖暂时不可用而无法给出权威结论，调用方可退避重试。
var ErrCheckUnavailable = tracing.NewError("policy_check_unavailable", "policy check unavailable")

type ExitKind uint8

const (
	ExitReplyArtifact ExitKind = iota + 1
	ExitInteractionCard
	ExitCapabilityAdapter
	ExitScheduleWrite
	ExitExternalLoop
)

func (k ExitKind) String() string {
	switch k {
	case ExitReplyArtifact:
		return "reply_artifact"
	case ExitInteractionCard:
		return "interaction"
	case ExitCapabilityAdapter:
		return "capability_adapter"
	case ExitScheduleWrite:
		return "schedule_write"
	case ExitExternalLoop:
		return "external_loop"
	default:
		return "unknown"
	}
}

type DisclosureRequest struct {
	Exit ExitKind
	TaintContext
	SessionID, BusinessLine, EndUser     string
	Destination, DestinationBusinessLine string
	Resource                             string
	Local                                bool
	AllowedLabels                        []string
	Capability                           *v1.CapabilityVersion
	ArtifactRefs                         []string
	MandatoryValidator                   v1.MandatoryValidator
	// 精确快照可为保留型工件，不能用普通附件权限核验。
	ExactSnapshotArtifactRef string
	// AllowUntrusted 仅适用于目的端显式允许的非敏感数据。
	AllowUntrusted bool
	// ReadOnly 区分读取既有定时与创建新写入。
	ReadOnly bool
}

type DisclosureDecision struct {
	Decision             Decision
	RequiredApproval     bool
	Labels               []string
	Destinations         []string
	RestrictDestinations bool
}

type ArtifactCheck func(context.Context, string, string) (*artifact.Meta, error)

// AuthorityWatch 跟踪与一次流式响应相关的权威变更信号（工件封禁或会话删除）。
type AuthorityWatch struct {
	Poll    func() bool
	Stop    func()
	Trusted bool
}

// AuthorityWatcher 为指定会话与用户订阅权威变更信号。
type AuthorityWatcher func(ctx context.Context, sessionID, endUser string) AuthorityWatch

type Evaluator struct {
	ArtifactBlocked     ArtifactCheck
	CheckSnapshotSource func(ctx context.Context, sessionID, businessLine, endUser, ref string) error
	WatchAuthority      AuthorityWatcher
	Clock               clock.Clock
	MandatoryValidator  v1.MandatoryValidator
	// IsUnavailable 可选识别底层存储瞬时故障，避免内核上层直接依赖具体数据库驱动包。
	IsUnavailable func(error) bool
	// External 是统一的 Fail-Closed 外部策略 SPI（只能单调收紧，不可放宽内核底线）。
	External spipolicy.Evaluator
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
	if req.Exit < ExitReplyArtifact || req.Exit > ExitExternalLoop || provenanceRank(req.Provenance) == 7 {
		return nil, fmt.Errorf("%w: unknown exit or provenance", ErrDenied)
	}
	labels, err := NormalizeLabels(req.AppendLabels(nil))
	if err != nil {
		return nil, err
	}
	if req.RestrictDestinations && (req.Destination == "" || !slices.Contains(req.Destinations, req.Destination)) {
		return nil, fmt.Errorf("%w: destination outside permitted scope", ErrDenied)
	}
	if req.RestrictCapabilities && req.Capability != nil && len(IntersectCapabilityScope(req.CapabilityScope, []*v1.CapabilityVersion{req.Capability})) == 0 {
		return nil, fmt.Errorf("%w: capability version outside permitted scope", ErrDenied)
	}
	line := req.DestinationBusinessLine
	if line == "" && req.Local {
		line = req.BusinessLine
	}
	local := req.Local && line == req.BusinessLine && req.Exit != ExitExternalLoop
	for _, label := range labels {
		origin, fromLine := strings.CutPrefix(label, businessLinePrefix)
		foreign := fromLine && origin != line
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

// CheckInput 在输入准入边界调用统一外部策略 SPI（未配置时默认放行）。
// 输入阶段仅支持 Allow/Reason；返回无法兑现的 RequireApproval 或 Labels 时按 Fail-Closed 拒绝。
func (e *Evaluator) CheckInput(ctx context.Context, businessLine, endUser, sessionID string) error {
	if e == nil || e.External == nil {
		return nil
	}
	dec, err := e.External.Evaluate(ctx, spipolicy.Request{
		Tenant:    spi.TenantContext{BusinessLine: businessLine, EndUser: endUser},
		Stage:     spipolicy.StageInput,
		SessionID: sessionID,
	}, spipolicy.Decision{Allow: true})
	if err != nil {
		if errors.Is(err, spipolicy.ErrRejected) {
			return fmt.Errorf("%w: policy evaluator rejected input", ErrDenied)
		}
		return fmt.Errorf("%w: %w", ErrCheckUnavailable, err)
	}
	if !dec.Allow {
		return fmt.Errorf("%w: %s", ErrDenied, dec.Reason)
	}
	if dec.RequireApproval || len(dec.Labels) > 0 {
		return fmt.Errorf("%w: input stage cannot honor approval or label tightening", ErrDenied)
	}
	return nil
}

// CheckRelay 在外部非敏感数据转发边界调用统一外部策略 SPI（未配置时默认拒绝）。
// 转发阶段以 base.Allow=false 请求显式许可，仅支持 Allow/Reason；若放行同时附加 RequireApproval 或 Labels 则按 Fail-Closed 拒绝。
func (e *Evaluator) CheckRelay(ctx context.Context, businessLine, endUser, sessionID, destination string) (bool, error) {
	if e == nil || e.External == nil {
		return false, nil
	}
	dec, err := e.External.Evaluate(ctx, spipolicy.Request{
		Tenant:      spi.TenantContext{BusinessLine: businessLine, EndUser: endUser},
		Stage:       spipolicy.StageRelay,
		SessionID:   sessionID,
		Destination: destination,
	}, spipolicy.Decision{Allow: false})
	if err != nil {
		if errors.Is(err, spipolicy.ErrRejected) {
			return false, nil
		}
		return false, fmt.Errorf("%w: %w", ErrCheckUnavailable, err)
	}
	if !dec.Allow {
		return false, nil
	}
	if dec.RequireApproval || len(dec.Labels) > 0 {
		return false, fmt.Errorf("%w: relay stage cannot honor approval or label tightening", ErrDenied)
	}
	return true, nil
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
	if e.External != nil {
		if err := e.CheckWindow(ctx, req); err != nil {
			return DisclosureDecision{Decision: Deny}, err
		}
		base := spipolicy.Decision{
			Allow:           d.Decision != Deny,
			RequireApproval: d.RequiredApproval,
			Labels:          slices.Clone(d.Labels),
		}
		stage := spipolicy.StageDisclosure
		if req.Exit == ExitReplyArtifact {
			stage = spipolicy.StageOutput
		}
		ext, err := e.External.Evaluate(ctx, spipolicy.Request{
			Tenant:           spi.TenantContext{BusinessLine: req.BusinessLine, EndUser: req.EndUser},
			Stage:            stage,
			SessionID:        req.SessionID,
			ExitKind:         req.Exit.String(),
			Destination:      req.Destination,
			Resource:         req.Resource,
			Labels:           slices.Clone(d.Labels),
			Untrusted:        req.Untrusted(),
			LocalDestination: req.Local,
		}, base)
		if err != nil {
			if errors.Is(err, spipolicy.ErrUnavailable) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return deny("policy evaluator unavailable", fmt.Errorf("%w: %w", ErrCheckUnavailable, err))
			}
			if errors.Is(err, spipolicy.ErrRejected) {
				return denied("policy evaluator rejected disclosure")
			}
			return deny("policy evaluator failed", err)
		}
		hookDecision := DisclosureDecision{
			RequiredApproval: ext.RequireApproval,
			Labels:           ext.Labels,
		}
		if !ext.Allow {
			hookDecision.Decision = Deny
		} else if ext.RequireApproval {
			hookDecision.Decision = RequireApproval
		}
		d = Tighten(d, hookDecision)
	}
	if d.Decision == Deny {
		return denied("policy evaluator denied disclosure")
	}
	req.Labels, req.Destinations, req.RestrictDestinations = d.Labels, d.Destinations, d.RestrictDestinations
	if _, err := CheckBoundary(req); err != nil {
		return DisclosureDecision{Decision: Deny}, err
	}
	if needsApproval(req, d.Labels) {
		d.Decision, d.RequiredApproval = RequireApproval, true
	}
	if err := e.checkAuthorities(ctx, req); err != nil {
		return deny("authority check failed", err)
	}
	if err := e.CheckWindow(ctx, req); err != nil {
		return DisclosureDecision{Decision: Deny}, err
	}
	if d.RequiredApproval && req.ExplicitApproved {
		d.Decision = Allow
	}
	return d, nil
}

// WatchStream 订阅流式响应依赖的权威变更信号。
func (e *Evaluator) WatchStream(ctx context.Context, req DisclosureRequest) AuthorityWatch {
	if e == nil || e.WatchAuthority == nil || e.External != nil || req.SessionID == "" {
		return AuthorityWatch{Stop: func() {}}
	}
	return e.WatchAuthority(ctx, req.SessionID, req.EndUser)
}

func needsApproval(req DisclosureRequest, labels []string) bool {
	if !req.Untrusted() && req.Provenance != v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE {
		return false
	}
	if req.Exit == ExitReplyArtifact || (req.Exit == ExitScheduleWrite && req.ReadOnly && req.Local) {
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
	}
	return nil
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
