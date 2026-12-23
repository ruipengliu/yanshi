package wiring

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

var (
	ErrAdapterNotFound              = errors.New("adapter not found")
	ErrAdapterDestinationMismatch   = errors.New("adapter destination mismatch")
	ErrAdapterVersionMismatch       = errors.New("adapter capability version mismatch")
	ErrAmbiguousAdapterRegistration = errors.New("ambiguous adapter registration")
	ErrInvalidAdapterRegistration   = errors.New("invalid adapter registration")
)

type ApprovalMode uint8

const (
	ApprovalModeUnspecified ApprovalMode = iota
	ApprovalModeAlways
	ApprovalModeTaintGated
	ApprovalModeExempt
)

type AdapterLookup struct {
	BusinessLine, TargetID, TargetVersion string
	CapabilityID, CapabilityVersion       string
	Recipient, Resource                   string
}

// AdapterRegistration 的空业务线、目标、版本和资源匹配任意值。接收方必须满足所有已声明的目的端限制。
type AdapterRegistration struct {
	AdapterID, ReceiverID                  string
	BusinessLine, TargetID, TargetVersion  string
	Recipient, Resource, Operation         string
	Description                            string
	ParamsSchemaJSON                       []byte
	Spec                                   *v2.AdapterCapabilitySpec
	Risk                                   v2.Risk
	ReadOnly                               bool
	ApprovalMode                           ApprovalMode
	ApprovalParams, OptionalApprovalParams []string
	AllowedDestinations                    []string
	PolicyVersion                          string
	ReconcileTTL                           time.Duration
	ExitKind                               policy.ExitKind
	LocalDestination                       *bool
}

// TrustedAdapterCatalog 仅在目标下完全未登记该能力时返回 ErrAdapterNotFound。
type TrustedAdapterCatalog interface {
	Resolve(ctx context.Context, lookup AdapterLookup) (AdapterRegistration, error)
	List(ctx context.Context, businessLine, targetID, targetVersion string) ([]AdapterRegistration, error)
}

func ValidateAdapterRegistration(reg AdapterRegistration) error {
	switch reg.AdapterID {
	case "", effect.OutputAdapterID, effect.CapabilityAdapterID, effect.InteractionAdapterID, effect.ScheduleAdapterID,
		effect.ChildExecutionAdapterID, effect.CancelAdapterID, effect.NodeAdapterID, effect.SandboxAdapterID:
		return ErrInvalidAdapterRegistration
	}
	if reg.ReceiverID == "" || reg.PolicyVersion == "" || reg.ReconcileTTL < 0 ||
		reg.TargetVersion != "" && reg.TargetID == "" || reg.Recipient == "" && len(reg.AllowedDestinations) == 0 ||
		reg.Recipient != "" && len(reg.AllowedDestinations) > 0 && !slices.Contains(reg.AllowedDestinations, reg.Recipient) {
		return ErrInvalidAdapterRegistration
	}
	for i, d := range reg.AllowedDestinations {
		if strings.TrimSpace(d) == "" || slices.Contains(reg.AllowedDestinations[:i], d) {
			return ErrInvalidAdapterRegistration
		}
	}
	switch reg.Risk {
	case v2.Risk_RISK_LOW, v2.Risk_RISK_HIGH:
	default:
		return ErrInvalidAdapterRegistration
	}
	switch reg.ApprovalMode {
	case ApprovalModeAlways:
	case ApprovalModeTaintGated:
		if reg.Risk == v2.Risk_RISK_HIGH {
			return ErrInvalidAdapterRegistration
		}
	case ApprovalModeExempt:
		if reg.Risk != v2.Risk_RISK_LOW {
			return ErrInvalidAdapterRegistration
		}
	default:
		return ErrInvalidAdapterRegistration
	}
	if reg.AdapterID == effect.ThirdPartyA2AAdapterID {
		if reg.ApprovalMode != ApprovalModeAlways || reg.ExitKind != 0 && reg.ExitKind != policy.ExitThirdPartyA2A ||
			reg.LocalDestination != nil && *reg.LocalDestination {
			return ErrInvalidAdapterRegistration
		}
	} else if reg.ExitKind != 0 && reg.ExitKind != policy.ExitCapabilityAdapter {
		return ErrInvalidAdapterRegistration
	}
	names := slices.Concat(reg.ApprovalParams, reg.OptionalApprovalParams)
	for i, name := range names {
		if strings.TrimSpace(name) == "" || slices.ContainsFunc(names[:i], func(other string) bool { return strings.EqualFold(name, other) }) {
			return ErrInvalidAdapterRegistration
		}
	}
	// 严格解码会将未指定模式补成 NONE，必须先检查原始声明。
	s := reg.Spec
	if s == nil || s.RequiresPrepare || s.CapabilityId == "" || s.CapabilityVersion == "" || s.CanonicalizerVersion == "" ||
		s.IdempotencyMode == v2.IdempotencyMode_IDEMPOTENCY_MODE_UNSPECIFIED ||
		s.ReconcileMode == v2.ReconcileMode_RECONCILE_MODE_UNSPECIFIED ||
		s.CancelMode == v2.CancelMode_CANCEL_MODE_UNSPECIFIED ||
		(s.IdempotencyMode == v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY) != (s.IdempotencyWindowSeconds > 0) {
		return ErrInvalidAdapterRegistration
	}
	for i, label := range s.AllowedDataLabels {
		if label == "" || slices.Contains(s.AllowedDataLabels[:i], label) {
			return ErrInvalidAdapterRegistration
		}
	}
	raw, err := proto.Marshal(s)
	if err == nil {
		_, err = v2.DecodeAdapterCapabilitySpecProto(raw)
	}
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidAdapterRegistration, err)
	}
	return nil
}

func (r AdapterRegistration) clone() AdapterRegistration {
	r.Spec = proto.CloneOf(r.Spec)
	r.ParamsSchemaJSON = slices.Clone(r.ParamsSchemaJSON)
	r.ApprovalParams = slices.Clone(r.ApprovalParams)
	r.OptionalApprovalParams = slices.Clone(r.OptionalApprovalParams)
	r.AllowedDestinations = slices.Clone(r.AllowedDestinations)
	if r.LocalDestination != nil {
		local := *r.LocalDestination
		r.LocalDestination = &local
	}
	return r
}

func (r AdapterRegistration) matchesTarget(bl, id, version string) bool {
	return (r.BusinessLine == "" || r.BusinessLine == bl) && (r.TargetID == "" || r.TargetID == id) && (r.TargetVersion == "" || r.TargetVersion == version)
}

func (r AdapterRegistration) accepts(recipient string) bool {
	return (r.Recipient == "" || r.Recipient == recipient) && (len(r.AllowedDestinations) == 0 || slices.Contains(r.AllowedDestinations, recipient))
}

func (r AdapterRegistration) matchesDestination(q AdapterLookup) bool {
	return r.accepts(q.Recipient) && (r.Resource == "" || r.Resource == q.Resource)
}

func (r AdapterRegistration) overlaps(other AdapterRegistration) bool {
	compatible := func(a, b string) bool { return a == "" || b == "" || a == b }
	if r.Spec.CapabilityId != other.Spec.CapabilityId || r.Spec.CapabilityVersion != other.Spec.CapabilityVersion ||
		!compatible(r.BusinessLine, other.BusinessLine) || !compatible(r.TargetID, other.TargetID) ||
		!compatible(r.TargetVersion, other.TargetVersion) || !compatible(r.Resource, other.Resource) {
		return false
	}
	if r.Recipient != "" {
		return other.accepts(r.Recipient)
	}
	return slices.ContainsFunc(r.AllowedDestinations, other.accepts)
}

type StaticAdapterCatalog struct{ registrations []AdapterRegistration }

func NewStaticAdapterCatalog(regs ...AdapterRegistration) (*StaticAdapterCatalog, error) {
	c := &StaticAdapterCatalog{}
	for _, r := range regs {
		r = r.clone()
		if err := ValidateAdapterRegistration(r); err != nil {
			return nil, err
		}
		if slices.ContainsFunc(c.registrations, r.overlaps) {
			return nil, ErrAmbiguousAdapterRegistration
		}
		c.registrations = append(c.registrations, r)
	}
	return c, nil
}

func (c *StaticAdapterCatalog) List(ctx context.Context, bl, id, version string) ([]AdapterRegistration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []AdapterRegistration
	for _, r := range c.registrations {
		if r.matchesTarget(bl, id, version) {
			out = append(out, r.clone())
		}
	}
	return out, nil
}

func (c *StaticAdapterCatalog) Resolve(ctx context.Context, q AdapterLookup) (AdapterRegistration, error) {
	if err := ctx.Err(); err != nil {
		return AdapterRegistration{}, err
	}
	var match *AdapterRegistration
	failure := ErrAdapterNotFound
	for i := range c.registrations {
		r := &c.registrations[i]
		if !r.matchesTarget(q.BusinessLine, q.TargetID, q.TargetVersion) || r.Spec.CapabilityId != q.CapabilityID {
			continue
		}
		if failure == ErrAdapterNotFound {
			failure = ErrAdapterVersionMismatch
		}
		if r.Spec.CapabilityVersion != q.CapabilityVersion {
			continue
		}
		failure = ErrAdapterDestinationMismatch
		if !r.matchesDestination(q) {
			continue
		}
		if match != nil {
			return AdapterRegistration{}, ErrAmbiguousAdapterRegistration
		}
		match = r
	}
	if match == nil {
		return AdapterRegistration{}, failure
	}
	return match.clone(), nil
}

func (k *Kernel) listAdapters(ctx context.Context, bl, id, version string) ([]AdapterRegistration, error) {
	if k.opts.AdapterCatalog == nil {
		return nil, nil
	}
	regs, err := k.opts.AdapterCatalog.List(ctx, bl, id, version)
	if err != nil {
		return nil, err
	}
	for _, r := range regs {
		if err := ValidateAdapterRegistration(r); err != nil {
			return nil, fmt.Errorf("%w: %v", service.ErrInvalid, err)
		}
		if !r.matchesTarget(bl, id, version) {
			return nil, service.ErrInvalid
		}
	}
	return regs, nil
}

func (r AdapterRegistration) version() *v2.CapabilityVersion {
	return &v2.CapabilityVersion{CapabilityId: r.Spec.CapabilityId, CapabilityVersion: r.Spec.CapabilityVersion}
}

func (k *Kernel) availableAdapterCapabilities(ctx context.Context, st *session.State) ([]*v2.CapabilityVersion, error) {
	regs, err := k.listAdapters(ctx, st.Created.GetBusinessLine(), st.Target.GetTargetId(), st.Target.GetVersion())
	if err != nil {
		return nil, err
	}
	var versions []*v2.CapabilityVersion
	for _, r := range regs {
		versions = append(versions, r.version())
	}
	return policy.IntersectCapabilityScope(versions, versions), nil
}

func (k *Kernel) capabilityScope(ctx context.Context, st *session.State) ([]*v2.CapabilityVersion, error) {
	tools, err := runtime.AvailableCapabilityScope(ctx, k.Catalog, k.opts.Targets, st)
	if err != nil || k.opts.AdapterCatalog == nil || st == nil {
		return tools, err
	}
	adapters, err := k.availableAdapterCapabilities(ctx, st)
	if err != nil {
		return nil, err
	}
	// 受信目录按能力名接管所有版本，避免向决策器公布无法回退执行的同名工具。
	shadowed := make(map[string]bool)
	for _, v := range adapters {
		shadowed[v.CapabilityId] = true
	}
	tools = slices.DeleteFunc(tools, func(v *v2.CapabilityVersion) bool { return shadowed[v.CapabilityId] })
	return append(tools, adapters...), nil
}

func (k *Kernel) adapterScope(ctx context.Context, st *session.State) (policy.CapabilityScope, error) {
	scope, err := k.Service.CurrentCapabilityScope(ctx, st)
	if err != nil {
		return policy.CapabilityScope{}, err
	}
	if t := st.SessionTaintContext(); t.RestrictCapabilities {
		if scope.Restricted {
			scope.Allowed = policy.IntersectCapabilityScope(scope.Allowed, t.CapabilityScope)
		} else {
			scope = policy.CapabilityScope{Restricted: true, Allowed: t.CapabilityScope}
		}
	}
	return scope, nil
}

func (r AdapterRegistration) allowed(scope policy.CapabilityScope) bool {
	return !scope.Restricted || slices.ContainsFunc(scope.Allowed, func(v *v2.CapabilityVersion) bool {
		return v.GetCapabilityId() == r.Spec.CapabilityId && v.GetCapabilityVersion() == r.Spec.CapabilityVersion
	})
}

func (k *Kernel) dispatchableAdapterRegistrations(ctx context.Context, st *session.State, regs []AdapterRegistration) ([]AdapterRegistration, error) {
	scope, err := k.adapterScope(ctx, st)
	if err != nil {
		return nil, err
	}
	var out []AdapterRegistration
	for _, r := range regs {
		if r.allowed(scope) {
			out = append(out, r)
		}
	}
	return out, nil
}
