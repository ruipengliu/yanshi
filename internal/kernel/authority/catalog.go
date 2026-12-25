// Package authority 统一解析效果策略、受信适配器目录与决策器可见能力。
package authority

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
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

// EffectPreparer 在提案绑定期调用远端或扩展适配器，返回不可变命令与同源审批展示清单。
type EffectPreparer func(context.Context, *v2.PrepareRequest) (*v2.PrepareResponse, error)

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
	Preparer                               EffectPreparer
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
	if s == nil || s.CapabilityId == "" || s.CapabilityVersion == "" || s.CanonicalizerVersion == "" ||
		s.IdempotencyMode == v2.IdempotencyMode_IDEMPOTENCY_MODE_UNSPECIFIED ||
		s.ReconcileMode == v2.ReconcileMode_RECONCILE_MODE_UNSPECIFIED ||
		s.CancelMode == v2.CancelMode_CANCEL_MODE_UNSPECIFIED ||
		(s.IdempotencyMode == v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY) != (s.IdempotencyWindowSeconds > 0) {
		return ErrInvalidAdapterRegistration
	}
	if s.RequiresPrepare && (reg.Preparer == nil || reg.AdapterID == effect.ThirdPartyA2AAdapterID || len(names) > 0) {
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
		return fmt.Errorf("%w: %w", ErrInvalidAdapterRegistration, err)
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
		if errors.Is(failure, ErrAdapterNotFound) {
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

func (r AdapterRegistration) version() *v2.CapabilityVersion {
	return &v2.CapabilityVersion{CapabilityId: r.Spec.CapabilityId, CapabilityVersion: r.Spec.CapabilityVersion}
}

func (r AdapterRegistration) allowed(scope policy.CapabilityScope) bool {
	return !scope.Restricted || slices.ContainsFunc(scope.Allowed, func(v *v2.CapabilityVersion) bool {
		return v.GetCapabilityId() == r.Spec.CapabilityId && v.GetCapabilityVersion() == r.Spec.CapabilityVersion
	})
}

// AdapterServices 只向扩展提供装配时所需的内核操作。
type AdapterServices struct {
	RecordEvidence func(context.Context, effect.Evidence) error
}

type EffectAdapterFactory func(AdapterServices) effect.AdapterClient

// BuildClients 在独立的注册表中装配客户端，防止装配后修改输入映射影响派发。
func (services AdapterServices) BuildClients(configured map[string]effect.AdapterClient, factories map[string]EffectAdapterFactory) map[string]effect.AdapterClient {
	clients := maps.Clone(configured)
	if clients == nil && len(factories) > 0 {
		clients = make(map[string]effect.AdapterClient)
	}
	for id, factory := range factories {
		if factory != nil {
			clients[id] = factory(services)
		}
	}
	return clients
}
