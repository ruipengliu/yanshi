package policy

import (
	"cmp"
	"slices"
	"time"

	v1 "yanshi/gen/yanshi/v1"
)

type SourceRef struct {
	BusinessLine string `json:"business_line,omitempty"`
	Kind         string `json:"kind"`
	ID           string `json:"id"`
	Epoch        uint64 `json:"epoch,omitempty"`
	VersionRef   string `json:"version_ref,omitempty"`
}

type TaintContext struct {
	Provenance v1.Provenance
	Labels     []string
	// HealthOrigins 绑定混读之前的健康信息来源，空字符串表示需核对本业务线。
	HealthOrigins []string `json:",omitempty"`
	// UnboundOrigins 保留未绑定到记忆授权的来源，避免同来源的已授权记忆覆盖它。
	UnboundOrigins       []string `json:",omitempty"`
	Destinations         []string
	RestrictDestinations bool
	ExpiresAt            time.Time
	CapabilityScope      []*v1.CapabilityVersion
	RestrictCapabilities bool
	Sources              []SourceRef
	ApprovalExpiresAt    time.Time
	ExplicitApproved     bool
	Mandatory            []*v1.MandatoryConstraint
}

// ExternalProvenance 识别必须携带外部污点的来源。定时另行受审批约束。
func ExternalProvenance(p v1.Provenance) bool {
	switch p {
	case v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED, v1.Provenance_PROVENANCE_OTHER_SPEAKER, v1.Provenance_PROVENANCE_MODEL_RELAY:
		return true
	}
	return false
}

func (t TaintContext) Untrusted() bool {
	return ExternalProvenance(t.Provenance) || slices.Contains(t.Labels, UntrustedExternal)
}

// Restricted 供通用出口判断是否启用额外门控。A2A 专用标签仍保留在污点和信封中。
func (t TaintContext) Restricted() bool {
	return t.Provenance < 0 || t.Provenance > v1.Provenance_PROVENANCE_MODEL_RELAY ||
		t.Untrusted() || t.Provenance == v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE ||
		slices.ContainsFunc(t.Labels, func(label string) bool { return label != NoThirdPartyA2A }) ||
		t.RestrictCapabilities || t.RestrictDestinations || !t.ExpiresAt.IsZero() || len(t.Sources) != 0 || len(t.Mandatory) != 0
}

func provenanceRank(p v1.Provenance) int {
	switch p {
	case v1.Provenance_PROVENANCE_UNSPECIFIED:
		return 0
	case v1.Provenance_PROVENANCE_USER_DIRECT:
		return 1
	case v1.Provenance_PROVENANCE_PLATFORM_SYSTEM:
		return 2
	case v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE:
		return 3
	case v1.Provenance_PROVENANCE_MODEL_RELAY:
		return 4
	case v1.Provenance_PROVENANCE_OTHER_SPEAKER:
		return 5
	case v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED:
		return 6
	default:
		return 7
	}
}

// Merge 保留不认识的标签和来源值，交给门控拒绝；投影重放不能丢掉这些证据。
func Merge(a, b TaintContext) TaintContext {
	out := TaintContext{Provenance: a.Provenance,
		ExpiresAt:         earliest(a.ExpiresAt, b.ExpiresAt),
		ApprovalExpiresAt: earliest(a.ApprovalExpiresAt, b.ApprovalExpiresAt),
		ExplicitApproved:  a.ExplicitApproved && b.ExplicitApproved,
		Mandatory:         slices.Concat(a.Mandatory, b.Mandatory),
	}
	if ar, br := provenanceRank(a.Provenance), provenanceRank(b.Provenance); br > ar || (ar == br && b.Provenance > a.Provenance) {
		out.Provenance = b.Provenance
	}
	out.Labels = slices.Concat(a.Labels, b.Labels)
	if ExternalProvenance(a.Provenance) || ExternalProvenance(b.Provenance) {
		out.Labels = append(out.Labels, UntrustedExternal)
	}
	// 来源排序可能让网页覆盖旁听枚举，A2A 禁发标签须在合并时留下。
	if a.Provenance == v1.Provenance_PROVENANCE_OTHER_SPEAKER || b.Provenance == v1.Provenance_PROVENANCE_OTHER_SPEAKER {
		out.Labels = append(out.Labels, NoThirdPartyA2A)
	}
	slices.Sort(out.Labels)
	out.Labels = slices.Compact(out.Labels)
	out.HealthOrigins = slices.Concat(a.healthOrigins(), b.healthOrigins())
	slices.Sort(out.HealthOrigins)
	out.HealthOrigins = slices.Compact(out.HealthOrigins)
	out.UnboundOrigins = slices.Concat(a.unboundOrigins(), b.unboundOrigins())
	slices.Sort(out.UnboundOrigins)
	out.UnboundOrigins = slices.Compact(out.UnboundOrigins)
	out.Destinations, out.RestrictDestinations = intersect(a.Destinations, a.RestrictDestinations, b.Destinations, b.RestrictDestinations)
	out.RestrictCapabilities = a.RestrictCapabilities || b.RestrictCapabilities
	switch {
	case a.RestrictCapabilities && b.RestrictCapabilities:
		out.CapabilityScope = IntersectCapabilityScope(a.CapabilityScope, b.CapabilityScope)
	case a.RestrictCapabilities:
		out.CapabilityScope = IntersectCapabilityScope(a.CapabilityScope, a.CapabilityScope)
	case b.RestrictCapabilities:
		out.CapabilityScope = IntersectCapabilityScope(b.CapabilityScope, b.CapabilityScope)
	}
	out.Sources = slices.Concat(a.Sources, b.Sources)
	slices.SortFunc(out.Sources, func(a, b SourceRef) int {
		return cmp.Or(cmp.Compare(a.BusinessLine, b.BusinessLine), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.ID, b.ID),
			cmp.Compare(a.Epoch, b.Epoch), cmp.Compare(a.VersionRef, b.VersionRef))
	})
	out.Sources = slices.Compact(out.Sources)
	return out
}

func (t TaintContext) healthOrigins() []string {
	if !slices.Contains(t.Labels, "consent:health") {
		return nil
	}
	if len(t.HealthOrigins) != 0 {
		return t.HealthOrigins
	}
	if lines := OriginBusinessLines(t.Labels); len(lines) != 0 {
		if slices.ContainsFunc(t.Sources, func(src SourceRef) bool {
			// 旧记录只会为健康记忆保留本业务线的记忆来源。
			return src.Kind == "memory" && (src.BusinessLine == "" || src.BusinessLine == src.VersionRef)
		}) {
			return append(lines, "")
		}
		return lines
	}
	return []string{""}
}

func (t TaintContext) unboundOrigins() []string {
	unbound := slices.DeleteFunc(OriginBusinessLines(t.Labels), func(line string) bool {
		return slices.ContainsFunc(t.Sources, func(src SourceRef) bool {
			return src.Kind == "memory" && src.ID != "" && src.BusinessLine == line && src.VersionRef != "" && src.VersionRef != line
		})
	})
	return slices.Concat(t.UnboundOrigins, unbound)
}

func earliest(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

func intersect(a []string, ar bool, b []string, br bool) ([]string, bool) {
	if !ar {
		a, b, ar, br = b, a, br, false
	}
	out := slices.Clone(a)
	if br {
		out = slices.DeleteFunc(out, func(s string) bool { return !slices.Contains(b, s) })
	}
	slices.Sort(out)
	return slices.Compact(out), ar
}

func IntersectCapabilityScope(ceiling, current []*v1.CapabilityVersion) []*v1.CapabilityVersion {
	type pair struct{ id, version string }
	active := make(map[pair]bool, len(current))
	for _, v := range current {
		if v.GetCapabilityId() != "" && v.GetCapabilityVersion() != "" {
			active[pair{v.GetCapabilityId(), v.GetCapabilityVersion()}] = true
		}
	}
	var out []*v1.CapabilityVersion
	for _, v := range ceiling {
		key := pair{v.GetCapabilityId(), v.GetCapabilityVersion()}
		if active[key] {
			out = append(out, &v1.CapabilityVersion{CapabilityId: key.id, CapabilityVersion: key.version})
			delete(active, key)
		}
	}
	slices.SortFunc(out, func(a, b *v1.CapabilityVersion) int {
		return cmp.Or(cmp.Compare(a.GetCapabilityId(), b.GetCapabilityId()), cmp.Compare(a.GetCapabilityVersion(), b.GetCapabilityVersion()))
	})
	return out
}

type Decision uint8

const (
	Allow Decision = iota
	RequireApproval
	Deny
)

func TightenDecision(base, hook Decision) Decision {
	if base >= Deny || hook >= Deny {
		return Deny
	}
	return max(base, hook)
}

func Tighten(base, hook DisclosureDecision) DisclosureDecision {
	destinations, restricted := intersect(base.Destinations, base.RestrictDestinations, hook.Destinations, hook.RestrictDestinations)
	labels, err := NormalizeLabels(slices.Concat(base.Labels, hook.Labels))
	decision := TightenDecision(base.Decision, hook.Decision)
	if err != nil {
		decision = Deny
	}
	required := base.RequiredApproval || hook.RequiredApproval || decision == RequireApproval
	if required {
		decision = TightenDecision(decision, RequireApproval)
	}
	return DisclosureDecision{Decision: decision, RequiredApproval: required, Labels: labels,
		Destinations: destinations, RestrictDestinations: restricted}
}
