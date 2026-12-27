package policy

import (
	"cmp"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

type SourceRef struct {
	BusinessLine string `json:"business_line,omitempty"`
	Kind         string `json:"kind"`
	ID           string `json:"id"`
	Epoch        uint64 `json:"epoch,omitempty"`
	VersionRef   string `json:"version_ref,omitempty"`
}

type TaintContext struct {
	Provenance v2.Provenance
	Labels     []string
	// ConsentOrigins 在混读和持久化之前绑定标签声明方。
	ConsentOrigins []ConsentOrigin `json:",omitempty"`
	// UnboundOrigins 保留未绑定到记忆授权的来源，避免同来源的已授权记忆覆盖它。
	UnboundOrigins       []string `json:",omitempty"`
	Destinations         []string
	RestrictDestinations bool
	ExpiresAt            time.Time
	CapabilityScope      []*v2.CapabilityVersion
	RestrictCapabilities bool
	Sources              []SourceRef
	ApprovalExpiresAt    time.Time
	ExplicitApproved     bool
	Mandatory            []*v2.MandatoryConstraint
}

// ExternalProvenance 识别必须携带外部污点的来源。定时另行受审批约束。
func ExternalProvenance(p v2.Provenance) bool {
	switch p {
	case v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED, v2.Provenance_PROVENANCE_OTHER_PARTY, v2.Provenance_PROVENANCE_MODEL_RELAY:
		return true
	}
	return false
}

func (t TaintContext) Untrusted() bool {
	return ExternalProvenance(t.Provenance) || slices.Contains(t.Labels, UntrustedExternal)
}

// Restricted 供通用出口判断是否启用额外门控。A2A 专用标签仍保留在污点和信封中。
func (t TaintContext) Restricted() bool {
	return t.Provenance < 0 || t.Provenance > v2.Provenance_PROVENANCE_MODEL_RELAY ||
		t.Untrusted() || t.Provenance == v2.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE ||
		slices.ContainsFunc(t.Labels, func(label string) bool { return label != NoThirdPartyA2A }) ||
		t.RestrictCapabilities || t.RestrictDestinations || !t.ExpiresAt.IsZero() || len(t.Sources) != 0 || len(t.Mandatory) != 0
}

func provenanceRank(p v2.Provenance) int {
	switch p {
	case v2.Provenance_PROVENANCE_UNSPECIFIED:
		return 0
	case v2.Provenance_PROVENANCE_USER_DIRECT:
		return 1
	case v2.Provenance_PROVENANCE_PLATFORM_SYSTEM:
		return 2
	case v2.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE:
		return 3
	case v2.Provenance_PROVENANCE_MODEL_RELAY:
		return 4
	case v2.Provenance_PROVENANCE_OTHER_PARTY:
		return 5
	case v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED:
		return 6
	default:
		return 7
	}
}

// Merge 保留不认识的标签和来源值，交给门控拒绝；投影重放不能丢掉这些证据。
func Merge(a, b TaintContext) TaintContext {
	var combined TaintAccumulator
	combined.value.Sources = slices.Grow(combined.value.Sources, len(a.Sources)+len(b.Sources))
	combined.Add(a)
	combined.Add(b)
	return combined.Take()
}

// TaintAccumulator 逐条绑定来源，最后统一去重，避免为每条历史事件复制此前全部来源。
// 零值可用，开始归并后不可复制。
type TaintAccumulator struct {
	value TaintContext
	seen  bool
}

// Add 在混读之前确定每条记录的同意来源与未绑定来源，避免同一业务线的记忆
// 替另一条记录提供并不存在的同意。
func (m *TaintAccumulator) Add(part TaintContext) {
	out := &m.value
	out.ExplicitApproved = (!m.seen || out.ExplicitApproved) && part.ExplicitApproved
	m.seen = true
	out.ExpiresAt = earliest(out.ExpiresAt, part.ExpiresAt)
	out.ApprovalExpiresAt = earliest(out.ApprovalExpiresAt, part.ApprovalExpiresAt)
	out.Mandatory = append(out.Mandatory, part.Mandatory...)
	out.Sources = append(out.Sources, part.Sources...)
	out.Labels = part.AppendLabels(out.Labels)
	out.ConsentOrigins = append(out.ConsentOrigins, part.consentOrigins()...)
	out.UnboundOrigins = append(out.UnboundOrigins, part.unboundOrigins()...)
	if ar, br := provenanceRank(out.Provenance), provenanceRank(part.Provenance); br > ar || (ar == br && part.Provenance > out.Provenance) {
		out.Provenance = part.Provenance
	}
	if !out.RestrictDestinations || part.RestrictDestinations {
		out.Destinations, out.RestrictDestinations = intersect(out.Destinations, out.RestrictDestinations, part.Destinations, part.RestrictDestinations)
	}
	if part.RestrictCapabilities {
		ceiling := out.CapabilityScope
		if !out.RestrictCapabilities {
			ceiling = part.CapabilityScope
		}
		out.CapabilityScope = IntersectCapabilityScope(ceiling, part.CapabilityScope)
		out.RestrictCapabilities = true
	}
}

// Take 交出独立的合并结果并复位。空集合不构成显式批准。
func (m *TaintAccumulator) Take() TaintContext {
	out := m.value
	*m = TaintAccumulator{}
	slices.Sort(out.Labels)
	out.Labels = slices.Compact(out.Labels)
	slices.SortFunc(out.ConsentOrigins, func(a, b ConsentOrigin) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.BusinessLine, b.BusinessLine))
	})
	out.ConsentOrigins = slices.Compact(out.ConsentOrigins)
	slices.Sort(out.UnboundOrigins)
	out.UnboundOrigins = slices.Compact(out.UnboundOrigins)
	out.Sources = sortSources(out.Sources)
	return out
}

func compareSource(a, b SourceRef) int {
	return cmp.Or(cmp.Compare(a.BusinessLine, b.BusinessLine), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.ID, b.ID),
		cmp.Compare(a.Epoch, b.Epoch), cmp.Compare(a.VersionRef, b.VersionRef))
}

func sortSources(refs []SourceRef) []SourceRef {
	slices.SortFunc(refs, compareSource)
	return slices.Compact(refs)
}

// authoritySources 只供读取。合并后的来源通常已有序且唯一，只有新增工件、乱序或重复时才需私有副本。
func authoritySources(refs, artifacts []SourceRef) []SourceRef {
	if len(artifacts) != 0 {
		return sortSources(slices.Concat(refs, artifacts))
	}
	for i := 1; i < len(refs); i++ {
		if compareSource(refs[i-1], refs[i]) >= 0 {
			return sortSources(slices.Clone(refs))
		}
	}
	return refs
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

// CapabilityScope 表示权威能力范围解析结果；Restricted 为 true 且 Allowed 为空时表示禁止全部能力。
type CapabilityScope struct {
	Restricted bool
	Allowed    []*v2.CapabilityVersion
}

func IntersectCapabilityScope(ceiling, current []*v2.CapabilityVersion) []*v2.CapabilityVersion {
	type pair struct{ id, version string }
	active := make(map[pair]bool, len(current))
	for _, v := range current {
		if v.GetCapabilityId() != "" && v.GetCapabilityVersion() != "" {
			active[pair{v.GetCapabilityId(), v.GetCapabilityVersion()}] = true
		}
	}
	var out []*v2.CapabilityVersion
	for _, v := range ceiling {
		key := pair{v.GetCapabilityId(), v.GetCapabilityVersion()}
		if active[key] {
			out = append(out, &v2.CapabilityVersion{CapabilityId: key.id, CapabilityVersion: key.version})
			delete(active, key)
		}
	}
	slices.SortFunc(out, func(a, b *v2.CapabilityVersion) int {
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

// AppendLabels 仅投影显式标签与来源隐含标签。授权仍须合并完整的 TaintContext。
func (t TaintContext) AppendLabels(dst []string) []string {
	dst = append(dst, t.Labels...)
	if ExternalProvenance(t.Provenance) {
		dst = append(dst, UntrustedExternal)
	}
	// 来源排序可能让网页覆盖旁听枚举，A2A 禁发标签须在合并时留下。
	if t.Provenance == v2.Provenance_PROVENANCE_OTHER_PARTY {
		dst = append(dst, NoThirdPartyA2A)
	}
	return dst
}
