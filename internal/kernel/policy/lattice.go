package policy

import (
	"cmp"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

type SourceRef struct {
	BusinessLine string `json:"business_line,omitempty"`
	Kind         string `json:"kind"`
	ID           string `json:"id"`
	Epoch        uint64 `json:"epoch,omitempty"`
	VersionRef   string `json:"version_ref,omitempty"`
}

type TaintContext struct {
	Provenance           v1.Provenance
	Labels               []string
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
	case v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED, v1.Provenance_PROVENANCE_OTHER_PARTY, v1.Provenance_PROVENANCE_MODEL_RELAY:
		return true
	}
	return false
}

func (t TaintContext) Untrusted() bool {
	return ExternalProvenance(t.Provenance) || slices.Contains(t.Labels, UntrustedExternal)
}

// Restricted 供通用出口判断是否启用额外门控。
func (t TaintContext) Restricted() bool {
	return t.Provenance < 0 || t.Provenance > v1.Provenance_PROVENANCE_MODEL_RELAY ||
		t.Untrusted() || t.Provenance == v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE ||
		len(t.Labels) != 0 ||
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
	case v1.Provenance_PROVENANCE_OTHER_PARTY:
		return 5
	case v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED:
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

// TaintAccumulator 逐条归并污点，最后统一排序去重。零值可用，开始归并后不可复制。
type TaintAccumulator struct {
	value TaintContext
	seen  bool
}

func (m *TaintAccumulator) Add(part TaintContext) {
	out := &m.value
	out.ExplicitApproved = (!m.seen || out.ExplicitApproved) && part.ExplicitApproved
	m.seen = true
	out.ExpiresAt = earliest(out.ExpiresAt, part.ExpiresAt)
	out.ApprovalExpiresAt = earliest(out.ApprovalExpiresAt, part.ApprovalExpiresAt)
	out.Mandatory = append(out.Mandatory, part.Mandatory...)
	out.Sources = append(out.Sources, part.Sources...)
	out.Labels = part.AppendLabels(out.Labels)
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
	Allowed    []*v1.CapabilityVersion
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

// AppendLabels 仅投影显式标签与来源隐含标签。授权仍须合并完整的 TaintContext。
func (t TaintContext) AppendLabels(dst []string) []string {
	dst = append(dst, t.Labels...)
	if ExternalProvenance(t.Provenance) {
		dst = append(dst, UntrustedExternal)
	}
	return dst
}
