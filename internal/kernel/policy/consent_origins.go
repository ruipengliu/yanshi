package policy

import (
	"slices"

	"github.com/ruipengliu/yanshi/internal/kernel/consent"
)

// ConsentOrigin 绑定单独同意标签与其声明业务线。空业务线表示调用方还未绑定当前主体。
type ConsentOrigin struct {
	Kind         consent.Kind `json:"kind"`
	BusinessLine string       `json:"business_line"`
}

// DeclareConsentLabels 在单个来源混读之前登记标签声明方。
func DeclareConsentLabels(labels []string, businessLine string) TaintContext {
	t := TaintContext{Labels: labels}
	for _, kind := range ConsentKinds(labels) {
		t.ConsentOrigins = append(t.ConsentOrigins, ConsentOrigin{Kind: kind, BusinessLine: businessLine})
	}
	return t
}

func (t TaintContext) consentOrigins() []ConsentOrigin {
	var out []ConsentOrigin
	for _, kind := range ConsentKinds(t.Labels) {
		start := len(out)
		for _, source := range t.ConsentOrigins {
			if source.Kind == kind {
				out = append(out, source)
			}
		}
		if kind == consent.Health && len(out) == start {
			for _, line := range t.HealthOrigins {
				out = append(out, ConsentOrigin{Kind: kind, BusinessLine: line})
			}
		}
		if len(out) == start {
			out = append(out, ConsentOrigin{Kind: kind})
		}
	}
	return out
}

// 兼容未记录声明方的旧信封。未知来源保留当前业务线与全部外部业务线的约束。
func (t TaintContext) legacyConsentLines(kind consent.Kind) []string {
	lines := OriginBusinessLines(t.Labels)
	if kind == consent.Health && len(lines) != 0 && !slices.ContainsFunc(t.Sources, func(src SourceRef) bool {
		return src.Kind == "memory" && (src.BusinessLine == "" || src.BusinessLine == src.VersionRef)
	}) {
		// 旧健康记忆依赖来源业务线同意，混读前由调用方标记其归属。
		return lines
	}
	return append(lines, "")
}

// BindConsentOrigins 固化尚未绑定的本地声明。转交时显式来源沿用原业务线。
func (t TaintContext) BindConsentOrigins(businessLine string) TaintContext {
	t.ConsentOrigins = t.consentOrigins()
	t.HealthOrigins = nil
	for i := range t.ConsentOrigins {
		if t.ConsentOrigins[i].BusinessLine == "" {
			t.ConsentOrigins[i].BusinessLine = businessLine
		}
	}
	return t
}

// BindLegacyConsentOrigins 只供回放没有通用同意来源的持久格式使用。
func (t TaintContext) BindLegacyConsentOrigins(businessLine string) TaintContext {
	var origins []ConsentOrigin
	for _, kind := range ConsentKinds(t.Labels) {
		lines := t.legacyConsentLines(kind)
		if kind == consent.Health && len(t.HealthOrigins) != 0 {
			lines = t.HealthOrigins
		}
		for _, line := range lines {
			origins = append(origins, ConsentOrigin{Kind: kind, BusinessLine: line})
		}
	}
	t.ConsentOrigins = origins
	return t.BindConsentOrigins(businessLine)
}

// ValidConsentOrigins 检查持久来源与标签逐项匹配，每个声明方都必须是有效业务线标识。
func ValidConsentOrigins(labels []string, origins []ConsentOrigin) bool {
	if _, err := NormalizeLabels(labels); err != nil {
		return false
	}
	missing := make(map[consent.Kind]bool)
	for _, kind := range ConsentKinds(labels) {
		missing[kind] = true
	}
	for _, origin := range origins {
		if !slices.Contains(labels, "consent:"+string(origin.Kind)) || !validLabel(businessLinePrefix+origin.BusinessLine) {
			return false
		}
		delete(missing, origin.Kind)
	}
	return len(missing) == 0
}
