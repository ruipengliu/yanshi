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
		if len(out) == start {
			for _, line := range OriginBusinessLines(t.Labels) {
				out = append(out, ConsentOrigin{Kind: kind, BusinessLine: line})
			}
			out = append(out, ConsentOrigin{Kind: kind})
		}
	}
	return out
}

// BindConsentOrigins 固化尚未绑定的本地声明。转交时显式来源沿用原业务线。
func (t TaintContext) BindConsentOrigins(businessLine string) TaintContext {
	t.ConsentOrigins = t.consentOrigins()
	for i := range t.ConsentOrigins {
		if t.ConsentOrigins[i].BusinessLine == "" {
			t.ConsentOrigins[i].BusinessLine = businessLine
		}
	}
	return t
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
