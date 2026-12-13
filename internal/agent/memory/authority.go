package memory

import "yanshi/internal/consent"

// HealthConsent 是兼容组件登记的同意类别。
const HealthConsent consent.Kind = "health"

func Labels(category Category) ([]string, bool) {
	if category == Health {
		return []string{"sensitivity:health", "consent:health"}, true
	}
	return nil, ValidCategory(category)
}

// SourceLabels 也检查内容，使不经内置工具的来源绑定写入仍受同意约束（ADR-0075）。
func SourceLabels(category Category, content string) ([]string, bool) {
	if !ValidCategory(category) {
		return nil, false
	}
	if healthTerm(content) != "" {
		return Labels(Health)
	}
	return Labels(category)
}

func ConsentCategory(kind consent.Kind) (Category, bool) {
	return Health, kind == HealthConsent
}
