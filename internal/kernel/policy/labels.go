// Package policy 裁决内核数据流的披露边界。
package policy

import (
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/ruipengliu/yanshi/internal/kernel/consent"
)

const (
	NoThirdPartyA2A    = "disclosure:no_third_party_a2a"
	UntrustedExternal  = "taint:untrusted_external"
	ThirdParty         = "origin:third_party"
	businessLinePrefix = "origin:bl:"
)

func NormalizeLabels(labels []string) ([]string, error) {
	out := slices.Clone(labels)
	for _, label := range out {
		if !validLabel(label) {
			return nil, fmt.Errorf("%w: invalid data label", ErrDenied)
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func validLabel(label string) bool {
	if label == UntrustedExternal || label == ThirdParty || label == NoThirdPartyA2A {
		return true
	}
	for _, prefix := range []string{"sensitivity:", "consent:", businessLinePrefix} {
		part, ok := strings.CutPrefix(label, prefix)
		if !ok {
			continue
		}
		if part == "" || !utf8.ValidString(part) || strings.ContainsFunc(part, func(r rune) bool {
			return unicode.IsControl(r) || unicode.IsSpace(r) || unicode.Is(unicode.Cf, r)
		}) {
			return false
		}
		if prefix == "consent:" {
			return consent.Valid(consent.Kind(part))
		}
		return !strings.ContainsAny(part, ":*/\\")
	}
	return false
}

func ConsentKinds(labels []string) []consent.Kind {
	var out []consent.Kind
	for _, label := range labels {
		if kind, ok := strings.CutPrefix(label, "consent:"); ok && consent.Valid(consent.Kind(kind)) {
			out = append(out, consent.Kind(kind))
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func OriginBusinessLines(labels []string) []string {
	var out []string
	for _, label := range labels {
		if line, ok := strings.CutPrefix(label, businessLinePrefix); ok && validLabel(label) {
			out = append(out, line)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// HasSensitiveLabel 按披露策略判断已规范化的标签是否包含敏感来源。
func HasSensitiveLabel(labels []string) bool { return sensitive(labels) }

func sensitive(labels []string) bool {
	return slices.ContainsFunc(labels, func(label string) bool {
		return strings.HasPrefix(label, "sensitivity:") || strings.HasPrefix(label, "consent:") ||
			strings.HasPrefix(label, businessLinePrefix) || label == ThirdParty
	})
}
