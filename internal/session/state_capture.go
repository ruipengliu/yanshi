package session

import (
	"fmt"
	"slices"
	"unicode/utf8"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capture"
)

// MaxCaptureText 限制可信页中每段的字符数。
const MaxCaptureText = capture.MaxText

// ValidSpeakerKey 校验说话人键。
func ValidSpeakerKey(key string) bool { return capture.ValidSpeakerKey(key) }

// ValidSpeakerRef 只接受他人的可选不透明引用。
func ValidSpeakerRef(speaker v1.Speaker, ref string) bool {
	return capture.ValidSpeakerRef(speaker, ref)
}

// validateCaptureSegment 校验 attested 页中的每个片段：attested 标记只证明来源，不能绕过片段本身的边界。
func validateCaptureSegment(g *v1.CaptureSegment) error {
	switch g.GetSpeaker() {
	case v1.Speaker_SPEAKER_WEARER:
		if g.GetSpeakerKey() != "" {
			return fmt.Errorf("wearer with a speaker key in capture result")
		}
	case v1.Speaker_SPEAKER_OTHER:
		if !ValidSpeakerKey(g.GetSpeakerKey()) {
			return fmt.Errorf("invalid speaker key in capture result")
		}
	default:
		return fmt.Errorf("invalid speaker in capture result")
	}
	if !ValidSpeakerRef(g.GetSpeaker(), g.GetSpeakerRef()) {
		return fmt.Errorf("invalid speaker ref in capture result")
	}
	if g.GetRedacted() != (g.GetText() == "") || utf8.RuneCountInString(g.GetText()) > MaxCaptureText {
		return fmt.Errorf("invalid text in capture result")
	}
	return nil
}

// ValidAttestedRef 只校验业务线引用的形状，不把它解释为日志位置。
func ValidAttestedRef(ref string) bool { return capture.ValidRef(ref) }

func hasCapture(blocks []*v1.ContentBlock) bool {
	return slices.ContainsFunc(blocks, func(b *v1.ContentBlock) bool { return b.GetCapture() != nil })
}
