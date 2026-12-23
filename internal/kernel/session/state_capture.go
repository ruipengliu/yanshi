package session

import (
	"fmt"
	"slices"
	"unicode/utf8"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capture"
)

// MaxCaptureText 限制可信页中每段的字符数。
const MaxCaptureText = capture.MaxText

// ValidSpeakerKey 校验说话人键。
func ValidSpeakerKey(key string) bool { return capture.ValidSpeakerKey(key) }

// ValidSpeakerRef 只接受他人的可选不透明引用。
func ValidSpeakerRef(role v2.ParticipantRole, ref string) bool {
	return capture.ValidSpeakerRef(role, ref)
}

func validateCaptureSegment(g *v2.AttestedSegment) error {
	switch g.GetRole() {
	case v2.ParticipantRole_PARTICIPANT_ROLE_END_USER:
		if g.GetParticipantKey() != "" {
			return fmt.Errorf("end_user with a participant key in attested segment")
		}
	case v2.ParticipantRole_PARTICIPANT_ROLE_OTHER:
		if !ValidSpeakerKey(g.GetParticipantKey()) {
			return fmt.Errorf("invalid participant key in attested segment")
		}
	default:
		return fmt.Errorf("invalid participant role in attested segment")
	}
	if !ValidSpeakerRef(g.GetRole(), g.GetExternalPartyRef()) {
		return fmt.Errorf("invalid external party ref in attested segment")
	}
	if g.GetRedacted() != (g.GetText() == "") || utf8.RuneCountInString(g.GetText()) > MaxCaptureText {
		return fmt.Errorf("invalid text in attested segment")
	}
	return nil
}

// ValidAttestedRef 只校验业务线引用的形状。
func ValidAttestedRef(ref string) bool { return capture.ValidRef(ref) }

func hasCapture(blocks []*v2.ContentBlock) bool {
	return slices.ContainsFunc(blocks, func(b *v2.ContentBlock) bool { return b.GetAttested() != nil })
}
