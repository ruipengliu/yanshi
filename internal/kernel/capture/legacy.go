package capture

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// LegacySegment 只描述同业务线 MCP 响应中的分段证据。
type LegacySegment struct {
	Ref        string `json:"ref"`
	Speaker    string `json:"speaker"`
	SpeakerKey string `json:"speaker_key,omitempty"`
	SpeakerRef string `json:"speaker_ref,omitempty"`
	Text       string `json:"text"`
	SpokenAt   string `json:"spoken_at,omitempty"`
	TimeZone   string `json:"time_zone,omitempty"`
}

// LegacyEvidence 从登记服务的原始响应提取证据，独立于页解码器的排版决定。
func LegacyEvidence(raw json.RawMessage, source Scope, deleteAt time.Time) ([]SegmentEvidence, error) {
	var result struct {
		Segments []LegacySegment `json:"segments"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, errors.New("业务线返回的旁听页无效：格式")
	}
	proofs := make([]SegmentEvidence, 0, len(result.Segments))
	seen := make(map[string]bool, len(result.Segments))
	for _, s := range result.Segments {
		g, err := s.AttestedSegment()
		if err != nil {
			return nil, err
		}
		if seen[g.GetSourceRef()] {
			return nil, errors.New("业务线返回的旁听页无效：片段引用")
		}
		seen[g.GetSourceRef()] = true
		proofs = append(proofs, SegmentEvidence{Source: source, Original: g, DeleteAt: deleteAt,
			OriginalSHA256: sha256.Sum256([]byte(s.Text))})
	}
	return proofs, nil
}

// AttestedSegment 把旧字段转成可回放的内容块；撤回与期限由内核按受信范围复核。
func (s LegacySegment) AttestedSegment() (*v2.AttestedSegment, error) {
	ref, ok := ParseRef(s.Ref)
	if !ok {
		return nil, errors.New("业务线返回的旁听页无效：片段引用")
	}
	g := &v2.AttestedSegment{SourceRef: ref.String(), Text: s.Text, ParticipantKey: s.SpeakerKey, ExternalPartyRef: s.SpeakerRef, TimeZone: s.TimeZone}
	switch s.Speaker {
	case "wearer":
		g.Role = v2.ParticipantRole_PARTICIPANT_ROLE_END_USER
		if s.SpeakerKey != "" {
			return nil, errors.New("业务线返回的旁听页无效：说话人键")
		}
	case "other":
		g.Role = v2.ParticipantRole_PARTICIPANT_ROLE_OTHER
		if !ValidSpeakerKey(s.SpeakerKey) {
			return nil, errors.New("业务线返回的旁听页无效：说话人键")
		}
	default:
		return nil, errors.New("业务线返回的旁听页无效：说话人")
	}
	if !ValidSpeakerRef(g.GetRole(), g.GetExternalPartyRef()) {
		return nil, errors.New("业务线返回的旁听页无效：说话人引用")
	}
	if s.Text == "" || utf8.RuneCountInString(s.Text) > MaxText {
		return nil, errors.New("业务线返回的旁听页无效：片段文字")
	}
	if s.SpokenAt != "" {
		at, err := time.Parse(time.RFC3339Nano, s.SpokenAt)
		if err != nil {
			return nil, errors.New("业务线返回的旁听页无效：说话时间")
		}
		g.OccurredAt = timestamppb.New(at)
		if g.OccurredAt.CheckValid() != nil {
			return nil, errors.New("业务线返回的旁听页无效：说话时间")
		}
	}
	return g, nil
}
