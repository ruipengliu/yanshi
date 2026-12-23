// Package capture 定义可信片段的校验与渲染契约。
package capture

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// MaxText 限制可信页中每段的字符数。
const MaxText = 2000

// speakerKeyRE 限制他人的说话人键：它原样出现在给模型看的文本中（"[他人 other-1]"），不能夹带别的内容。
var speakerKeyRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

var speakerRefRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

var refRE = regexp.MustCompile(`^[0-9]+\.[0-9]+$`)

// ValidSpeakerKey 与可信页共用说话人键的边界，避免标注夹带文字。
func ValidSpeakerKey(key string) bool { return speakerKeyRE.MatchString(key) }

// ValidSpeakerRef 只接受他人的可选不透明引用，不据此推导来源或校验业务实体。
func ValidSpeakerRef(speaker v2.ParticipantRole, ref string) bool {
	return ref == "" || speaker == v2.ParticipantRole_PARTICIPANT_ROLE_OTHER && speakerRefRE.MatchString(ref)
}

// Ref 是旁听引用的两个整数。在业务线命名空间中排序。
type Ref struct {
	Seq   uint64
	Index int
}

// String 返回规范的业务线引用编号。
func (r Ref) String() string { return fmt.Sprintf("%d.%d", r.Seq, r.Index) }

// ParseRef 解析 "57.3"（引用编号去掉 "#"）。
func ParseRef(s string) (Ref, bool) {
	a, b, ok := strings.Cut(s, ".")
	seq, err1 := strconv.ParseUint(a, 10, 64)
	idx, err2 := strconv.Atoi(b)
	if !ok || err1 != nil || err2 != nil || idx < 0 || !refRE.MatchString(s) {
		return Ref{}, false
	}
	return Ref{seq, idx}, true
}

// ValidRef 只检查业务线引用的格式。
func ValidRef(ref string) bool {
	_, ok := ParseRef(ref)
	return ok
}

// Scope 标识调用时由内核确定的来源范围。
type Scope struct {
	BusinessLine, EndUser, SessionID string
}

// SegmentEvidence 把一段原文绑定到调用范围、摘要和绝对期限。
type SegmentEvidence struct {
	Source         Scope
	Original       *v2.AttestedSegment
	OriginalSHA256 [sha256.Size]byte
	DeleteAt       time.Time
}

// Validate 核对受信接入点提供的原文。撤回由调用方从权威来源查询。
func (e SegmentEvidence) Validate(scope Scope, now time.Time, revoked bool) error {
	g := e.Original
	if scope.BusinessLine == "" || scope.EndUser == "" || scope.SessionID == "" || e.Source != scope ||
		revoked || !e.DeleteAt.IsZero() && !now.Before(e.DeleteAt) {
		return errors.New("可信片段的来源不可用")
	}
	if !ValidRef(g.GetSourceRef()) || g.GetRedacted() || g.GetText() == "" || utf8.RuneCountInString(g.GetText()) > MaxText ||
		e.OriginalSHA256 != sha256.Sum256([]byte(g.GetText())) {
		return errors.New("可信片段的原文无效")
	}
	switch g.GetRole() {
	case v2.ParticipantRole_PARTICIPANT_ROLE_END_USER:
		if g.GetParticipantKey() != "" {
			return errors.New("可信片段的说话人无效")
		}
	case v2.ParticipantRole_PARTICIPANT_ROLE_OTHER:
		if !ValidSpeakerKey(g.GetParticipantKey()) {
			return errors.New("可信片段的说话人无效")
		}
	default:
		return errors.New("可信片段的说话人无效")
	}
	if !ValidSpeakerRef(g.GetRole(), g.GetExternalPartyRef()) {
		return errors.New("可信片段的说话人引用无效")
	}
	return nil
}

// BindLayout 核对渲染顺序和内容，可信块使用内核持有的审核结果写入。
func BindLayout(layout []*v2.ContentBlock, approved []*v2.AttestedSegment) ([]*v2.ContentBlock, error) {
	out := make([]*v2.ContentBlock, 0, len(layout))
	i := 0
	for _, b := range layout {
		switch k := b.GetKind().(type) {
		case *v2.ContentBlock_Text:
			if k.Text == nil {
				return nil, errLayout
			}
			out = append(out, proto.CloneOf(b))
		case *v2.ContentBlock_Attested:
			if k.Attested == nil || i >= len(approved) || !proto.Equal(k.Attested, approved[i]) {
				return nil, errLayout
			}
			out = append(out, &v2.ContentBlock{Kind: &v2.ContentBlock_Attested{Attested: approved[i]}})
			i++
		default:
			return nil, errLayout
		}
	}
	if i != len(approved) {
		return nil, errLayout
	}
	return out, nil
}

var errLayout = errors.New("可信片段的渲染结果无效")
