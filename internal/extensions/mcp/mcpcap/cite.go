package mcpcap

import (
	"context"
	"encoding/json"
	"maps"
	"regexp"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capture"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
)

// Citation 是平台对旁听引用的说话人与时间证明（ADR-0052）。
// 原文由业务线保存；此元数据不附文字，避免引用核对额外复制原文。业务线据时间换算相对期限。
type Citation struct {
	Ref        string `json:"ref"`
	Speaker    string `json:"speaker,omitempty"` // "wearer" 或 "other"
	SpeakerKey string `json:"speaker_key,omitempty"`
	SpeakerRef string `json:"speaker_ref,omitempty"`
	Redacted   bool   `json:"redacted,omitempty"`
	// SpokenAt 与 TimeZone 取自片段（HostApp 填写），没有时为空。
	SpokenAt time.Time `json:"spoken_at,omitzero"`
	TimeZone string    `json:"time_zone,omitempty"`
	// Missing 表示本 Session 中没有这段旁听：编号写错，或引用了别的 Session。
	Missing bool `json:"missing,omitempty"`
}

// MaxCitations 是一次调用至多解析的引用数，超出的忽略，限制业务线收到的元数据。
const MaxCitations = 200

var refRE = regexp.MustCompile(`^#([0-9]+\.[0-9]+)$`)

// citationRefs 按首次出现的顺序提取引用，对象按键名遍历，同一编号只解析一次。
func citationRefs(args json.RawMessage) []string {
	var v any
	if err := json.Unmarshal(args, &v); err != nil {
		return nil // 参数不是 JSON 时没有引用；工具自己报告参数错误
	}
	refs := make([]string, 0)
	seen := map[string]bool{}
	var walk func(any)
	walk = func(v any) {
		switch x := v.(type) {
		case string:
			if m := refRE.FindStringSubmatch(x); m != nil && !seen[m[1]] && len(refs) < MaxCitations {
				seen[m[1]] = true
				refs = append(refs, m[1])
			}
		case []any:
			for _, y := range x {
				walk(y)
			}
		case map[string]any:
			for _, k := range slices.Sorted(maps.Keys(x)) {
				walk(x[k])
			}
		}
	}
	walk(v)
	return refs
}

// AttestedCitations 只解析业务线引用，查不到不回退到日志位置。through 为调用投影的序号，0 表示不限；
// History 会被压缩裁剪，因此从日志前缀中取同编号最近一次出现的片段。
func AttestedCitations(ctx context.Context, log eventlog.Log, sessionID string, through uint64, args json.RawMessage) ([]Citation, error) {
	refs := citationRefs(args)
	if refs == nil {
		return nil, nil
	}
	latest := map[string]*v2.AttestedSegment{}
	if len(refs) > 0 {
		events, err := eventlog.ReadAll(ctx, log, sessionID, 0)
		if err != nil {
			return nil, err
		}
		for _, e := range events {
			if through != 0 && e.GetSeq() > through {
				break
			}
			for _, b := range e.GetInputAccepted().GetInput() {
				if g := b.GetAttested(); g != nil && g.GetSourceRef() != "" {
					latest[g.GetSourceRef()] = g
				}
			}
		}
	}
	out := make([]Citation, 0, len(refs))
	for _, r := range refs {
		c := Citation{Ref: "#" + r, Missing: true}
		if ref, ok := capture.ParseRef(r); ok {
			if g := latest[ref.String()]; g != nil {
				c = citation(c.Ref, g)
			}
		}
		out = append(out, c)
	}
	return out, nil
}

func citation(ref string, g *v2.AttestedSegment) Citation {
	c := Citation{Ref: ref, Speaker: "wearer", SpeakerRef: g.GetExternalPartyRef(), Redacted: g.GetRedacted(), TimeZone: g.GetTimeZone()}
	if g.GetOccurredAt() != nil {
		c.SpokenAt = g.GetOccurredAt().AsTime()
	}
	if g.GetRole() == v2.ParticipantRole_PARTICIPANT_ROLE_OTHER {
		c.Speaker, c.SpeakerKey = "other", g.GetParticipantKey()
	}
	return c
}
