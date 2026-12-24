package mcpcap

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"time"
	"unicode/utf8"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capture"
)

// 兼容页仅接受结构化证据，业务线不能附加自由文本、来源或审核标记。
type structuredPage struct {
	Kind     string                  `json:"kind"`
	Span     string                  `json:"span"`
	Cont     bool                    `json:"cont"`
	Done     bool                    `json:"done"`
	Ended    bool                    `json:"ended"`
	Segments []capture.LegacySegment `json:"segments"`
	LastAt   string                  `json:"last_at"`
	TimeZone string                  `json:"time_zone"`
}

type pageLimits struct {
	Limit    int `json:"limit"`
	MaxChars int `json:"max_chars"`
	MaxBytes int `json:"max_bytes"`
}

func invalidPage() error {
	return &capability.ToolError{Message: "业务线返回的旁听页无效：格式或预算"}
}

var rejectPageNull = jsonv2.WithUnmarshalers(jsonv2.UnmarshalFromFunc(func(d *jsontext.Decoder, _ any) error {
	if d.PeekKind() == 'n' {
		return invalidPage()
	}
	return errors.ErrUnsupported
}))

// PageValidator 供同进程和独立适配器的工具在派发边界复核页，并由内核按说话人推导污点。
type PageValidator struct{}

func (PageValidator) AttestedSegments(raw json.RawMessage) ([]*v2.AttestedSegment, error) {
	return parsePage(raw, nil)
}

func parsePage(raw json.RawMessage, options any) ([]*v2.AttestedSegment, error) {
	// 与入口默认分页预算一致。请求可以收紧上限，独立适配器没有请求选项时也要复核。
	limits := pageLimits{Limit: 500, MaxChars: 6000, MaxBytes: 4096}
	if options != nil {
		data, err := json.Marshal(options)
		request := limits
		if err != nil || jsonv2.Unmarshal(data, &request) != nil {
			return nil, invalidPage()
		}
		limits.Limit = min(limits.Limit, request.Limit)
		limits.MaxChars = min(limits.MaxChars, request.MaxChars)
		limits.MaxBytes = min(limits.MaxBytes, request.MaxBytes)
	}
	var p structuredPage
	if len(raw) > limits.MaxBytes || jsonv2.Unmarshal(raw, &p, jsonv2.RejectUnknownMembers(true), rejectPageNull) != nil ||
		!validZone(p.TimeZone) || len(p.Segments) > limits.Limit {
		return nil, invalidPage()
	}
	if p.LastAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, p.LastAt); err != nil {
			return nil, invalidPage()
		}
	}
	span, ok := capture.ParseRef(p.Span)
	switch p.Kind {
	case "empty":
		if len(p.Segments) != 0 || p.Span != "" || p.Cont || p.Done || p.Ended || p.LastAt != "" || p.TimeZone != "" {
			return nil, invalidPage()
		}
		return nil, nil
	case "in_progress":
		if !ok || len(p.Segments) != 0 || p.LastAt == "" || p.Cont || p.Done || p.Ended {
			return nil, invalidPage()
		}
		return nil, nil
	case "page":
		if !ok || len(p.Segments) == 0 {
			return nil, invalidPage()
		}
	default:
		return nil, invalidPage()
	}
	segments := make([]*v2.AttestedSegment, 0, len(p.Segments))
	prev, chars := span, 0
	for i, s := range p.Segments {
		ref, ok := capture.ParseRef(s.Ref)
		// 续页首段必须晚于时段起点，其余片段严格递增。
		before := ref.Seq < prev.Seq || ref.Seq == prev.Seq && ref.Index < prev.Index
		if !ok || before || ref == prev && (i > 0 || p.Cont) || !validZone(s.TimeZone) {
			return nil, invalidPage()
		}
		g, err := s.AttestedSegment()
		chars += utf8.RuneCountInString(s.Text)
		if err != nil || chars > limits.MaxChars {
			return nil, invalidPage()
		}
		segments = append(segments, g)
		prev = ref
	}
	return segments, nil
}

func validZone(zone string) bool {
	if zone == "" {
		return true
	}
	if zone == "Local" || len(zone) > 64 {
		return false
	}
	_, err := time.LoadLocation(zone)
	return err == nil
}
