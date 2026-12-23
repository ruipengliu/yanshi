package tracing

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

const (
	// HeaderTraceparent 是 W3C Trace Context 标准请求头。
	HeaderTraceparent = "traceparent"
	// HeaderTracestate 是 W3C Trace Context 可选状态透传请求头。
	HeaderTracestate = "tracestate"

	maxTracestateLen     = 512
	maxTracestateMembers = 32
)

// TraceContext 表示符合 W3C Trace Context 规范的追踪上下文。
type TraceContext struct {
	TraceID string
	SpanID  string
	Flags   byte
	State   string
}

// ParseTraceparent 严格解析 W3C traceparent，拒绝全零 ID、version ff 与非法十六进制。
func ParseTraceparent(header string) (TraceContext, bool) {
	parts := strings.Split(strings.TrimSpace(header), "-")
	if len(parts) < 4 {
		return TraceContext{}, false
	}
	ver, traceID, spanID, flags := parts[0], parts[1], parts[2], parts[3]
	if len(ver) != 2 || !isLowerHex(ver) || ver == "ff" {
		return TraceContext{}, false
	}
	// 版本 00 要求恰好 4 段。
	if ver == "00" && len(parts) != 4 {
		return TraceContext{}, false
	}
	if len(traceID) != 32 || !isLowerHex(traceID) || isAllZero(traceID) {
		return TraceContext{}, false
	}
	if len(spanID) != 16 || !isLowerHex(spanID) || isAllZero(spanID) {
		return TraceContext{}, false
	}
	if len(flags) != 2 || !isLowerHex(flags) {
		return TraceContext{}, false
	}
	return TraceContext{
		TraceID: traceID,
		SpanID:  spanID,
		Flags:   hexByte(flags[0])<<4 | hexByte(flags[1]),
	}, true
}

// FormatTraceparent 按 W3C version 00 格式序列化 TraceContext。
func FormatTraceparent(tc TraceContext) string {
	if len(tc.TraceID) != 32 || !isLowerHex(tc.TraceID) || isAllZero(tc.TraceID) {
		return ""
	}
	if len(tc.SpanID) != 16 || !isLowerHex(tc.SpanID) || isAllZero(tc.SpanID) {
		return ""
	}
	return fmt.Sprintf("00-%s-%s-%02x", tc.TraceID, tc.SpanID, tc.Flags)
}

// ValidTracestate 校验 tracestate 长度、成员数与可见字符约束。
func ValidTracestate(raw string) bool {
	if raw == "" || len(raw) > maxTracestateLen {
		return false
	}
	members := 0
	for _, part := range strings.Split(raw, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		if !strings.Contains(p, "=") {
			return false
		}
		for i := 0; i < len(p); i++ {
			if p[i] < 0x20 || p[i] > 0x7e {
				return false
			}
		}
		members++
		if members > maxTracestateMembers {
			return false
		}
	}
	return members > 0
}

type traceContextKey struct{}

// ContextWithTraceContext 将远端提取的 TraceContext 写入 ctx。
func ContextWithTraceContext(ctx context.Context, tc TraceContext) context.Context {
	return context.WithValue(ctx, traceContextKey{}, tc)
}

// TraceContextFromContext 读取 ctx 中的远端 TraceContext。
func TraceContextFromContext(ctx context.Context) (TraceContext, bool) {
	if ctx == nil {
		return TraceContext{}, false
	}
	tc, ok := ctx.Value(traceContextKey{}).(TraceContext)
	return tc, ok
}

// ExtractHTTP 从入站 HTTP 请求提取合法的 traceparent 与 tracestate。
func ExtractHTTP(r *http.Request) (context.Context, TraceContext, bool) {
	if r == nil {
		return context.Background(), TraceContext{}, false
	}
	ctx := r.Context()
	tc, ok := ParseTraceparent(r.Header.Get(HeaderTraceparent))
	if !ok {
		return ctx, TraceContext{}, false
	}
	if state := strings.TrimSpace(strings.Join(r.Header.Values(HeaderTracestate), ",")); ValidTracestate(state) {
		tc.State = state
	}
	return ContextWithTraceContext(ctx, tc), tc, true
}

// TraceContext 从 Span 导出 W3C TraceContext，不修改 Span 状态，保持原采样位。
func (s *Span) TraceContext() (TraceContext, bool) {
	if s == nil {
		return TraceContext{}, false
	}
	s.mu.RLock()
	tid := s.traceID
	if tid == "" {
		tid = s.fallbackTraceID
	}
	spanID := nonzeroHex(s.id[:])
	flags := s.traceFlags
	state := s.traceState
	s.mu.RUnlock()
	if tid == "" {
		return TraceContext{}, false
	}
	return TraceContext{
		TraceID: tid,
		SpanID:  spanID,
		Flags:   flags,
		State:   state,
	}, true
}

// InjectHTTP 将当前活跃 Span 或入站远端 TraceContext 写入出站 HTTP 请求头。
func InjectHTTP(ctx context.Context, h http.Header) {
	if ctx == nil || h == nil {
		return
	}
	var tc TraceContext
	var ok bool
	if s := FromContext(ctx); s != nil {
		tc, ok = s.TraceContext()
	} else {
		tc, ok = TraceContextFromContext(ctx)
	}
	if !ok {
		return
	}
	if tp := FormatTraceparent(tc); tp != "" {
		h.Set(HeaderTraceparent, tp)
		if tc.State != "" && ValidTracestate(tc.State) {
			h.Set(HeaderTracestate, tc.State)
		}
	}
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isAllZero(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] != '0' {
			return false
		}
	}
	return true
}

func hexByte(c byte) byte {
	if c >= '0' && c <= '9' {
		return c - '0'
	}
	return c - 'a' + 10
}
