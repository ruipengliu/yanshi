package model

import (
	"context"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// Messages 只对已渲染的模型消息配对，不解释事件或选择上下文。
// 并行调用按声明顺序输出，期间的用户输入推迟到全部结果之后。
type Messages struct {
	MissingResult string
	out, deferred []Message
	calls         []*v1.ToolCall
	pending       []string
	results       map[string]Message
}

func (m *Messages) User(blocks []*v1.ContentBlock) {
	m.Add(Message{Role: RoleUser, Content: blocks})
}

func (m *Messages) Add(msg Message) {
	switch msg.Role {
	case RoleAssistant:
		m.flush()
		m.calls = msg.ToolCalls
		for _, call := range m.calls {
			m.pending = append(m.pending, call.GetCallId())
		}
	case RoleTool:
		// 旧日志中不属于当前轮的结果仍原位输出。
		if i := slices.Index(m.pending, msg.ToolCallID); i >= 0 {
			if m.results == nil {
				m.results = make(map[string]Message)
			}
			m.results[msg.ToolCallID] = msg
			m.pending = slices.Delete(m.pending, i, i+1)
			if len(m.pending) == 0 {
				m.flush()
			}
			return
		}
	case RoleUser:
		if len(m.pending) > 0 {
			m.deferred = append(m.deferred, msg)
			return
		}
	default:
		return
	}
	m.out = append(m.out, msg)
}

func (m *Messages) flush() {
	if len(m.calls) == 0 {
		return
	}
	for _, call := range m.calls {
		id := call.GetCallId()
		msg, ok := m.results[id]
		if !ok {
			msg = Message{Role: RoleTool, ToolCallID: id, Content: TextBlocks(m.MissingResult)}
		}
		m.out = append(m.out, msg)
	}
	m.calls, m.pending = nil, m.pending[:0]
	clear(m.results)
	m.out = append(m.out, m.deferred...)
	m.deferred = nil
}

// Finish 在历史末尾也补齐中断的调用。
func (m *Messages) Finish() []Message {
	m.flush()
	return m.out
}

// TruncateBackgroundResult 仅截断独立的后台结果，保留日志中的原文。
func TruncateBackgroundResult(input []*v1.ContentBlock, maxToolResult int) []*v1.ContentBlock {
	if len(input) != 1 || input[0].GetBackgroundResult() == nil {
		return input
	}
	r := input[0].GetBackgroundResult()
	cp := proto.CloneOf(r)
	cp.Content = TruncateBlocks(r.GetContent(), maxToolResult)
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_BackgroundResult{BackgroundResult: cp}}}
}

// InlineUserMedia 在请求的用户消息中内联图片和音频。替换内容块前先复制切片，避免改写历史。
func InlineUserMedia(ctx context.Context, messages []Message, maxBytes uint64, read func(context.Context, string) ([]byte, error)) {
	if read == nil {
		return
	}
	for i, msg := range messages {
		if msg.Role != RoleUser {
			continue
		}
		blocks := slices.Clone(msg.Content)
		for j, b := range blocks {
			media := b.GetMedia()
			id, ok := strings.CutPrefix(media.GetUri(), "artifact://")
			mime := media.GetMimeType()
			if !ok || id == "" || media.GetSize() > maxBytes ||
				!(strings.HasPrefix(mime, "image/") || strings.HasPrefix(mime, "audio/")) {
				continue
			}
			if data, err := read(ctx, id); err == nil {
				blocks[j] = &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: &v1.Media{
					MimeType: mime, Name: media.GetName(), Size: media.GetSize(), Uri: media.GetUri(), Data: data,
				}}}
			}
		}
		messages[i].Content = blocks
	}
}
