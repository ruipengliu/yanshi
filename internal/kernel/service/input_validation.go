package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// WithDevice 返回注明了用户所在设备的输入（返回新切片，不修改调用方的输入）：已有界面上下文时写入其 device 字段，
// 否则在输入前加一个只含设备的界面上下文。override 为 false 时不覆盖已注明的设备。
func WithDevice(input []*v2.ContentBlock, device string, override bool) []*v2.ContentBlock {
	out := slices.Clone(input)
	for i, b := range out {
		if u := b.GetUiContext(); u != nil {
			if u.GetDevice() != "" && !override {
				return out
			}
			cp := proto.Clone(u).(*v2.UIContext)
			cp.Device = device
			out[i] = &v2.ContentBlock{Kind: &v2.ContentBlock_UiContext{UiContext: cp}}
			return out
		}
	}
	return append([]*v2.ContentBlock{{Kind: &v2.ContentBlock_UiContext{UiContext: &v2.UIContext{Device: device}}}}, out...)
}

// 界面上下文各字段的长度上限（字符）：它随每条输入进入上下文，过长会挤占窗口、稀释用户的话。
const (
	MaxUIContextScreen    = 100
	MaxUIContextRef       = 500
	MaxUIContextSelection = 2000
	MaxUIContextContent   = 8000
)

// checkUIContext 要求每条输入至多一个界面上下文、各字段不超过上限，且不能只有界面上下文而没有用户的话。
func checkUIContext(input []*v2.ContentBlock) error {
	n := 0
	for _, b := range input {
		u := b.GetUiContext()
		if u == nil {
			continue
		}
		n++
		for _, f := range []struct {
			name  string
			value string
			max   int
		}{{"screen", u.GetScreen(), MaxUIContextScreen}, {"ref", u.GetRef(), MaxUIContextRef}, {"device", u.GetDevice(), MaxUIContextScreen},
			{"selection", u.GetSelection(), MaxUIContextSelection}, {"content", u.GetContent(), MaxUIContextContent}} {
			if utf8.RuneCountInString(f.value) > f.max {
				return fmt.Errorf("%w: ui_context.%s exceeds %d characters", ErrInvalid, f.name, f.max)
			}
		}
	}
	switch {
	case n > 1:
		return fmt.Errorf("%w: at most one ui_context per input", ErrInvalid)
	case n == 1 && len(input) == 1:
		return fmt.Errorf("%w: ui_context must accompany the user's input", ErrInvalid)
	}
	return nil
}

// normalizeMedia 把输入中的 Media 规范为本 Session 工件的引用（ADR-0011）：
//   - 不接受内联的字节：Event 中只放引用，文件内容不进日志；内容安全检查的也是工件，与模型看到的一致；
//   - 不接受其他地址（http 链接等）：模型适配器会把它直接交给模型，绕过内容安全检查；
//   - 类型、大小、名称取自工件的元数据，而不是客户端自报的值。
//
// 返回新的切片，不修改调用方的输入。
func (s *Service) normalizeMedia(ctx context.Context, sessionID string, input []*v2.ContentBlock) ([]*v2.ContentBlock, error) {
	out, cloned := input, false
	for i, b := range input {
		m := b.GetMedia()
		if m == nil {
			continue
		}
		if len(m.GetData()) > 0 {
			return nil, fmt.Errorf("%w: media must reference an uploaded artifact, not carry inline data", ErrInvalid)
		}
		id, ok := artifact.ParseURI(m.GetUri())
		if !ok {
			return nil, fmt.Errorf("%w: media uri must be an artifact:// reference", ErrInvalid)
		}
		if s.Artifacts == nil {
			continue
		}
		meta, err := s.Artifacts.Stat(ctx, sessionID, id)
		if errors.Is(err, artifact.ErrNotFound) || (err == nil && meta.SessionID != sessionID) {
			// 别的 Session 的工件与不存在的同样回答，不透露它是否存在。
			return nil, fmt.Errorf("%w: artifact %s not found in this session", ErrInvalid, id)
		}
		if err != nil {
			return nil, err
		}
		if !cloned {
			out, cloned = slices.Clone(input), true
		}
		out[i] = meta.Block()
	}
	return out, nil
}

// moderateInput 检查用户输入（文本、界面上下文、图片与语音消息工件）。违规返回 ErrRejected，服务不可用返回 ErrUnavailable：都不写日志。
func (s *Service) moderateInput(ctx context.Context, st *session.State, input []*v2.ContentBlock) error {
	return s.moderate(ctx, moderation.ForInput(st.Created.GetBusinessLine(), st.SessionID, input))
}

// ModerateInteractionBlocks 对交互响应（写日志及内联工件写入之前）执行写前输入内容安全检查。
func (s *Service) ModerateInteractionBlocks(ctx context.Context, st *session.State, blocks []*v2.ContentBlock) error {
	if s == nil {
		return ErrExecutionConfiguration
	}
	return s.moderateInput(ctx, st, blocks)
}
