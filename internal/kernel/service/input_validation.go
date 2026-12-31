package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// WithDevice 返回注明了用户所在设备的输入（返回新切片，不修改调用方的输入）：
// 当尚无结构化上下文时，前置一条只含设备标识的 StructuredContext。
func WithDevice(input []*v1.ContentBlock, device string, override bool) []*v1.ContentBlock {
	out := slices.Clone(input)
	for i, b := range out {
		if c := b.GetContext(); c != nil {
			if c.GetSchemaUri() == session.DeviceContextSchemaURI && !override {
				return out
			}
			if c.GetSchemaUri() == session.DeviceContextSchemaURI {
				raw, _ := json.Marshal(struct {
					Device string `json:"device"`
				}{Device: device})
				out[i] = &v1.ContentBlock{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{
					SchemaUri: session.DeviceContextSchemaURI,
					MediaType: "application/json",
					Data:      raw,
				}}}
			}
			return out
		}
	}
	raw, _ := json.Marshal(struct {
		Device string `json:"device"`
	}{Device: device})
	return append([]*v1.ContentBlock{{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{
		SchemaUri: session.DeviceContextSchemaURI,
		MediaType: "application/json",
		Data:      raw,
	}}}}, out...)
}

// 结构化上下文各字段上限：它随每条输入进入日志与上下文窗口，过长会挤占窗口。
const (
	MaxStructuredContextSchemaURI = 256
	MaxStructuredContextMediaType = 128
	MaxStructuredContextBytes     = 16384
)

// checkStructuredContext 要求每条输入至多一个结构化上下文、字段不超过上限，且不能脱离用户输入单独提交。
func checkStructuredContext(input []*v1.ContentBlock) error {
	n := 0
	for _, b := range input {
		c := b.GetContext()
		if c == nil {
			continue
		}
		n++
		if utf8.RuneCountInString(c.GetSchemaUri()) > MaxStructuredContextSchemaURI {
			return fmt.Errorf("%w: context.schema_uri exceeds %d characters", ErrInvalid, MaxStructuredContextSchemaURI)
		}
		if utf8.RuneCountInString(c.GetMediaType()) > MaxStructuredContextMediaType {
			return fmt.Errorf("%w: context.media_type exceeds %d characters", ErrInvalid, MaxStructuredContextMediaType)
		}
		if len(c.GetData()) > MaxStructuredContextBytes {
			return fmt.Errorf("%w: context.data exceeds %d bytes", ErrInvalid, MaxStructuredContextBytes)
		}
	}
	switch {
	case n > 1:
		return fmt.Errorf("%w: at most one structured context per input", ErrInvalid)
	case n == 1 && len(input) == 1:
		return fmt.Errorf("%w: structured context must accompany the user's input", ErrInvalid)
	}
	return nil
}

// normalizeMedia 把输入中的 Media 规范为本 Session 工件的引用：
//   - 不接受内联的字节：Event 中只放引用，文件内容不进日志；内容安全检查的也是工件，与模型看到的一致；
//   - 不接受其他地址（http 链接等）：模型适配器会把它直接交给模型，绕过内容安全检查；
//   - 类型、大小、名称取自工件的元数据，而不是客户端自报的值。
//
// 返回新的切片，不修改调用方的输入。
func (s *Service) normalizeMedia(ctx context.Context, sessionID string, input []*v1.ContentBlock) ([]*v1.ContentBlock, error) {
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

// moderateInput 调用统一输入策略 SPI 校验写前输入准入，拒绝或不可用时均不写日志。
func (s *Service) moderateInput(ctx context.Context, st *session.State, _ []*v1.ContentBlock) error {
	return s.checkInputPolicy(ctx, st.Created.GetBusinessLine(), st.Created.GetEndUser(), st.SessionID)
}

// ModerateInteractionBlocks 对交互响应（写日志及内联工件写入之前）执行写前输入内容安全检查。
func (s *Service) ModerateInteractionBlocks(ctx context.Context, st *session.State, blocks []*v1.ContentBlock) error {
	if s == nil {
		return ErrExecutionConfiguration
	}
	return s.moderateInput(ctx, st, blocks)
}
