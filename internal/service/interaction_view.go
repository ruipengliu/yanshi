package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/interactionwire"
	"yanshi/internal/moderation"
	"yanshi/internal/session"
)

// InteractionView 解释 v1 载荷。交互索引、响应资格与提交权限仍由 Service 裁决。
type InteractionView struct {
	CheckAction      func(*v1.Card, *v1.CardAction) (*v1.CardAction, error)
	ActionText       func(*v1.CardAction) string
	RenderAnswer     func(string, *interactionwire.Answer) (string, error)
	AttachmentAnswer string
}

func (s *Service) renderAnswer(ctx context.Context, st *session.State, c *session.Call, a *interactionwire.Answer) (string, error) {
	if s.InteractionView.RenderAnswer == nil {
		return "", ErrExecutionConfiguration
	}
	text, err := s.InteractionView.RenderAnswer(c.Call.GetArgumentsJson(), &interactionwire.Answer{
		Selected: slices.Clone(a.Selected), Values: maps.Clone(a.Values), Text: a.Text,
	})
	if err != nil {
		return "", s.interactionError(ctx, st, err)
	}
	return text, nil
}

// interactionError 保留审核通过的 v1 参数错误，状态码与业务回调返回的文本分开处理。
func (s *Service) interactionError(ctx context.Context, st *session.State, err error) error {
	text := err.Error()
	if len(text) > interactionwire.MaxPayloadBytes || !utf8.ValidString(text) ||
		s.moderate(ctx, moderation.ForOutput(st.Created.GetBusinessLine(), st.SessionID, text)) != nil {
		text = moderation.Refusal
	}
	return fmt.Errorf("%w: %s", ErrInvalid, text)
}

// reviewAnswer 审核与追加使用同一个结果。正文是兼容 JSON 时同时审查解码后的字符串。
func (s *Service) reviewAnswer(ctx context.Context, st *session.State, result *v1.ToolResult) error {
	if proto.Size(result) > interactionwire.MaxPayloadBytes {
		return fmt.Errorf("%w: interaction result exceeds %d bytes", ErrInvalid, interactionwire.MaxPayloadBytes)
	}
	if len(result.GetContent()) == 0 {
		return nil
	}
	text := result.GetContent()[0].GetText().GetText()
	if !utf8.ValidString(text) {
		return ErrInvalid
	}
	err := s.moderate(ctx, moderation.ForAnswerOutput(st.Created.GetBusinessLine(), st.SessionID, text))
	if errors.Is(err, moderation.ErrUnavailable) {
		slog.WarnContext(ctx, "answer moderation unavailable", "session", st.SessionID, "call", result.GetCallId(), "err", err)
		return moderation.ErrUnavailable
	}
	return err
}

// answerUserText 直接从响应载荷提取用户提交的文字。选项标签已随提问送审。
func answerUserText(a *interactionwire.Answer) string {
	parts := []string{a.Text}
	for _, name := range slices.Sorted(maps.Keys(a.Values)) {
		parts = append(parts, name, a.Values[name])
	}
	return strings.TrimSpace(strings.Join(parts, "\n"))
}
