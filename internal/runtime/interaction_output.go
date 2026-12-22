package runtime

import (
	"context"
	"regexp"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/capability/capname"
	"yanshi/internal/interactionwire"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/policy"
	"yanshi/internal/session"
)

var interactionIcon = regexp.MustCompile(`^icon:[a-z_]{1,32}$`)

// checkInteractionMedia 从实际将发给客户端的媒体地址推导工件引用。
func (w *Worker) checkInteractionMedia(ctx context.Context, req policy.DisclosureRequest, images, links []string) error {
	req.ArtifactRefs = links
	for _, uri := range images {
		switch {
		case uri == "", interactionIcon.MatchString(uri):
		case strings.HasPrefix(uri, artifact.Scheme):
			req.ArtifactRefs = append(req.ArtifactRefs, uri)
		default:
			return policy.ErrDenied
		}
	}
	if len(req.ArtifactRefs) != 0 {
		if d, err := w.disclosureEvaluator().AuthorizeDisclosure(ctx, req); err != nil || d.Decision != policy.Allow {
			return policy.ErrDenied
		}
	}
	return nil
}

// checkQuestionOutput 重审待派发的问题。接管的 Worker 也可能遇到升级前已提交的调用。
func (w *Worker) checkQuestionOutput(ctx context.Context, req policy.DisclosureRequest, args string) error {
	if len(args) > interactionwire.MaxPayloadBytes {
		return policy.ErrDenied
	}
	view, err := questionView(args)
	if err != nil {
		return policy.ErrDenied
	}
	if err := w.checkInteractionMedia(ctx, req, view.images, nil); err != nil {
		return err
	}
	return w.reviewInteractionText(ctx, req.BusinessLine, req.SessionID, view.visibleText())
}

// prepareCardResult 建立 L0 持有的结果快照。送审时或追加重试期间，L1 仍可能持有原内容。
func (w *Worker) prepareCardResult(ctx context.Context, r *session.Run, callID string, req policy.DisclosureRequest, blocks []*v1.ContentBlock) (*v1.Event, error) {
	result := w.toolResult(r, callID, nil, false)
	for _, block := range blocks {
		result.GetToolResult().Content = append(result.GetToolResult().Content, proto.CloneOf(block))
	}
	if err := w.checkCardOutput(ctx, req, result.GetToolResult()); err != nil {
		return nil, err
	}
	return result, nil
}

// checkCardOutput 从最终的容器取得大小、实际送检内容及媒体引用。
func (w *Worker) checkCardOutput(ctx context.Context, req policy.DisclosureRequest, result *v1.ToolResult) error {
	if proto.Size(result) > interactionwire.MaxPayloadBytes {
		return policy.ErrDenied
	}
	var view *v1.Card
	var text strings.Builder
	for _, block := range result.GetContent() {
		switch kind := block.GetKind().(type) {
		case *v1.ContentBlock_Card:
			if kind == nil || kind.Card == nil || view != nil || kind.Card.GetCallId() != result.GetCallId() {
				return policy.ErrDenied
			}
			view = kind.Card
		case *v1.ContentBlock_Text:
			if kind == nil || kind.Text == nil {
				return policy.ErrDenied
			}
		default:
			return policy.ErrDenied
		}
		if !appendInteractionText(&text, block.ProtoReflect()) {
			return policy.ErrDenied
		}
	}
	if view != nil {
		images := []string{view.GetImage()}
		var links []string
		for _, element := range view.GetBody() {
			images = append(images, element.GetImage().GetUri())
			for _, item := range element.GetList().GetItems() {
				images = append(images, item.GetImage())
			}
			links = append(links, markdownArtifactRefs(element.GetMarkdown().GetText())...)
		}
		if err := w.checkInteractionMedia(ctx, req, images, links); err != nil {
			return err
		}
	}
	return w.reviewInteractionText(ctx, req.BusinessLine, req.SessionID, text.String())
}

func (w *Worker) reviewInteractionText(ctx context.Context, line, sid, text string) error {
	verdict, err := moderation.Check(ctx, w.cfg.Moderator, moderation.ForOutput(line, sid, text))
	if err != nil {
		return err
	}
	if verdict.Block {
		return moderation.ErrRejected
	}
	return nil
}

// callFailure 只在交互错误可安全公开时保留原文。拒审及审核不可用共用固定文案。
func (w *Worker) callFailure(ctx context.Context, r *session.Run, id, name, text string) *v1.Event {
	result := w.toolResult(r, id, model.TextBlocks(text), true)
	if name == capname.ShowCardCapability || name == capname.AskUserCapability {
		if proto.Size(result.GetToolResult()) > interactionwire.MaxPayloadBytes || !utf8.ValidString(text) ||
			w.reviewInteractionText(ctx, w.st.Created.GetBusinessLine(), w.st.SessionID, text) != nil {
			result.GetToolResult().Content = model.TextBlocks(moderation.Refusal)
		}
	}
	return result
}

// appendInteractionText 从实际载荷的每个字符串取送检文本。未知字段可能绕过审核并经二进制传输。
func appendInteractionText(text *strings.Builder, message protoreflect.Message) bool {
	if len(message.GetUnknown()) != 0 {
		return false
	}
	fields := message.Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		if !message.Has(field) {
			continue
		}
		value := message.Get(field)
		if field.IsList() {
			list := value.List()
			for j := range list.Len() {
				if !appendInteractionField(text, field.Kind(), list.Get(j)) {
					return false
				}
			}
		} else if !appendInteractionField(text, field.Kind(), value) {
			return false
		}
	}
	return true
}

func appendInteractionField(text *strings.Builder, kind protoreflect.Kind, value protoreflect.Value) bool {
	switch kind {
	case protoreflect.StringKind:
		if !utf8.ValidString(value.String()) {
			return false
		}
		text.WriteString(value.String())
		text.WriteByte('\n')
	case protoreflect.MessageKind:
		return appendInteractionText(text, value.Message())
	}
	return true
}
