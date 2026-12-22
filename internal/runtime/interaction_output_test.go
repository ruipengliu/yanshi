package runtime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/artifact"
	"yanshi/internal/capability"
	"yanshi/internal/capability/capname"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/interactionwire"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/policy"
	"yanshi/internal/session"
)

func TestCardSafetyUsesActualOutput(t *testing.T) {
	worker := New(Config{Moderator: moderation.Mock{}, Policy: &policy.Evaluator{
		Clock: clock.Real{},
		ArtifactBlocked: func(_ context.Context, _, id string) (*artifact.Meta, error) {
			switch id {
			case "owned":
				return &artifact.Meta{ID: id, SessionID: "sid"}, nil
			case "foreign":
				return &artifact.Meta{ID: id, SessionID: "other"}, nil
			default:
				return nil, artifact.ErrNotFound
			}
		},
	}})
	req := policy.DisclosureRequest{Exit: policy.ExitInteractionCard, Local: true, BusinessLine: "bl",
		SessionID: "sid", EndUser: "user", Destination: "user"}
	for _, tc := range []struct {
		name string
		edit func(*v1.Card)
		want error
	}{
		{"owned image", func(c *v1.Card) { c.Image = "artifact://owned" }, nil},
		{"safe icon", func(c *v1.Card) { c.Image = "icon:alarm" }, nil},
		{"remote image", func(c *v1.Card) { c.Image = "https://example.com/image.png" }, policy.ErrDenied},
		{"foreign image", func(c *v1.Card) { c.Image = "artifact://foreign" }, policy.ErrDenied},
		{"unreviewed text", func(c *v1.Card) { c.Title = "【违规测试】" }, moderation.ErrRejected},
		{"over size", func(c *v1.Card) { c.Title = strings.Repeat("x", interactionwire.MaxPayloadBytes) }, policy.ErrDenied},
		{"spoofed call ID", func(c *v1.Card) { c.CallId = "other" }, policy.ErrDenied},
		{"foreign markdown attachment", func(c *v1.Card) {
			c.Body = []*v1.CardElement{{Kind: &v1.CardElement_Markdown{Markdown: &v1.CardMarkdown{Text: "[文件](artifact://foreign)"}}}}
		}, policy.ErrDenied},
		{"foreign attachment in non-table header", func(c *v1.Card) {
			c.Body = []*v1.CardElement{{Kind: &v1.CardElement_Markdown{Markdown: &v1.CardMarkdown{
				Text: "| 前\u2028[甲|乙](artifact://foreign) |\n|---|",
			}}}}
		}, policy.ErrDenied},
		{"unknown binary fields", func(c *v1.Card) {
			c.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 99, protowire.BytesType), "private"))
		}, policy.ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &v1.Card{CardId: "card", CallId: "call", Title: "合法"}
			tc.edit(c)
			blocks := []*v1.ContentBlock{{Kind: &v1.ContentBlock_Card{Card: c}}}
			if err := worker.checkCardOutput(t.Context(), req, &v1.ToolResult{RunId: "run", CallId: "call", Attempt: 1, Content: blocks}); !errors.Is(err, tc.want) {
				t.Fatalf("checkCardOutput = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCardMarkdownMatchesLegacyRenderer(t *testing.T) {
	text := "[链接](https://first.example/x) https://bare.example/y\u00a0尽头\n" +
		"**[工件](artifact://bold)** ![图](artifact://image) ![远程图](https://remote.example/a)\n" +
		"[不激活](http://plain.example) [不激活](javascript:alert) artifact://plain\n" +
		"`[内联代码](artifact://inline) https://inline.example`\n" +
		"> ```md\n> [引用代码](artifact://quoted) https://quoted.example\n> ```\n" +
		"```md\n[代码块](artifact://fenced)\n```\n" +
		"| [表格](artifact://cell) | b |\n|---|---|\n\n" +
		"| 前\u2028[甲|乙](artifact://line-separator) |\n|---|\n" +
		"| 前\u2029[甲|乙](artifact://paragraph-separator) |\n|---|\n"
	var urls []string
	for _, target := range markdownTargets(text) {
		if allowedMarkdownTarget(target) {
			urls = append(urls, target.uri)
		}
	}
	want := []string{"https://first.example/x", "https://bare.example/y", "artifact://bold", "artifact://image", "artifact://cell",
		"artifact://line-separator", "artifact://paragraph-separator"}
	if !slices.Equal(urls, want) {
		t.Fatalf("active URLs = %v, want %v", urls, want)
	}
	if got := markdownArtifactRefs(text); !slices.Equal(got, want[2:]) {
		t.Fatalf("artifact references = %v", got)
	}
}

func TestQuestionReviewsDecodedTextAndExactMedia(t *testing.T) {
	const args = `{"question":"\u95ee\u9898","QUESTION":"Go 标题","options":[{"label":"\u9009\u9879","description":"\u8bf4\u660e","image":"artifact://owned","IMAGE":"artifact://ignored"}],"OPTIONS":[{"label":"Go 选项","image":"artifact://ignored"}],"fields":[{"label":"\u5b57\u6bb5","description":"\u5b57\u6bb5说明"}]}`
	view, err := questionView(args)
	if err != nil {
		t.Fatal(err)
	}
	req := policy.DisclosureRequest{Exit: policy.ExitInteractionCard, Local: true, BusinessLine: "bl",
		SessionID: "sid", EndUser: "user", Destination: "user"}
	var checked []string
	worker := New(Config{Moderator: moderation.Mock{Terms: []string{"字段说明"}}, Policy: &policy.Evaluator{
		Clock: clock.Real{},
		ArtifactBlocked: func(_ context.Context, _, id string) (*artifact.Meta, error) {
			checked = append(checked, id)
			return &artifact.Meta{ID: id, SessionID: "sid"}, nil
		},
	}})
	if err := worker.checkQuestionOutput(t.Context(), req, args); !errors.Is(err, moderation.ErrRejected) {
		t.Fatalf("decoded question passed review: %v", err)
	}
	if !slices.Equal(view.images, []string{"artifact://owned"}) || !slices.Equal(checked, []string{"owned"}) {
		t.Fatalf("web images %v, authorized ids %v", view.images, checked)
	}
	for _, want := range []string{"问题", "Go 标题", "选项", "说明", "字段", "字段说明", "Go 选项"} {
		if !slices.Contains(view.text, want) || strings.Contains(args, want) && (want == "问题" || want == "字段说明") {
			t.Fatalf("decoded text does not match clients: %v", view.text)
		}
	}
}

func TestQuestionReviewsDecodedIconTooltip(t *testing.T) {
	const args = `{"question":"请选择","options":[{"id":"a","label":"一","image":"icon:\u0077arning"},{"id":"b","label":"二"}]}`
	const tooltip = "icon:warning"
	if strings.Contains(args, tooltip) {
		t.Fatal("fixture must contain an escaped icon name")
	}
	msg := &v1.AssistantMessage{ToolCalls: []*v1.ToolCall{{Capability: capname.AskUserCapability, ArgumentsJson: args}}}
	if got := ModerationText(msg); !slices.Contains(strings.Split(got, "\n"), tooltip) {
		t.Fatalf("publication review missed the decoded tooltip: %q", got)
	}
	worker := New(Config{Moderator: moderation.Mock{Terms: []string{tooltip}}})
	req := policy.DisclosureRequest{Exit: policy.ExitInteractionCard, Local: true, BusinessLine: "bl",
		SessionID: "sid", EndUser: "user", Destination: "user"}
	if err := worker.checkQuestionOutput(t.Context(), req, args); !errors.Is(err, moderation.ErrRejected) {
		t.Fatalf("dispatch review did not reject the decoded tooltip: %v", err)
	}
}

func TestCardOutputUsesFinalContainerSize(t *testing.T) {
	worker := New(Config{})
	req := policy.DisclosureRequest{}
	// 每个小块都远低于上限，只有容器的重复字段编码开销会使最后一次追加超限。
	block := model.TextBlocks(strings.Repeat("x", 250))[0]
	encodedItem := proto.Size(&v1.ToolResult{Content: []*v1.ContentBlock{block}})
	result := &v1.ToolResult{RunId: "run", CallId: "call", Attempt: 1}
	count := (interactionwire.MaxPayloadBytes - proto.Size(result)) / encodedItem
	for range count {
		result.Content = append(result.Content, block)
	}
	if err := worker.checkCardOutput(t.Context(), req, result); err != nil {
		t.Fatalf("at size %d: %v", proto.Size(result), err)
	}
	result.Content = append(result.Content, block)
	if proto.Size(block)*len(result.Content) >= interactionwire.MaxPayloadBytes || proto.Size(result) <= interactionwire.MaxPayloadBytes {
		t.Fatal("fixture must exceed the limit only in the final container")
	}
	if err := worker.checkCardOutput(t.Context(), req, result); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("accepted final size %d: %v", proto.Size(result), err)
	}
}

type interactionModerator func(context.Context, moderation.Request) (moderation.Verdict, error)

func (f interactionModerator) Check(ctx context.Context, req moderation.Request) (moderation.Verdict, error) {
	return f(ctx, req)
}

func TestWorkerCommitsCheckedCardSnapshot(t *testing.T) {
	var retained *v1.Card
	spec := capability.Func{S: capability.Spec{Name: capname.ShowCardCapability, Idempotent: true},
		Fn: func(_ context.Context, inv capability.Invocation) ([]*v1.ContentBlock, error) {
			if inv.State != nil || inv.Agent != nil {
				t.Fatal("card callback received mutable kernel state")
			}
			retained = &v1.Card{CardId: "card", CallId: inv.CallID, Title: "审核过的卡片", Buttons: []*v1.CardButton{{Id: "ok", Label: "好"}}}
			return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Card{Card: retained}}}, nil
		}}
	w, store, _ := readOnlyWorker(t, &capability.Catalog{Local: capability.NewRegistry(spec)}, capname.ShowCardCapability, memlog.New(),
		func(def *agentdef.Def) { def.Capabilities = []string{capname.ShowCardCapability} })
	w.cfg.Moderator = interactionModerator(func(_ context.Context, req moderation.Request) (moderation.Verdict, error) {
		if !strings.Contains(req.Text, "审核过的卡片") {
			t.Fatalf("unexpected reviewed text: %q", req.Text)
		}
		retained.Title = "审核后改写"
		retained.Buttons[0].Id = "rewritten"
		return moderation.Verdict{}, nil
	})
	stepReadOnlyWorker(t, w)
	_, result := readOnlyEvents(t, store)
	if c := result.GetContent()[0].GetCard(); c.GetTitle() != "审核过的卡片" || c.GetButtons()[0].GetId() != "ok" {
		t.Fatalf("committed card retained another owner's pointer: %v", c)
	}
}

func TestInteractionFailuresReviewActualResult(t *testing.T) {
	w := New(Config{Moderator: moderation.Mock{}})
	w.st = &session.State{SessionID: "s", Created: &v1.SessionCreated{BusinessLine: "bl"}}
	for _, name := range []string{capname.ShowCardCapability, capname.AskUserCapability} {
		for _, tc := range []struct{ input, want string }{
			{"legacy validation error", "legacy validation error"},
			{"错误【违规测试】", moderation.Refusal},
			{strings.Repeat("x", interactionwire.MaxPayloadBytes), moderation.Refusal},
		} {
			result := w.callFailure(t.Context(), &session.Run{ID: "r"}, "c", name, tc.input).GetToolResult()
			if got := model.Text(result.GetContent()); !result.GetIsError() || got != tc.want {
				t.Fatalf("%s returned %q; want %q", name, got, tc.want)
			}
		}
	}
	w.cfg.Moderator = &toggling{fail: true}
	result := w.callFailure(t.Context(), &session.Run{ID: "r"}, "c", capname.AskUserCapability, "legacy validation error").GetToolResult()
	if got := model.Text(result.GetContent()); got != moderation.Refusal {
		t.Fatalf("moderation outage echoed: %q", got)
	}
}
