package runtime

import (
	"context"
	"errors"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model"
)

func TestCompactorRejectsIncompleteSummary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		invalid *model.Response
	}{
		{"pending_call", &model.Response{Content: model.TextBlocks("我先用工具核对。"), ToolCalls: calls("calc")}},
		{"call_signal", &model.Response{Content: model.TextBlocks("正在核对"), FinishReason: "tool_calls"}},
		{"legacy_call", &model.Response{Content: model.TextBlocks("正在核对"), FinishReason: "function_call"}},
		{"truncated", &model.Response{Content: model.TextBlocks("未完"), FinishReason: "length"}},
		{"blank", &model.Response{Content: model.TextBlocks(" \n\t")}},
		{"nil", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := 0
			in := SummaryInput{Prefix: &model.Request{System: "原始系统", Tools: []model.ToolSpec{{Name: "calc"}}}, Previous: model.TextBlocks("上次已确认的事实"), TargetTokens: 200}
			c := ModelCompactor{Model: summaryProvider(func(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
				n++
				if n == 1 {
					return tc.invalid, nil
				}
				if len(req.Tools) != 0 || !strings.Contains(model.Text(req.Messages[0].Content), "上次已确认的事实") {
					t.Fatal("降级请求带工具或缺少已确认的历史")
				}
				return &model.Response{Content: model.TextBlocks("有效摘要"), Usage: &v1.Usage{InputTokens: 9}}, nil
			})}
			resp, err := c.Summarize(t.Context(), in)
			if err != nil || n != 2 || resp == nil || model.Text(resp.Content) != "有效摘要" || resp.Usage.GetInputTokens() != 9 {
				t.Fatalf("错误采纳未完成摘要: %v, %v, 请求次数 %d", resp, err, n)
			}
			n = 0
			c.Model = summaryProvider(func(_ context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
				n++
				return tc.invalid, nil
			})
			if _, err := c.Summarize(t.Context(), in); err == nil || n != 2 {
				t.Fatalf("降级后仍然无效的摘要必须拒绝: %v, 请求次数 %d", err, n)
			}
			n = 0
			in.Prefix = nil
			if _, err := c.Summarize(t.Context(), in); err == nil || n != 1 {
				t.Fatalf("文本模式不能无限重试: %v, 请求次数 %d", err, n)
			}
		})
	}
}

func TestCompactorDoesNotRetryProviderFailure(t *testing.T) {
	n := 0
	failed := errors.New("provider failed")
	c := ModelCompactor{Model: summaryProvider(func(_ context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
		n++
		return nil, failed
	})}
	_, err := c.Summarize(t.Context(), SummaryInput{Prefix: &model.Request{System: "任务"}})
	if !errors.Is(err, failed) || n != 1 {
		t.Fatalf("额外发起调用: %v, 请求次数 %d", err, n)
	}
}

func TestCompactorDoesNotFallbackOnContentFilter(t *testing.T) {
	n := 0
	c := ModelCompactor{Model: summaryProvider(func(_ context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
		n++
		return &model.Response{Content: model.TextBlocks("部分内容"), FinishReason: "content_filter"}, nil
	})}
	if _, err := c.Summarize(t.Context(), SummaryInput{Prefix: &model.Request{System: "任务"}}); err == nil || n != 1 {
		t.Fatalf("命中过滤不应采纳或另发纯文本请求: %v, 请求次数 %d", err, n)
	}
}
