package decisionstep

import (
	"errors"
	"strings"

	"yanshi/internal/model"
)

// ValidateSummary 在推进覆盖水位前检查摘要是否完整。调用前的说明文字无法替代被压缩的历史。
func ValidateSummary(resp *model.Response) error {
	if resp == nil || strings.TrimSpace(model.Text(resp.Content)) == "" {
		return errors.New("empty summary")
	}
	if len(resp.ToolCalls) != 0 || resp.FinishReason == "tool_calls" || resp.FinishReason == "function_call" {
		return errors.New("summary contains a tool call")
	}
	if resp.FinishReason == "length" || resp.FinishReason == "content_filter" {
		return errors.New("incomplete summary")
	}
	return nil
}
