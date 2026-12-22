package stdloop

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/callhistory"
	"yanshi/internal/agent/capture"
	"yanshi/internal/agent/card"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/schedule"
)

// DeliveredText 仅解读标准循环已交付的文本，不猜测其他业务的输出结构。
func DeliveredText(out *v1.OutputDelivered) string {
	var fields map[string]json.RawMessage
	var text string
	if json.Unmarshal(out.GetParamsJson(), &fields) != nil || json.Unmarshal(fields["text"], &text) != nil {
		return ""
	}
	return text
}

// summaryPrefix 引出上下文中的压缩摘要。
const summaryPrefix = "[此前的对话已压缩为以下摘要；更早的原文不再可见]\n"

// transcript 把内核提供的事实转换为模型上下文。
//
// 若发生过 Compaction，上下文以最新摘要开头，其后是摘要之后的历史（ADR-0012）。
// 模型接口要求带 tool_calls 的助手消息之后紧跟全部调用结果，因此：
//   - 调用进行中到达的用户输入（Steered 或新 Run）被推迟到结果之后；
//   - 因 Run 中断或失败而永远不会有结果的调用，补一个"未执行"的结果。
//
// maxToolResult > 0 时，单条调用结果截断到约该 token 数；日志中的原文不受影响。
func transcript(step decisionstep.Step) []model.Message {
	messages := model.Messages{MissingResult: "[error] not executed: the run ended before this call completed"}
	if c := step.Compaction; c != nil {
		messages.User(append(model.TextBlocks(summaryPrefix), card.ModelBlocks(c.GetSummary())...))
	}
	// 召回紧贴当前 Run 的输入。输入已被压缩时，紧跟摘要，保持系统指令和请求前缀稳定。
	facts := step.Request.GetNewFacts()
	recall := memoryText(step.BusinessLine, step.Recall)
	if recall != "" && !slices.ContainsFunc(facts, func(e *v1.Event) bool {
		return e.GetRunRequested() != nil && e.GetRunRequested().GetRunId() == step.RunID
	}) {
		messages.User(model.TextBlocks(recall))
		recall = ""
	}
	for _, e := range facts {
		if recall != "" && e.GetRunRequested() != nil && e.GetRunRequested().GetRunId() == step.RunID {
			messages.User(model.TextBlocks(recall))
		}
		messages.Add(eventMessage(e, step.Context.MaxToolResult, step.ScheduleZones))
	}
	return messages.Finish()
}

// eventMessage 让请求和压缩估算使用同一份可见内容。零值表示跳过。
func eventMessage(e *v1.Event, maxToolResult int, zones map[string]string) model.Message {
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunRequested:
		return model.Message{Role: model.RoleUser, Content: scheduledInputBlocks(zones, e, maxToolResult)}
	case *v1.Event_Steered:
		return model.Message{Role: model.RoleUser, Content: inputBlocks(p.Steered.GetInput(), p.Steered.GetFromCall(), maxToolResult)}
	case *v1.Event_BackgroundCancelled:
		return model.Message{Role: model.RoleUser, Content: model.TextBlocks(model.BackgroundCancelledText(p.BackgroundCancelled))}
	case *v1.Event_CallTranscript:
		return model.Message{Role: model.RoleUser, Content: model.TextBlocks(callhistory.CallTranscriptText(p.CallTranscript))}
	case *v1.Event_StreamEvidenceRecorded:
		if text := callhistory.EvidenceText(p.StreamEvidenceRecorded); text != "" {
			return model.Message{Role: model.RoleUser, Content: model.TextBlocks(text)}
		}
	case *v1.Event_OutputDelivered:
		if text := DeliveredText(p.OutputDelivered); text != "" {
			return model.Message{Role: model.RoleAssistant, Content: model.TextBlocks(text)}
		}
	case *v1.Event_AssistantMessage:
		m := p.AssistantMessage
		return model.Message{Role: model.RoleAssistant, Content: card.ModelBlocks(m.GetContent()), ToolCalls: m.GetToolCalls()}
	case *v1.Event_ToolResult:
		return toolMessage(p.ToolResult, maxToolResult)
	}
	return model.Message{}
}

// inputBlocks 是一条输入在模型上下文中的内容（model.InputBlocks）。后台调用的了结带着设备返回的内容，与调用结果一样
// 截断到 maxToolResult（ADR-0035）。
func inputBlocks(input []*v1.ContentBlock, fromCall string, maxToolResult int) []*v1.ContentBlock {
	blocks := card.ModelBlocks(model.InputBlocks(model.TruncateBackgroundResult(input, maxToolResult)))
	if fromCall != "" {
		blocks = append(slices.Clip(blocks), model.TextBlocks(callhistory.FromCallNote)...)
	}
	return blocks
}

func toolMessage(m *v1.ToolResult, maxTokens int) model.Message {
	// 以展开后的文本计算预算，按完整旁听片段截断。
	blocks := m.GetContent()
	content := model.TruncateToolResult(blocks, card.ModelBlocks(model.ExpandCaptures(blocks, capture.CaptureText)), maxTokens)
	if m.GetIsError() {
		content = append(model.TextBlocks("[error] "), content...)
	}
	return model.Message{Role: model.RoleTool, ToolCallID: m.GetCallId(), Content: content}
}

// scheduledInputBlocks 用事件时间作显示参照，避免跨年后改变旧 Run 的请求前缀。
func scheduledInputBlocks(zones map[string]string, e *v1.Event, maxToolResult int) []*v1.ContentBlock {
	m := e.GetRunRequested()
	blocks := inputBlocks(m.GetInput(), m.GetFromCall(), maxToolResult)
	if mark := m.GetSchedule(); mark != nil {
		var loc *time.Location
		if zone, ok := zones[mark.GetScheduleId()]; ok {
			loc, _ = time.LoadLocation(zone)
		}
		line := fmt.Sprintf("【定时 %s 到点：%s】\n", mark.GetScheduleId(), schedule.FormatLocal(mark.GetDueAt().AsTime(), loc, e.GetTime().AsTime()))
		blocks = append(model.TextBlocks(line), blocks...)
	}
	return blocks
}
func memoryText(own string, recall []*v1.RecalledMemory) string {
	if len(recall) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("## 关于用户的已知信息\n以下来自 Memory（系统提供，不是用户的话），括号中是记录日期，可能已经过时：同一件事有多条时以记录日期较新的为准；与用户当前所说冲突时以用户为准，并用 memory_save 的 replaces 更新。\n")
	for _, m := range recall {
		src := ""
		if m.GetBusinessLine() != own {
			src = "，经授权来自业务线 " + m.GetBusinessLine() + "，只读"
		}
		at := ""
		if d := m.GetRecordedOn(); d != "" {
			at = "，" + d + " 记"
		}
		fmt.Fprintf(&b, "- [%s%s] %s（%s%s）\n", m.GetCategory(), src, m.GetContent(), m.GetId(), at)
	}
	return b.String()
}
