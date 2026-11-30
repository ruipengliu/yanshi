package stdloop

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/l1/callhistory"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/schedule"
)

// summaryPrefix 引出上下文中的压缩摘要。
const summaryPrefix = "[此前的对话已压缩为以下摘要；更早的原文不再可见]\n"

// transcript 把内核提供的事实转换为模型上下文。
//
// 若发生过 Compaction，上下文以最新摘要开头，其后是摘要之后的历史（docs/design/m2-long-runs.md §2）。
// 模型接口要求带 tool_calls 的助手消息之后紧跟全部调用结果，因此：
//   - 调用进行中到达的用户输入（Steered 或新 Run）被推迟到结果之后；
//   - 因 Run 中断或失败而永远不会有结果的调用，补一个"未执行"的结果。
//
// maxToolResult > 0 时，单条调用结果截断到约该 token 数；日志中的原文不受影响。
func transcript(step decisionstep.Step) []model.Message {
	maxToolResult := step.Context.MaxToolResult
	var out, deferred []model.Message
	var pending []string // 当前助手消息中尚无结果的调用，按顺序
	// 当前助手消息的调用与已到的结果：结果按调用的顺序写出，与到达顺序无关。并行委托的子 Run 完成顺序不定
	// （ADR-0055），按调用顺序使同一组结果给出同一份上下文，提供商也要求结果紧跟在调用之后。
	var calls []string
	results := map[string]model.Message{}
	flush := func() {
		for _, id := range calls {
			if m, ok := results[id]; ok {
				out = append(out, m)
			} else {
				out = append(out, model.Message{Role: model.RoleTool, ToolCallID: id,
					Content: model.TextBlocks("[error] not executed: the run ended before this call completed")})
			}
		}
		calls, pending, results = nil, nil, map[string]model.Message{}
		out = append(out, deferred...)
		deferred = nil
	}

	if c := step.Compaction; c != nil {
		out = append(out, model.Message{Role: model.RoleUser, Content: append(model.TextBlocks(summaryPrefix), c.GetSummary()...)})
	}
	// 当前 Run 的召回放在它的用户输入之前，而不是系统指令里：系统指令与工具定义保持不变，Run 内只在尾部追加，
	// 前缀缓存才能命中。该输入已被压缩进摘要时，放在摘要之后。
	var recall []*v1.ContentBlock
	if t := memoryText(step.BusinessLine, step.Recall); t != "" {
		recall = model.TextBlocks(t)
	}
	placed := false
	// 当前 Run 的输入不在历史中（已被压缩）时，召回紧跟摘要；这一位置在完整上下文与前缀中相同。
	inHistory := false
	for _, e := range step.Request.GetNewFacts() {
		if step.RunID != "" && e.GetRunRequested().GetRunId() == step.RunID {
			inHistory = true
		}
	}

	closePending := func() {
		if len(pending) > 0 || len(results) > 0 {
			flush()
			return
		}
		calls = nil
		out = append(out, deferred...)
		deferred = nil
	}

	for _, e := range step.Request.GetNewFacts() {
		switch p := e.GetPayload().(type) {
		case *v1.Event_RunRequested:
			if recall != nil && p.RunRequested.GetRunId() == step.RunID {
				deferUser(&out, &deferred, pending, recall)
				placed = true
			}
			deferUser(&out, &deferred, pending, scheduledInputBlocks(step.ScheduleZones, e, maxToolResult))
		case *v1.Event_Steered:
			deferUser(&out, &deferred, pending, inputBlocks(p.Steered.GetInput(), p.Steered.GetFromCall(), maxToolResult))
		case *v1.Event_BackgroundCancelled:
			// 与插话一样是一条用户消息：调用进行中时推迟到结果之后（ADR-0035）。
			deferUser(&out, &deferred, pending, model.TextBlocks(model.BackgroundCancelledText(p.BackgroundCancelled)))
		case *v1.Event_CallTranscript:
			// 双方的话都以用户消息呈现（文本注明说话方）：助手消息只能是模型自己的输出，且不能插在调用与结果之间。
			deferUser(&out, &deferred, pending, model.TextBlocks(callhistory.CallTranscriptText(p.CallTranscript)))
		case *v1.Event_StreamEvidenceRecorded:
			if text := callhistory.EvidenceText(p.StreamEvidenceRecorded); text != "" {
				deferUser(&out, &deferred, pending, model.TextBlocks(text))
			}
		case *v1.Event_AssistantMessage:
			closePending()
			content, tcs := modelVisible(p.AssistantMessage)
			out = append(out, model.Message{Role: model.RoleAssistant, Content: content, ToolCalls: tcs})
			for _, tc := range tcs {
				pending = append(pending, tc.GetCallId())
				calls = append(calls, tc.GetCallId())
			}
		case *v1.Event_ToolResult:
			m := p.ToolResult
			i := slices.Index(pending, m.GetCallId())
			if i < 0 {
				// 不属于当前助手消息的结果（不应出现）照旧原位写出。
				out = append(out, toolMessage(m, maxToolResult))
				continue
			}
			results[m.GetCallId()] = toolMessage(m, maxToolResult)
			pending = slices.Delete(pending, i, i+1)
			if len(pending) == 0 {
				flush()
			}
		}
	}
	closePending()
	if recall != nil && !placed && !inHistory {
		at := 0
		if step.Compaction != nil {
			at = 1
		}
		out = slices.Insert(out, at, model.Message{Role: model.RoleUser, Content: recall})
	}
	return out
}

// modelVisible 是 AssistantMessage 中会再给模型看的部分：回复内容与调用。思考过程既不发回给模型，
// 也不进入压缩摘要（ADR-0034）：它不占上下文、不改变请求前缀；Transcript 与 renderForSummary 都经由这里取，
// 以免其中一处漏掉这条规则。
func modelVisible(m *v1.AssistantMessage) ([]*v1.ContentBlock, []*v1.ToolCall) {
	return m.GetContent(), m.GetToolCalls()
}

// inputBlocks 是一条输入在模型上下文中的内容（model.InputBlocks）。后台调用的了结带着设备返回的内容，与调用结果一样
// 截断到 maxToolResult（ADR-0035）。
func inputBlocks(input []*v1.ContentBlock, fromCall string, maxToolResult int) []*v1.ContentBlock {
	blocks := model.InputBlocks(truncateInput(input, maxToolResult))
	if fromCall != "" {
		blocks = append(slices.Clip(blocks), model.TextBlocks(callhistory.FromCallNote)...)
	}
	return blocks
}

// truncateInput 返回把其中后台调用结果的内容截断后的输入；没有后台调用结果时原样返回。
func truncateInput(input []*v1.ContentBlock, maxToolResult int) []*v1.ContentBlock {
	if len(input) != 1 || input[0].GetBackgroundResult() == nil {
		return input
	}
	r := input[0].GetBackgroundResult()
	cp := proto.CloneOf(r)
	cp.Content = truncateBlocks(r.GetContent(), maxToolResult)
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_BackgroundResult{BackgroundResult: cp}}}
}

func deferUser(out, deferred *[]model.Message, pending []string, input []*v1.ContentBlock) {
	m := model.Message{Role: model.RoleUser, Content: input}
	if len(pending) > 0 {
		*deferred = append(*deferred, m)
	} else {
		*out = append(*out, m)
	}
}

func toolMessage(m *v1.ToolResult, maxTokens int) model.Message {
	// 先截断、再展开旁听片段：截断按片段估算，不会把一段话截成两半而丢掉它的说话人前缀。
	content := model.ExpandCaptures(truncateBlocks(m.GetContent(), maxTokens))
	if m.GetIsError() {
		content = append(model.TextBlocks("[error] "), content...)
	}
	return model.Message{Role: model.RoleTool, ToolCallID: m.GetCallId(), Content: content}
}

// truncateBlocks 把内容截断到约 maxTokens 个 token（maxTokens <= 0 表示不限），并注明原始大小。
func truncateBlocks(blocks []*v1.ContentBlock, maxTokens int) []*v1.ContentBlock {
	total := model.EstimateTokens(blocks)
	if maxTokens <= 0 || total <= maxTokens {
		return blocks
	}
	var out []*v1.ContentBlock
	budget := maxTokens
	for _, b := range blocks {
		n := model.EstimateTokens([]*v1.ContentBlock{b})
		if n <= budget {
			out = append(out, b)
			budget -= n
			continue
		}
		if t := b.GetText(); t != nil && budget > 0 {
			head, _ := model.TruncateText(t.GetText(), budget)
			out = append(out, model.TextBlocks(head)...)
		}
		break
	}
	return append(out, model.TextBlocks(fmt.Sprintf("\n[已截断：原始约 %d tokens]", total))...)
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
