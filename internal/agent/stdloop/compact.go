package stdloop

import (
	"fmt"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agent/callhistory"
	"yanshi/internal/agent/card"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
)

const summaryHeader = "【上下文压缩】"

const summaryRetention = `4. 需要累计时，写明已处理的覆盖范围、未处理项和单位。按原分组紧凑保留每笔数值（组名=数值+数值+…），沿用已由工具核实的累计值并追加本次增量，禁止用心算小计替换原始数值。把用计算工具核对分组合计与总计列为后续步骤，避免重复计入重叠记录；
5. 出现过的工件 ID（art_…）、文件路径、设备名与能力名称，原样保留。`

const summaryFollowUp = summaryHeader + `请把以上对话（包括开头的对话摘要，如有）压缩成一份新的摘要，代替它们供你之后继续工作。

必须保留：
1. 用户的目标、约束、偏好，以及尚未完成的事项；
2. 已经执行且产生副作用的操作（如发送、写入、删除）及其结果，以及结果未知的操作——写明它们已执行或可能已执行，之后不得重复执行；
3. 已得到的关键事实、结论与数据——**把之后要用的数据直接写进摘要**（例如截至目前的累计值、按项汇总的数字、名单），不要写"之后再汇总"或"重新读取"：被压缩的原文之后不再可见；
` + summaryRetention + `

省略寒暄与过程细节。用陈述句客观记录。只输出摘要：不要回答用户，不要调用工具。摘要不超过约 %d 字。`

const summaryInstructions = summaryHeader + `你负责压缩一个 Agent 的对话上下文。阅读上一份摘要（如有）与其后的对话记录，写一份新的摘要代替它们，供 Agent 继续工作。

必须保留：
1. 用户的目标、约束、偏好，以及尚未完成的事项；
2. 已经执行且产生副作用的操作（如发送、写入、删除）及其结果，以及结果未知的操作——写明它们已执行或可能已执行，Agent 不得重复执行；
3. 已得到的关键事实、结论与数据；
` + summaryRetention + `

省略寒暄与过程细节。用陈述句客观记录，不要回答用户，不要调用工具。摘要不超过约 %d 字。`

// SummaryPrompts 统一生成标准循环规划和实际压缩所用的指令。
func SummaryPrompts(target int) decisionstep.SummaryPrompts {
	return decisionstep.SummaryPrompts{Prefix: fmt.Sprintf(summaryFollowUp, target), Text: fmt.Sprintf(summaryInstructions, target)}
}

// eventTokens 估算一个历史事件在模型上下文中占用的 token 数，与 Transcript 的呈现一致。
func eventTokens(e *v1.Event, maxToolResult int, zones map[string]string) int {
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunRequested:
		return model.EstimateMessage(model.Message{Content: scheduledInputBlocks(zones, e, maxToolResult)})
	case *v1.Event_Steered:
		return model.EstimateMessage(model.Message{Content: inputBlocks(p.Steered.GetInput(), p.Steered.GetFromCall(), maxToolResult)})
	case *v1.Event_BackgroundCancelled:
		return model.EstimateMessage(model.Message{Content: model.TextBlocks(model.BackgroundCancelledText(p.BackgroundCancelled))})
	case *v1.Event_CallTranscript:
		return model.EstimateMessage(model.Message{Content: model.TextBlocks(callhistory.CallTranscriptText(p.CallTranscript))})
	case *v1.Event_StreamEvidenceRecorded:
		if text := callhistory.EvidenceText(p.StreamEvidenceRecorded); text != "" {
			return model.EstimateMessage(model.Message{Content: model.TextBlocks(text)})
		}
	case *v1.Event_OutputDelivered:
		if text := DeliveredText(p.OutputDelivered); text != "" {
			return model.EstimateMessage(model.Message{Role: model.RoleAssistant, Content: model.TextBlocks(text)})
		}
	case *v1.Event_AssistantMessage:
		m := p.AssistantMessage
		return model.EstimateMessage(model.Message{Content: card.ModelBlocks(m.GetContent()), ToolCalls: m.GetToolCalls()})
	case *v1.Event_ToolResult:
		return model.EstimateMessage(toolMessage(p.ToolResult, maxToolResult))
	}
	return 0
}

// estimate 估算 req 的大小。若压缩之后有过模型调用，用其真实用量校准：
// 上次输入 + 上次输出 + 其后新增事件，取与纯估算的较大者（宁可早压缩）。
func estimate(step decisionstep.Step, req *model.Request, maxToolResult int) int {
	history := step.Request.GetNewFacts()
	n := model.EstimateRequest(req)
	for i := len(history) - 1; i >= 0; i-- {
		e := history[i]
		m := e.GetAssistantMessage()
		if m == nil {
			continue
		}
		if e.GetSeq() < step.CompactedAt || m.GetUsage().GetInputTokens() == 0 {
			break // 该用量测得于压缩之前，不代表当前上下文
		}
		cal := int(m.GetUsage().GetInputTokens() + m.GetUsage().GetOutputTokens())
		for _, after := range history[i+1:] {
			cal += eventTokens(after, maxToolResult, step.ScheduleZones)
		}
		return max(n, cal)
	}
	return n
}

// planCompaction 决定是否压缩以及截断到哪个 seq；返回 0 表示不压缩。
//
// 截断点须满足：闭合边界（session.State.CanCut）；不是最后一个历史事件（最新的输入或结果保留原文）；
// 上一份摘要加上被压缩的历史不超过阈值（摘要请求本身不能超限）。在此之上尽量保留 KeepRecent 的原文；
// 做不到（或 force）时退到满足条件的最晚截断点。每次压缩严格推进 through_seq，因此反复压缩必然终止。
//
// 摘要请求优先以主请求的前缀开头（命中前缀缓存），此时系统指令与工具定义也占用它的预算；按此预算找不到
// 截断点时（窗口相对工具定义很小），退回不带前缀的文本模式与原预算，usePrefix 为 false。
func planCompaction(step decisionstep.Step, req *model.Request) (through uint64, usePrefix bool) {
	cfg, force := step.Context, step.ForceCompact
	if !force && estimate(step, req, cfg.MaxToolResult) <= cfg.Threshold() {
		return 0, false
	}
	h := step.Request.GetNewFacts()
	if len(h) < 2 {
		return 0, false
	}
	sizes := make([]int, len(h))
	total := 0
	for i, e := range h {
		sizes[i] = eventTokens(e, cfg.MaxToolResult, step.ScheduleZones)
		total += sizes[i]
	}
	prefix, text := SummaryPrompts(cfg.Window/16).Budgets(req, cfg.Threshold()-model.EstimateTokens(step.Compaction.GetSummary()))
	if cut := pickCut(step, sizes, total, prefix, cfg.KeepRecent, force); cut > 0 {
		return cut, true
	}
	return pickCut(step, sizes, total, text, cfg.KeepRecent, force), false
}

// pickCut 在摘要请求预算 budget 内选择截断点：尽量保留 keep 的原文，做不到时退到最晚的可行截断点。
func pickCut(step decisionstep.Step, sizes []int, total, budget, keep int, force bool) uint64 {
	h := step.Request.GetNewFacts()
	if force {
		keep = 0
	}
	var best, fallback uint64
	prefix := 0
	for i, e := range h[:len(h)-1] {
		prefix += sizes[i]
		if prefix > budget {
			break
		}
		// 恢复出的转录可共享一个事实水位，预算须计入这一分组的全部消息。
		if e.GetSeq() == h[i+1].GetSeq() || !canCut(step, e.GetSeq()) {
			continue
		}
		fallback = e.GetSeq()
		if total-prefix >= keep {
			best = e.GetSeq()
		}
	}
	if best == 0 {
		best = fallback
	}
	return best
}

func canCut(step decisionstep.Step, through uint64) bool {
	if through <= step.Compaction.GetThroughSeq() || through > step.Request.GetFactsThrough() {
		return false
	}
	if step.CanCut != nil && !step.CanCut(through) {
		return false
	}
	before := map[string]bool{}
	for _, e := range step.Request.GetNewFacts() {
		if e.GetSeq() <= through {
			for _, call := range e.GetAssistantMessage().GetToolCalls() {
				before[call.GetCallId()] = true
			}
		} else if result := e.GetToolResult(); result != nil && before[result.GetCallId()] {
			return false
		}
	}
	return true
}
