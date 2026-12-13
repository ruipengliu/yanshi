package runtime

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentview"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/schedule"
	"yanshi/internal/session"
)

// summaryPrefix 引出上下文中的压缩摘要。
const summaryPrefix = "[此前的对话已压缩为以下摘要；更早的原文不再可见]\n"

// CallRendering 允许入口 A 为持久通话事实提供模型上下文。
type CallRendering struct {
	Transcript func(*v1.CallTranscript) string
	Evidence   func(*v1.StreamEvidenceRecorded) string
	InputNote  string
	Speaker    string
}

// HistoryRendering 为历史事实提供模型可见文本。
type HistoryRendering struct {
	// SummaryPrompts 由循环提供两种模式的完整指令，留空时沿用旧版。
	SummaryPrompts func(target int) decisionstep.SummaryPrompts
	DeliveredText  func(*v1.OutputDelivered) string
	CallRendering
	CaptureText    model.CaptureFormatter
	CardActionText func(*v1.CardAction) string
}

func (r HistoryRendering) delivered(out *v1.OutputDelivered) string {
	if r.DeliveredText == nil {
		return ""
	}
	return r.DeliveredText(out)
}

func (r HistoryRendering) blocks(blocks []*v1.ContentBlock) []*v1.ContentBlock {
	return model.ExpandCardActions(blocks, r.CardActionText)
}

// Transcript 把 Session 历史转换为模型上下文。
//
// 若发生过 Compaction，上下文以最新摘要开头，其后是摘要之后的历史（ADR-0012）。
// 模型接口要求带 tool_calls 的助手消息之后紧跟全部调用结果，因此：
//   - 调用进行中到达的用户输入（Steered 或新 Run）被推迟到结果之后；
//   - 因 Run 中断或失败而永远不会有结果的调用，补一个"未执行"的结果。
//
// maxToolResult > 0 时，单条调用结果截断到约该 token 数；日志中的原文不受影响。
func Transcript(st *session.State, maxToolResult int, rendering ...HistoryRendering) ([]model.Message, error) {
	return transcript(st, maxToolResult, math.MaxUint64, rendering...)
}

// transcriptThrough 是 Transcript 中对应 seq ≤ through 的前缀：摘要请求以它为前缀，与主请求共享前缀缓存。
// through 须是闭合边界（session.State.CanCut），此时前缀中没有尚无结果的调用。
func transcriptThrough(st *session.State, maxToolResult int, through uint64, rendering ...HistoryRendering) ([]model.Message, error) {
	return transcript(st, maxToolResult, through, rendering...)
}

func transcript(st *session.State, maxToolResult int, through uint64, rendering ...HistoryRendering) ([]model.Message, error) {
	var render HistoryRendering
	if len(rendering) > 0 {
		render = rendering[0]
	}
	call := render.CallRendering
	st = redoView(st)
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

	if c := st.Compaction; c != nil {
		out = append(out, model.Message{Role: model.RoleUser, Content: append(model.TextBlocks(summaryPrefix), render.blocks(c.GetSummary())...)})
	}
	// 当前 Run 的召回放在它的用户输入之前，而不是系统指令里：系统指令与工具定义保持不变，Run 内只在尾部追加，
	// 前缀缓存才能命中。该输入已被压缩进摘要时，放在摘要之后。
	var recall []*v1.ContentBlock
	active := st.Active()
	if active != nil {
		if t := memoryText(st, active); t != "" {
			recall = model.TextBlocks(t)
		}
	}
	placed := false
	// 当前 Run 的输入不在历史中（已被压缩）时，召回紧跟摘要；这一位置在完整上下文与前缀中相同。
	inHistory := false
	for _, e := range st.History {
		if active != nil && e.GetRunRequested().GetRunId() == active.ID {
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

	for _, e := range st.History {
		if e.GetSeq() > through {
			break
		}
		switch p := e.GetPayload().(type) {
		case *v1.Event_RunRequested:
			if recall != nil && p.RunRequested.GetRunId() == active.ID {
				deferUser(&out, &deferred, pending, recall)
				placed = true
			}
			deferUser(&out, &deferred, pending, scheduledInputBlocks(st, e, maxToolResult, render))
		case *v1.Event_Steered:
			deferUser(&out, &deferred, pending, inputBlocks(p.Steered.GetInput(), p.Steered.GetFromCall(), maxToolResult, render))
		case *v1.Event_BackgroundCancelled:
			// 与插话一样是一条用户消息：调用进行中时推迟到结果之后（ADR-0035）。
			deferUser(&out, &deferred, pending, model.TextBlocks(model.BackgroundCancelledText(p.BackgroundCancelled)))
		case *v1.Event_CallTranscript:
			// 双方的话都以用户消息呈现（文本注明说话方）：助手消息只能是模型自己的输出，且不能插在调用与结果之间。
			if call.Transcript != nil {
				if text := call.Transcript(p.CallTranscript); text != "" {
					deferUser(&out, &deferred, pending, model.TextBlocks(text))
				}
			}
		case *v1.Event_StreamEvidenceRecorded:
			if call.Evidence != nil {
				if text := call.Evidence(p.StreamEvidenceRecorded); text != "" {
					deferUser(&out, &deferred, pending, model.TextBlocks(text))
				}
			}
		case *v1.Event_OutputDelivered:
			if text := render.delivered(p.OutputDelivered); text != "" {
				closePending()
				out = append(out, model.Message{Role: model.RoleAssistant, Content: model.TextBlocks(text)})
			}
		case *v1.Event_AssistantMessage:
			closePending()
			content, tcs := modelVisible(p.AssistantMessage)
			out = append(out, model.Message{Role: model.RoleAssistant, Content: render.blocks(content), ToolCalls: tcs})
			for _, tc := range tcs {
				pending = append(pending, tc.GetCallId())
				calls = append(calls, tc.GetCallId())
			}
		case *v1.Event_ToolResult:
			m := p.ToolResult
			message, err := toolMessage(m, maxToolResult, render)
			if err != nil {
				return nil, err
			}
			i := slices.Index(pending, m.GetCallId())
			if i < 0 {
				// 不属于当前助手消息的结果（不应出现）照旧原位写出。
				out = append(out, message)
				continue
			}
			results[m.GetCallId()] = message
			pending = slices.Delete(pending, i, i+1)
			if len(pending) == 0 {
				flush()
			}
		}
	}
	closePending()
	if recall != nil && !placed && !inHistory {
		at := 0
		if st.Compaction != nil {
			at = 1
		}
		out = slices.Insert(out, at, model.Message{Role: model.RoleUser, Content: recall})
	}
	return out, nil
}

// contextView 返回模型上下文依据的投影。AgentDef 的 context.scope 为 run 时只含当前 Run 的事件：之前的 Run 及其压缩
// 摘要都不进入上下文（ADR-0012）。写入闸门与注入判断不用它，照旧按整个 Session 判断，只会更严。
// 返回的是浅拷贝：History 是新切片，其余字段与 st 共享，调用方只读。
func contextView(st *session.State, def *agentview.Definition) *session.State {
	st = redoView(st)
	r := st.Active()
	if def.Context.Scope != agentview.ScopeRun || r == nil {
		return st
	}
	start := uint64(0) // 当前 Run 的输入已被本 Run 的压缩收进摘要时为 0：剩下的历史都在本 Run 之内
	for _, e := range st.History {
		if e.GetRunRequested().GetRunId() == r.ID {
			start = e.GetSeq()
			break
		}
	}
	v := *st
	v.History = slices.DeleteFunc(slices.Clone(st.History), func(e *v1.Event) bool { return e.GetSeq() < start })
	if c := st.Compaction; c != nil && start > 0 && c.GetThroughSeq() < start {
		v.Compaction, v.CompactedAt = nil, 0
	}
	return &v
}

// modelVisible 是 AssistantMessage 中会再给模型看的部分：回复内容与调用。思考过程既不发回给模型，
// 也不进入压缩摘要（ADR-0034）：它不占上下文、不改变请求前缀；Transcript 与 renderForSummary 都经由这里取，
// 以免其中一处漏掉这条规则。
func modelVisible(m *v1.AssistantMessage) ([]*v1.ContentBlock, []*v1.ToolCall) {
	return m.GetContent(), m.GetToolCalls()
}

// inputBlocks 是一条输入在模型上下文中的内容（model.InputBlocks）。后台调用的了结带着设备返回的内容，与调用结果一样
// 截断到 maxToolResult（ADR-0035）。
func inputBlocks(input []*v1.ContentBlock, fromCall string, maxToolResult int, render HistoryRendering) []*v1.ContentBlock {
	blocks := render.blocks(model.InputBlocks(truncateInput(input, maxToolResult)))
	if fromCall != "" && render.InputNote != "" {
		blocks = append(slices.Clip(blocks), model.TextBlocks(render.InputNote)...)
	}
	return blocks
}

// truncateInput 返回把其中后台调用结果的内容截断后的输入；没有后台调用结果时原样返回。
func truncateInput(input []*v1.ContentBlock, maxToolResult int) []*v1.ContentBlock {
	r := session.BackgroundInput(input)
	if r == nil {
		return input
	}
	cp := proto.Clone(r).(*v1.BackgroundResult)
	cp.Content = model.TruncateBlocks(r.GetContent(), maxToolResult)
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

var errCaptureFormatterMissing = errors.New("可信片段文本展开策略未配置")

func expandCaptureBlocks(blocks []*v1.ContentBlock, formatter model.CaptureFormatter) ([]*v1.ContentBlock, error) {
	if formatter == nil {
		if slices.ContainsFunc(blocks, func(b *v1.ContentBlock) bool { return b.GetCapture() != nil }) {
			return nil, errCaptureFormatterMissing
		}
		return blocks, nil
	}
	expanded := model.ExpandCaptures(blocks, func(g *v1.CaptureSegment) string {
		return formatter(proto.CloneOf(g))
	})
	for i, b := range blocks {
		if b.GetCapture() != nil && expanded[i].GetText().GetText() == "" {
			return nil, errors.New("可信片段文本展开结果为空")
		}
	}
	return expanded, nil
}

func toolResultBlocks(blocks []*v1.ContentBlock, maxTokens int, render HistoryRendering) ([]*v1.ContentBlock, error) {
	expanded, err := expandCaptureBlocks(blocks, render.CaptureText)
	if err != nil {
		return nil, err
	}
	return model.TruncateToolResult(blocks, render.blocks(expanded), maxTokens), nil
}

func toolMessage(m *v1.ToolResult, maxTokens int, render HistoryRendering) (model.Message, error) {
	content, err := toolResultBlocks(m.GetContent(), maxTokens, render)
	if err != nil {
		return model.Message{}, err
	}
	if m.GetIsError() {
		content = append(model.TextBlocks("[error] "), content...)
	}
	return model.Message{Role: model.RoleTool, ToolCallID: m.GetCallId(), Content: content}, nil
}

// scheduledInputBlocks 用事件时间作显示参照，避免跨年后改变旧 Run 的请求前缀。
func scheduledInputBlocks(st *session.State, e *v1.Event, maxToolResult int, render HistoryRendering) []*v1.ContentBlock {
	m := e.GetRunRequested()
	blocks := inputBlocks(m.GetInput(), m.GetFromCall(), maxToolResult, render)
	if mark := m.GetSchedule(); mark != nil {
		var loc *time.Location
		if st != nil {
			if item := st.Schedules[mark.GetScheduleId()]; item != nil {
				loc, _ = time.LoadLocation(item.Created.GetTimeZone())
			}
		}
		line := fmt.Sprintf("【定时 %s 到点：%s】\n", mark.GetScheduleId(), schedule.FormatLocal(mark.GetDueAt().AsTime(), loc, e.GetTime().AsTime()))
		blocks = append(model.TextBlocks(line), blocks...)
	}
	return blocks
}
