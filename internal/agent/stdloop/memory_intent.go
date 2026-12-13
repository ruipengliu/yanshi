package stdloop

import (
	"regexp"
	"slices"
	"strings"

	"golang.org/x/text/unicode/norm"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agent/memory"
	"yanshi/internal/capability/capname"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
)

var (
	quotedText = regexp.MustCompile("(?s)『[^』]*』|「[^」]*」|“[^”]*”|‘[^’]*’|\x22[^\x22]*\x22|'[^']*'|\x60[^\x60]*\x60")
	sentences  = regexp.MustCompile(`[。！？!?；;\n]+|\.\s+`)
	clauses    = regexp.MustCompile(`[，,]+`)
	// 限定祈使句的起点与目的地，转述的指令或保存到文件不构成记忆请求。
	rememberRequest = regexp.MustCompile(`(?i)^(?:(?:请|麻烦|帮我|替我|顺便|另外|你|务必|也)\s*)*(?:记住|记下|记一下|(?:把|将).{1,96}(?:记住|记下|记一下)|(?:(?:把|将).{1,96})?(?:记入|记到|存入|存到|保存到|加入|写入)(?:你的|我的)?(?:长期)?记忆|(?:please\s+)?(?:remember\b|save .{1,96} (?:in|to) (?:my |your )?memory\b))`)
	declineSave     = regexp.MustCompile(`(?i)(?:不要|不用|不必|不许|无需|不想|别|禁止).{0,32}(?:记住|记下|记到|记忆|保存|存入)|\b(?:do not|don't|never) (?:remember|save)\b`)
)

type memoryPolicy struct {
	refuse, declined, external, requested, quoted bool
}

// 只从本 Run 的直接输入识别保存请求。这里仅决定是否提议，外部材料仍须逐次审批。
func memoryIntent(step decisionstep.Step, req *model.Request) memoryPolicy {
	if !slices.ContainsFunc(req.Tools, func(t model.ToolSpec) bool { return t.Name == capname.MemorySaveCapability }) {
		return memoryPolicy{}
	}
	p := memoryPolicy{external: externalMaterial(step, req)}
	for _, src := range sourceTexts(step) {
		original := norm.NFKC.String(src.Text)
		// 引文中的标点不是指令边界，号码只关联同一句中的保存意图。
		text := quotedText.ReplaceAllStringFunc(original, func(q string) string {
			p.quoted = true
			if memory.SensitiveNumber(q) {
				return "\x00"
			}
			return " "
		})
		for _, sentence := range sentences.Split(text, -1) {
			sensitive := strings.ContainsRune(sentence, 0) || memory.SensitiveNumber(sentence)
			for _, part := range clauses.Split(sentence, -1) {
				clause := strings.TrimSpace(part)
				if declineSave.MatchString(clause) {
					p.declined = true
					continue
				}
				request := rememberRequest.MatchString(clause)
				p.requested = p.requested || request
				if sensitive && (request || strings.HasPrefix(clause, "请保存") || strings.HasPrefix(clause, "帮我保存")) {
					p.refuse = true
				}
			}
		}
	}
	return p
}

func externalMaterial(step decisionstep.Step, req *model.Request) bool {
	// 当前 Run 中的插话可能排在工具结果之后；归属优先取事件。恢复的无 Run 标识转录只检查最新输入后的工具。
	for _, e := range step.Request.GetNewFacts() {
		msg := e.GetAssistantMessage()
		if msg.GetRunId() == step.SourceRunID && step.SourceRunID != "" && e.Seq <= step.Request.GetFactsThrough() {
			for _, call := range msg.ToolCalls {
				if capname.IsRouted(call.GetCapability()) || capname.IsMCP(call.GetCapability()) {
					return true
				}
			}
		}
	}
	for i := len(req.Messages) - 1; i >= 0; i-- {
		m := req.Messages[i]
		for _, call := range m.ToolCalls {
			if capname.IsRouted(call.GetCapability()) || capname.IsMCP(call.GetCapability()) {
				return true
			}
		}
		for _, b := range m.Content {
			// 连接入口会给纯文本自动附上设备标签。只有实际页面材料才需要缓冲回复。
			ui := b.GetUiContext()
			if b.GetMedia() != nil || b.GetCapture() != nil || b.GetBackgroundResult() != nil ||
				ui.GetScreen() != "" || ui.GetRef() != "" || ui.GetSelection() != "" || ui.GetContent() != "" {
				return true
			}
		}
		if m.Role == model.RoleUser {
			break
		}
	}
	return false
}

func (p memoryPolicy) restrict() bool { return p.declined || p.external && !p.requested }

func (p memoryPolicy) filter(resp *model.Response) bool {
	before := len(resp.ToolCalls)
	resp.ToolCalls = slices.DeleteFunc(resp.ToolCalls, func(call *v1.ToolCall) bool {
		return call.GetCapability() == capname.MemorySaveCapability && (p.declined || p.quoted || call.GetSourceBinding() == nil)
	})
	if len(resp.ToolCalls) == before {
		return false
	}
	// 混合回复中无法证明哪段话对应被拒调用，保留其他工具，待真实结果返回后再报告。
	resp.Content, resp.Reasoning = nil, ""
	if len(resp.ToolCalls) == 0 {
		resp.Content = model.TextBlocks("未将外部材料写入长期记忆。")
		resp.FinishReason = "stop"
	}
	return true
}
