package stdloop

import (
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"

	"golang.org/x/text/unicode/norm"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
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
	// “不保存”也可以独立成句。限定句首和宾语，避免把“我不保存副本”或“不保存文件”当成记忆指令。
	negativeImperative = regexp.MustCompile(`^(?:(?:请|这次|本次|这轮|本轮|也|并|且|一律|都)\s*)*不(?:(?:保存|记住|记下)(?:.{0,24}(?:资料|信息|内容|记录|记忆|数据|偏好|对话|消息|隐私))?|(?:保存到|保存至|写入|存入|记到|记入)(?:你的|我的)?(?:长期)?记忆)(?:了|吧|哦)?$`)
)

type memoryPolicy struct {
	refuse, declined, external, requested, quoted bool
	hideSave                                      bool
}

// 只从本 Run 的直接输入识别保存请求。这里仅决定是否提议，外部材料仍须逐次审批。
func memoryIntent(step decisionstep.Step, req *model.Request) memoryPolicy {
	if req == nil || !slices.ContainsFunc(req.Tools, func(t model.ToolSpec) bool { return t.Name == capname.MemorySaveCapability }) {
		return memoryPolicy{}
	}
	p := memoryPolicy{external: externalMaterial(step, req)}
	for _, src := range sourceTexts(step) {
		p.inspect(src.Text)
	}
	// 仅初始输入决定整轮工具列表。中途插话仍能否决写入，但不改已发出的请求前缀。
	// 重答副本和已经压缩的原文只能延续拒绝，不能成为新的保存请求或绑定来源。
	if run := initialRequest(step); run != nil && (p.declined || run.GetRedoOf() != "" || step.CompactedRequest != nil) {
		var initial memoryPolicy
		for _, block := range run.GetInput() {
			initial.inspect(block.GetText().GetText())
		}
		p.hideSave = initial.declined
		p.declined = p.declined || initial.declined
	}
	return p
}

func initialRequest(step decisionstep.Step) *v1.RunRequested {
	if step.SourceRunID == "" {
		return nil
	}
	if step.CompactedRequest.GetRunId() == step.SourceRunID {
		return step.CompactedRequest
	}
	for _, e := range step.Request.GetNewFacts() {
		if run := e.GetRunRequested(); run.GetRunId() == step.SourceRunID && e.GetSeq() <= step.Request.GetFactsThrough() {
			return run
		}
	}
	return nil
}

func (p memoryPolicy) modelRequest(req *model.Request) *model.Request {
	if !p.hideSave {
		return req
	}
	// 工具声明由同一 Agent 的多次请求共享；保留原顺序，且仍在返回时拦截越界提议。
	filtered := *req
	filtered.Tools = slices.DeleteFunc(slices.Clone(req.Tools), func(t model.ToolSpec) bool { return t.Name == capname.MemorySaveCapability })
	return &filtered
}

func (p *memoryPolicy) inspect(input string) {
	original := norm.NFKC.String(input)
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
			if declineSave.MatchString(clause) || negativeImperative.MatchString(clause) {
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
		resp.Content = model.TextBlocks("未写入长期记忆。")
		resp.FinishReason = "stop"
	}
	return true
}

const memorySnapshotVersion = "stdloop.v2"

// 独立入口恢复时只收到增量事实，拒绝必须独立于可绑定来源保留（例如重答没有可绑定来源）。
type memoryCheckpoint struct {
	Sources  []decisionstep.SourceText `json:"sources,omitempty"`
	Declined bool                      `json:"declined,omitempty"`
	HideSave bool                      `json:"hide_save,omitempty"`
}

func restoreMemory(step *decisionstep.Step, req *v1.DecideRequest, checkpoint *v1.LoopStepRequest) (*memoryCheckpoint, error) {
	prior := &memoryCheckpoint{}
	// 原生执行后续的 NewFacts 从消费水位开始，检查点中的转录无法重建原始事件序号。
	if slices.ContainsFunc(req.GetCapabilities(), func(c *v1.CapabilitySummary) bool {
		return c.GetCapabilityId() == capname.MemorySaveCapability
	}) {
		step.SourceRunID = checkpoint.GetRunId()
		for _, f := range req.GetNewFacts() {
			if started := f.GetExecutionStarted(); step.SourceRunID == "" && started.GetExecId() == req.GetExecId() {
				step.SourceRunID = started.GetRunId()
			}
			if parent := f.GetSessionCreated().GetParent(); parent != nil {
				step.DelegatedInputID = "delegate_" + parent.GetCallId()
			}
		}
		if req.GetBizStateVersion() == memorySnapshotVersion {
			if err := json.Unmarshal(checkpoint.GetState(), &prior); err != nil || prior == nil || prior.HideSave && !prior.Declined {
				return nil, errors.New("invalid memory checkpoint")
			}
		} else if len(checkpoint.GetState()) > 0 {
			// v1 仅记录来源数组。
			if err := json.Unmarshal(checkpoint.GetState(), &prior.Sources); err != nil {
				return nil, errors.New("invalid legacy memory checkpoint")
			}
		}
		step.SourceTexts = prior.Sources
	}
	return prior, nil
}

func (p memoryPolicy) checkpoint(step decisionstep.Step, waiting bool) (string, []byte, error) {
	if step.SourceRunID == "" || !waiting {
		return snapshotVersion, nil, nil
	}
	state := memoryCheckpoint{Declined: p.declined, HideSave: p.hideSave}
	if !p.declined {
		state.Sources = sourceTexts(step)
	}
	raw, err := json.Marshal(state)
	return memorySnapshotVersion, raw, err
}
