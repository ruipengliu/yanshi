// Package stdloop 实现标准模型循环的用户态决策与上下文策略。
package stdloop

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/sdk/go/orchestrator"
)

type Loop struct {
	Model     model.Provider
	Summaries SummaryIO
	// Resolve 为远端入口提供受信的公开 Agent 配置和受管读取函数。
	Resolve func(context.Context, *v1.DecideRequest) (decisionstep.Step, error)
}

func (l Loop) PrepareExecution(ctx context.Context, step decisionstep.Step) (decisionstep.Plan, error) {
	if step.Resume != nil {
		if err := restoreLocalHistory(&step); err != nil {
			return decisionstep.Plan{}, err
		}
	}
	models := step.Request.GetAllowedModels()
	if len(models) == 0 || models[0] == "" {
		return decisionstep.Plan{}, errors.New("standard loop requires an allowed model")
	}
	req := &model.Request{Model: models[0], System: step.Instructions, Messages: transcript(step), Tools: step.Tools}
	decisionstep.HideSourceBindings(req.Messages)
	if step.Tools == nil {
		for _, cap := range step.Request.GetCapabilities() {
			req.Tools = append(req.Tools, model.ToolSpec{
				Name: cap.GetCapabilityId(), Description: cap.GetDescription(), InputSchema: cap.GetParamsSchemaJson(),
			})
		}
		slices.SortStableFunc(req.Tools, func(a, b model.ToolSpec) int { return strings.Compare(a.Name, b.Name) })
	}
	if step.ReadMedia != nil {
		inlineMedia(ctx, req.Messages, step.ReadMedia)
	}
	through, usePrefix := planCompaction(step, req)
	plan := decisionstep.Plan{Request: req, CompactThrough: through, UsePrefix: usePrefix}
	if through > 0 && step.Resume != nil {
		plan.History = step.Request.NewFacts
	}
	return plan, nil
}

func (l Loop) DecideExecution(ctx context.Context, step decisionstep.Step, plan decisionstep.Plan, onDelta func(model.Delta)) (*decisionstep.Result, error) {
	provider := l.provider(step)
	if provider == nil || plan.Request == nil || !slices.Contains(step.Request.GetAllowedModels(), plan.Request.Model) {
		return nil, errors.New("standard loop model is not configured or allowed")
	}
	policy := memoryIntent(step, plan.Request)
	if policy.refuse {
		return &decisionstep.Result{Response: &model.Response{Content: model.TextBlocks("证件或账户号码属于敏感个人信息，我不能保存，也不会在以后自动使用。请在办理业务时通过官方渠道直接填写。"), FinishReason: "stop"}, Proposal: newProposal(step.Request, false)}, nil
	}
	// 可能移除记忆调用时，先等完整决定，避免把未经证实的成功承诺推送给用户。
	stream := onDelta
	if policy.restrict() && onDelta != nil {
		stream = func(model.Delta) {}
	}
	response, err := provider.Generate(ctx, plan.Request, stream)
	if err != nil {
		return nil, err
	}
	if response == nil {
		return nil, errors.New("empty model response")
	}
	bindSourceWrites(step, response)
	if policy.restrict() && !policy.filter(response) && onDelta != nil {
		onDelta(model.Delta{Text: model.Text(response.Content), Reasoning: response.Reasoning})
	}
	return &decisionstep.Result{Response: response, Proposal: newProposal(step.Request, len(response.ToolCalls) != 0)}, nil
}

func (l Loop) provider(step decisionstep.Step) model.Provider {
	if step.Model != nil {
		return step.Model
	}
	return l.Model
}

func newProposal(req *v1.DecideRequest, more bool) *v1.Proposal {
	kind := v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE
	barrier := v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS
	if more {
		kind = v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS
	}
	return &v1.Proposal{
		ProposalId: fmt.Sprintf("standard_%x", sha256.Sum256(fmt.Appendf(nil, "%q:%d", req.GetExecId(), req.GetStateRev()))),
		ExecId:     req.GetExecId(), ExecEpoch: req.GetExecEpoch(), ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq: req.GetFactsThrough(), Barrier: barrier, Control: &v1.WaitOrDone{Kind: kind},
	}
}

const snapshotVersion = "stdloop.v1"
const localSnapshotVersion = "stdloop.local.v2"

// restoreLocalHistory 按原始事件序号合并工具轮次和输入。插话在配对结果之后呈现，
// 同轮交付正文已经在助手消息中，不再作为独立回复插入调用与结果之间。
func restoreLocalHistory(step *decisionstep.Step) error {
	view := proto.CloneOf(step.Request)
	through := step.Compaction.GetThroughSeq()
	paired := map[string]bool{}
	var restored []*v1.Event
	for _, req := range append(step.Prior, step.Resume) {
		checkpoint := new(v1.LoopStepRequest)
		if req.ExecId != step.RunID || proto.Unmarshal(req.ExactSnapshot, checkpoint) != nil {
			return errors.New("invalid local checkpoint")
		}
		switch req.BizStateVersion {
		case snapshotVersion:
			// 兼容旧快照内的完整前缀。
			restored = nil
			through = max(through, req.ConsumedSeq)
			step.Recall = nil
		case localSnapshotVersion:
			if len(checkpoint.Messages) != 1 {
				return errors.New("invalid local tool checkpoint")
			}
		default:
			return errors.New("unknown local checkpoint version")
		}
		facts, err := restoreToolFacts(checkpoint.Messages, checkpoint.StateVersion, req, true)
		if err != nil {
			return err
		}
		paired[checkpoint.StateVersion] = true
		for _, fact := range facts {
			if fact.Seq > step.Compaction.GetThroughSeq() {
				restored = append(restored, fact)
			}
		}
	}
	view.NewFacts = slices.DeleteFunc(view.NewFacts, func(e *v1.Event) bool {
		return e.Seq <= through || paired[e.GetOutputDelivered().GetProposalId()]
	})
	view.NewFacts = append(view.NewFacts, restored...)
	slices.SortStableFunc(view.NewFacts, func(a, b *v1.Event) int { return cmp.Compare(a.Seq, b.Seq) })
	step.Request = view
	return nil
}

// HandleDecide 提供独立入口。精确状态保留工具配对所需的转录，超出内联上限时停止提交。
func (l Loop) HandleDecide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	if l.Resolve == nil {
		return nil, errors.New("standard loop definitions are unavailable")
	}
	step, err := l.Resolve(ctx, req)
	if err != nil {
		return nil, err
	}
	if step.Request == nil {
		step.Request = req
	}
	checkpoint := &v1.LoopStepRequest{}
	if req.GetExactSnapshotArtifactRef() != "" {
		return nil, errors.New("standard loop snapshot reader is unavailable")
	}
	if len(req.GetExactSnapshot()) != 0 || req.GetBizStateVersion() != "" {
		if req.GetBizStateVersion() != snapshotVersion || proto.Unmarshal(req.GetExactSnapshot(), checkpoint) != nil {
			return nil, errors.New("invalid standard loop snapshot")
		}
	}
	if len(checkpoint.GetMessages()) != 0 {
		facts, err := restoreCheckpoint(checkpoint.GetMessages(), checkpoint.GetStateVersion(), req)
		if err != nil {
			return nil, err
		}
		view := proto.CloneOf(step.Request)
		view.NewFacts = slices.DeleteFunc(view.NewFacts, func(e *v1.Event) bool {
			return e.GetOutputDelivered().GetProposalId() == checkpoint.GetStateVersion()
		})
		view.NewFacts = append(facts, view.NewFacts...)
		slices.SortStableFunc(view.NewFacts, func(a, b *v1.Event) int { return cmp.Compare(a.GetSeq(), b.GetSeq()) })
		step.Request = view
	}
	if err := l.applyValidSummary(ctx, &step); err != nil {
		return nil, err
	}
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
		if err := json.Unmarshal(checkpoint.GetState(), &step.SourceTexts); err != nil {
			step.SourceTexts = nil
		}
	}
	plan, err := l.PrepareExecution(ctx, step)
	if err != nil {
		return nil, err
	}
	if plan.CompactThrough > 0 {
		return l.summarize(ctx, req, step, plan)
	}
	result, err := l.DecideExecution(ctx, step, plan, nil)
	if err != nil {
		return nil, err
	}
	messages := plan.Request.Messages
	if step.Compaction != nil {
		messages = messages[1:]
	}
	return wireProposal(req, messages, result, step.SourceRunID, sourceTexts(step), snapshotVersion)
}

// EncodeDecision 使本地决策与独立入口共享同一份输出绑定和序列化规则。
func (Loop) EncodeDecision(req *v1.DecideRequest, _ decisionstep.Plan, resp *model.Response) (*v1.Proposal, error) {
	// 本地用户输入已有不可变事件，精确快照只保存本次采纳的工具请求。
	version := snapshotVersion
	if len(resp.ToolCalls) > 0 {
		version = localSnapshotVersion
	}
	return wireProposal(req, nil, &decisionstep.Result{Response: resp, Proposal: newProposal(req, len(resp.ToolCalls) > 0)}, "", nil, version)
}

func wireProposal(req *v1.DecideRequest, messages []model.Message, result *decisionstep.Result, sourceRunID string, sources []decisionstep.SourceText, version string) (*v1.Proposal, error) {
	p := result.Proposal
	p.BizStateVersion = version
	if len(result.Response.Content) > 0 {
		body, err := outputJSON(result.Response.Content)
		if err != nil {
			return nil, err
		}
		intent := &v1.EffectIntent{IntentId: p.GetProposalId() + "_output", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ParamsJson: body}
		if err := orchestrator.BindIntent(intent, orchestrator.EffectTarget{
			Recipient: outputRecipient(req), Resource: req.GetSessionId(), Texts: []string{model.Text(result.Response.Content)},
		}); err != nil {
			return nil, err
		}
		p.Intents = append(p.Intents, intent)
	}
	allowed := make(map[string]string, len(req.GetCapabilities()))
	for _, cap := range req.GetCapabilities() {
		allowed[cap.GetCapabilityId()] = cap.GetCapabilityVersion()
	}
	if p.GetControl().GetKind() == v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE {
		return p, nil
	}
	checkpoint := &v1.LoopStepRequest{StateVersion: p.GetProposalId()}
	if sourceRunID != "" {
		checkpoint.RunId = sourceRunID
		if len(sources) != 0 {
			checkpoint.State, _ = json.Marshal(sources)
		}
	}
	for _, m := range messages {
		checkpoint.Messages = append(checkpoint.Messages, &v1.LoopMessage{
			Role: string(m.Role), Content: m.Content, ToolCalls: m.ToolCalls, ToolCallId: m.ToolCallID,
		})
	}
	assistant := &v1.LoopMessage{Role: string(model.RoleAssistant), Content: result.Response.Content}
	for i, call := range result.Response.ToolCalls {
		version := allowed[call.GetCapability()]
		if version == "" || !json.Valid([]byte(call.GetArgumentsJson())) {
			return nil, errors.New("model returned an invalid capability call")
		}
		id := fmt.Sprintf("%s_call_%d", p.GetProposalId(), i)
		intent := &v1.EffectIntent{
			IntentId: id, Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: call.GetCapability(),
			CapabilityVersion: version, ParamsJson: []byte(call.GetArgumentsJson()),
		}
		meta := req.GetOptionalMeta()
		if call.GetSourceBinding() != nil && meta["recipient."+call.GetCapability()] == "memory" {
			intent.SourceBinding = call.GetSourceBinding()
			intent.ModelParamsJson = intent.GetParamsJson()
			intent.ParamsJson = []byte(call.GetSourceBoundArgumentsJson())
		}
		if err := orchestrator.BindIntent(intent, orchestrator.EffectTarget{
			Recipient: meta["recipient."+call.GetCapability()], Resource: meta["resource."+call.GetCapability()],
			Texts: []string{string(intent.GetParamsJson())},
		}); err != nil {
			return nil, err
		}
		p.Intents = append(p.Intents, intent)
		p.Control.EffectIds = append(p.Control.EffectIds, id)
		assistant.ToolCalls = append(assistant.ToolCalls, &v1.ToolCall{CallId: id, Capability: call.GetCapability(), ArgumentsJson: call.GetArgumentsJson()})
	}
	checkpoint.Messages = append(checkpoint.Messages, assistant)
	marshal := proto.MarshalOptions{Deterministic: true}
	raw, err := marshal.Marshal(checkpoint)
	if err == nil && len(raw) > 64<<10 && checkpoint.GetRunId() != "" {
		checkpoint.State, checkpoint.RunId = nil, ""
		raw, err = marshal.Marshal(checkpoint)
	}
	// 本机编码结果由 Worker 在提交前转为受管引用，远端入口仍只允许内联。
	if err != nil || version != localSnapshotVersion && len(raw) > 64<<10 {
		return nil, errors.New("standard loop snapshot exceeds inline limit")
	}
	p.NewExactSnapshot = raw
	return p, nil
}

func outputRecipient(req *v1.DecideRequest) string {
	if recipient := req.GetOptionalMeta()["end_user"]; recipient != "" {
		return recipient
	}
	for _, fact := range req.GetNewFacts() {
		if created := fact.GetSessionCreated(); created != nil {
			return created.GetEndUser()
		}
	}
	return ""
}

func outputJSON(content []*v1.ContentBlock) ([]byte, error) {
	for _, block := range content {
		if block.GetText() == nil {
			return nil, errors.New("standard loop wire output must contain text blocks")
		}
	}
	return json.Marshal(struct {
		Text string `json:"text"`
	}{model.Text(content)})
}

// RestoreFacts 以持久效果证据补齐上一步的工具结果，再追加新事实。
func RestoreFacts(messages []*v1.LoopMessage, proposalID string, req *v1.DecideRequest) ([]*v1.Event, error) {
	previous, err := restoreCheckpoint(messages, proposalID, req)
	if err != nil {
		return nil, err
	}
	return append(previous, req.GetNewFacts()...), nil
}

func restoreCheckpoint(messages []*v1.LoopMessage, proposalID string, req *v1.DecideRequest) ([]*v1.Event, error) {
	return restoreToolFacts(messages, proposalID, req, false)
}

func restoreToolFacts(messages []*v1.LoopMessage, proposalID string, req *v1.DecideRequest, inline bool) ([]*v1.Event, error) {
	if len(messages) == 0 || proposalID == "" {
		return nil, errors.New("invalid model checkpoint")
	}
	// 提案提交时，ConsumedSeq 是检查点内旧转录的事实水位。摘要发布保留这个水位，
	// 因此可把旧转录作为一个区间处理，避免在无法再区分各消息来源的位置切割。
	var previous []*v1.Event
	for _, msg := range messages {
		event := &v1.Event{Seq: req.GetConsumedSeq()}
		switch model.Role(msg.GetRole()) {
		case model.RoleAssistant:
			event.Payload = &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{Content: msg.GetContent(), ToolCalls: msg.GetToolCalls()}}
		case model.RoleTool:
			event.Payload = &v1.Event_ToolResult{ToolResult: &v1.ToolResult{CallId: msg.GetToolCallId(), Content: msg.GetContent()}}
		case model.RoleUser:
			event.Payload = &v1.Event_Steered{Steered: &v1.Steered{Input: msg.GetContent()}}
		default:
			return nil, errors.New("unknown snapshot message role")
		}
		previous = append(previous, event)
	}
	// 内核在 ProposalAccepted 中按意图顺序给出正式效果 ID。
	fresh := req.GetNewFacts()
	last := previous[len(previous)-1]
	var waiting []string
	for _, fact := range fresh {
		if p := fact.GetProposalAccepted(); p.GetProposalId() == proposalID && p.GetExecId() == req.GetExecId() {
			last.Seq = fact.GetSeq()
			waiting = p.GetWaitEffectIds()
			break
		}
	}
	calls := last.GetAssistantMessage().GetToolCalls()
	if len(calls) == 0 || len(calls) != len(waiting) {
		return nil, errors.New("standard loop effect mapping is unavailable")
	}
	outcomes := make(map[string]*v1.Event)
	dispatched := make(map[string]bool)
	for _, fact := range fresh {
		switch event := fact.GetPayload().(type) {
		case *v1.Event_EffectDispatched:
			dispatched[event.EffectDispatched.GetEffectId()] = true
		case *v1.Event_EffectCancelRequested:
			id := event.EffectCancelRequested.GetEffectId()
			if !dispatched[id] && outcomes[id] == nil {
				outcomes[id] = &v1.Event{Seq: fact.GetSeq(), Payload: &v1.Event_EffectEvidenceRecorded{
					EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED},
				}}
			}
		case *v1.Event_EffectEvidenceRecorded:
			if e := event.EffectEvidenceRecorded; e.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED {
				outcomes[e.GetEffectId()] = fact
			}
		}
	}
	for i, id := range waiting {
		fact := outcomes[id]
		outcome := fact.GetEffectEvidenceRecorded()
		switch outcome.GetOutcomeKnowledge() {
		case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
		default:
			return nil, errors.New("standard loop effect result is unavailable")
		}
		content := model.TextBlocks(fmt.Sprintf("effect %s: %s", id, outcome.GetOutcomeKnowledge()))
		if ref := outcome.GetEvidenceRef(); ref != "" {
			content = append(content, model.TextBlocks(ref)...)
		}
		if inline && outcome.OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
			for _, view := range req.GetEffectResults() {
				if view.EffectId == id && view.EvidenceRef == outcome.EvidenceRef && view.EvidenceSha256 == outcome.EvidenceSha256 && view.InlineBody != nil && !view.InlineOmitted {
					content = view.InlineBody.Content
					break
				}
			}
		}
		previous = append(previous, &v1.Event{Seq: fact.GetSeq(), Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{
			CallId: calls[i].GetCallId(), Content: content,
			IsError: outcome.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}})
	}
	return previous, nil
}

func inlineMedia(ctx context.Context, messages []model.Message, read decisionstep.MediaReader) {
	for i, msg := range messages {
		if msg.Role != model.RoleUser {
			continue
		}
		var blocks []*v1.ContentBlock
		for _, b := range msg.Content {
			media := b.GetMedia()
			id, ok := strings.CutPrefix(media.GetUri(), "artifact://")
			mime := media.GetMimeType()
			if ok && id != "" && media.GetSize() <= 4<<20 &&
				(strings.HasPrefix(mime, "image/") || strings.HasPrefix(mime, "audio/")) {
				if data, err := read(ctx, id); err == nil {
					b = &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: &v1.Media{
						MimeType: mime, Name: media.GetName(), Size: media.GetSize(), Uri: media.GetUri(), Data: data,
					}}}
				}
			}
			blocks = append(blocks, b)
		}
		messages[i].Content = blocks
	}
}
