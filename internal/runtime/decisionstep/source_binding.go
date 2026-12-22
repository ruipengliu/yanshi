package decisionstep

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/jcs"
	"yanshi/internal/model"
)

const SourceRuleVersion uint32 = 1

type SourceText struct {
	EventSeq uint64
	Selector string
	Text     string
}

// DirectSourceText 用事实形状初筛候选。内核仍须回读事实，核对主体、消费水位与实时权限。
func DirectSourceText(e *v1.Event, runID, delegatedInput string) (texts []SourceText, inputID string) {
	if runID == "" || e.GetSeq() == 0 {
		return nil, ""
	}
	switch e.GetEnvelope().GetProvenance() {
	case v1.Provenance_PROVENANCE_USER_DIRECT, v1.Provenance_PROVENANCE_UNSPECIFIED:
	default:
		return nil, ""
	}
	var blocks []*v1.ContentBlock
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunRequested:
		r := p.RunRequested
		if r.GetRunId() != runID || r.GetFromCall() != "" || r.GetSchedule() != nil || r.GetRedoOf() != "" {
			return nil, ""
		}
		blocks, inputID = r.GetInput(), r.GetInputId()
	case *v1.Event_Steered:
		r := p.Steered
		if r.GetRunId() != runID || r.GetFromCall() != "" {
			return nil, ""
		}
		blocks, inputID = r.GetInput(), r.GetInputId()
	case *v1.Event_ToolResult:
		r := p.ToolResult
		if r.GetRunId() != runID || r.GetAttempt() != 0 || r.GetIsError() || r.GetFromCall() != "" ||
			r.GetCardAction() != nil || r.GetBackgrounded() != nil || r.GetAttested() {
			return nil, ""
		}
		for i, raw := range r.GetDirectAnswerText() {
			if strings.TrimSpace(raw) != "" {
				texts = append(texts, SourceText{e.GetSeq(), fmt.Sprintf("answer.text:%d", i), raw})
			}
		}
		inputID = r.GetInputId()
		if inputID == "" {
			inputID = r.GetCallId()
		}
		return texts, inputID
	}
	if (delegatedInput != "" && inputID == delegatedInput) || capname.IsScheduleInput(inputID) {
		return nil, ""
	}
	for i, b := range blocks {
		if b.GetBackgroundResult() != nil {
			return nil, ""
		}
		if raw := b.GetText().GetText(); strings.TrimSpace(raw) != "" {
			texts = append(texts, SourceText{e.GetSeq(), fmt.Sprintf("text:%d", i), raw})
		}
	}
	return texts, inputID
}

// HideSourceBindings 只清除调用元数据，保持转录的调用 ID、工具和原参。
func HideSourceBindings(messages []model.Message) {
	for i := range messages {
		calls := messages[i].ToolCalls
		copied := false
		for j, call := range calls {
			if call.GetSourceBinding() == nil && call.GetSourceBoundArgumentsJson() == "" {
				continue
			}
			if !copied {
				calls = slices.Clone(calls)
				copied = true
			}
			calls[j] = &v1.ToolCall{CallId: call.GetCallId(), Capability: call.GetCapability(), ArgumentsJson: call.GetArgumentsJson()}
		}
		messages[i].ToolCalls = calls
	}
}

type SourceWriteParams struct {
	Category string `json:"category"`
	Content  string `json:"content"`
}

// ParseSourceWriteParams 只接受首版能绑定的新写入，拒绝重复键和语义未知的参数。
func ParseSourceWriteParams(raw []byte) (SourceWriteParams, bool) {
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return SourceWriteParams{}, false
	}
	var fields map[string]string
	if json.Unmarshal(canonical, &fields) != nil || len(fields) != 2 {
		return SourceWriteParams{}, false
	}
	p := SourceWriteParams{Category: fields["category"], Content: fields["content"]}
	return p, p.Category != "" && strings.TrimSpace(p.Content) != ""
}
