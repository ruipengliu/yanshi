package transition

import (
	"fmt"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 输入与结构化上下文硬上限。
const (
	MaxInputIDLen                 = 128
	MaxStructuredContextSchemaURI = 256
	MaxStructuredContextMediaType = 128
	MaxStructuredContextBytes     = 16384
)

// ValidateInputID 校验客户端提交的幂等输入键边界；空键沿用无去重语义。
func ValidateInputID(inputID string) error {
	if capname.IsScheduleInput(inputID) {
		return fmt.Errorf("%w: schedule input_id is reserved for the platform", ErrInvalid)
	}
	if len(inputID) > MaxInputIDLen {
		return fmt.Errorf("%w: input_id exceeds %d bytes", ErrInvalid, MaxInputIDLen)
	}
	return nil
}

// ValidateStructuredContext 要求每条输入至多包含一个结构化上下文、字段不超过上限，且不能脱离用户输入单独提交。
func ValidateStructuredContext(input []*v1.ContentBlock) error {
	n := 0
	for _, b := range input {
		c := b.GetContext()
		if c == nil {
			continue
		}
		n++
		if utf8.RuneCountInString(c.GetSchemaUri()) > MaxStructuredContextSchemaURI {
			return fmt.Errorf("%w: context.schema_uri exceeds %d characters", ErrInvalid, MaxStructuredContextSchemaURI)
		}
		if utf8.RuneCountInString(c.GetMediaType()) > MaxStructuredContextMediaType {
			return fmt.Errorf("%w: context.media_type exceeds %d characters", ErrInvalid, MaxStructuredContextMediaType)
		}
		if len(c.GetData()) > MaxStructuredContextBytes {
			return fmt.Errorf("%w: context.data exceeds %d bytes", ErrInvalid, MaxStructuredContextBytes)
		}
	}
	switch {
	case n > 1:
		return fmt.Errorf("%w: at most one structured context per input", ErrInvalid)
	case n == 1 && len(input) == 1:
		return fmt.Errorf("%w: structured context must accompany the user's input", ErrInvalid)
	}
	return nil
}

// PrependArtifactCopies 将委托派发时复制到子会话的工件事件前置到输入决策批次之前。
func PrependArtifactCopies(decision session.Decision, copies []*v1.ArtifactCopied) session.Decision {
	if len(copies) == 0 {
		return decision
	}
	events := make([]*v1.Event, 0, len(copies)+len(decision.Events))
	for _, c := range copies {
		events = append(events, &v1.Event{Payload: &v1.Event_ArtifactCopied{ArtifactCopied: c}})
	}
	decision.Events = append(events, decision.Events...)
	return decision
}

// PlanSteerInput 构造向活跃执行插话的输入决策。
func PlanSteerInput(active *session.Execution, inputID string, blocks []*v1.ContentBlock, copies []*v1.ArtifactCopied) session.Decision {
	in := &v1.InputAccepted{ExecId: active.ExecID, InputId: inputID, Input: blocks, Steered: true}
	return PrependArtifactCopies(session.Decision{
		Events: []*v1.Event{{Payload: &v1.Event_InputAccepted{InputAccepted: in}}},
		Wake:   true,
	}, copies)
}

// ExtractRedoInput 核对重答前置条件并深拷贝目标执行的原始输入块。
// 命中阻断条件时返回阻塞原因字符串供调用方包装为结构化冲突错误。
func ExtractRedoInput(st *session.State, expectedExecID string) (blocks []*v1.ContentBlock, blocker string) {
	if reason := st.RedoBlocker(expectedExecID); reason != "" {
		return nil, reason
	}
	var original []*v1.ContentBlock
	for _, e := range st.ContextFacts {
		if in := e.GetInputAccepted(); in != nil && in.GetExecId() == expectedExecID && !in.GetSteered() {
			original = in.GetInput()
			break
		}
	}
	out := make([]*v1.ContentBlock, len(original))
	for i, b := range original {
		if b != nil {
			out[i] = proto.CloneOf(b)
		}
	}
	return out, ""
}
