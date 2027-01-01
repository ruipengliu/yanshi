package core

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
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
	if IsScheduleInput(inputID) {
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
func PrependArtifactCopies(decision Decision, copies []*v1.ArtifactCopied) Decision {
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
func PlanSteerInput(active *Execution, inputID string, blocks []*v1.ContentBlock, copies []*v1.ArtifactCopied) Decision {
	in := &v1.InputAccepted{ExecId: active.ExecID, InputId: inputID, Input: blocks, Steered: true}
	return PrependArtifactCopies(Decision{
		Events: []*v1.Event{{Payload: &v1.Event_InputAccepted{InputAccepted: in}}},
		Wake:   true,
	}, copies)
}

// ExtractRedoInput 核对重答前置条件并深拷贝目标执行的原始输入块。
// 命中阻断条件时返回阻塞原因字符串供调用方包装为结构化冲突错误。
func ExtractRedoInput(st *State, expectedExecID string) (blocks []*v1.ContentBlock, blocker string) {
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

// CheckClientInput 在传输层解码事件级字段后拒绝平台保留的定时与重答标记。
func CheckClientInput(input []*v1.ContentBlock, mark *v1.ScheduleMark, redoOf ...string) error {
	for _, id := range redoOf {
		if id != "" {
			return fmt.Errorf("%w: redo_of is written by the platform", ErrInvalid)
		}
	}
	if mark != nil {
		return fmt.Errorf("%w: schedule mark is written by the platform", ErrInvalid)
	}
	_ = input
	return nil
}

// WithDevice 返回注明了用户所在设备的输入（返回新切片，不修改调用方输入）。
func WithDevice(input []*v1.ContentBlock, device string, override bool) []*v1.ContentBlock {
	out := slices.Clone(input)
	for i, b := range out {
		if c := b.GetContext(); c != nil {
			if c.GetSchemaUri() == DeviceContextSchemaURI && !override {
				return out
			}
			if c.GetSchemaUri() == DeviceContextSchemaURI {
				raw, _ := json.Marshal(struct {
					Device string `json:"device"`
				}{Device: device})
				out[i] = &v1.ContentBlock{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{
					SchemaUri: DeviceContextSchemaURI,
					MediaType: "application/json",
					Data:      raw,
				}}}
			}
			return out
		}
	}
	raw, _ := json.Marshal(struct {
		Device string `json:"device"`
	}{Device: device})
	return append([]*v1.ContentBlock{{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{
		SchemaUri: DeviceContextSchemaURI,
		MediaType: "application/json",
		Data:      raw,
	}}}}, out...)
}

// WakeOnEnding 报告结束执行的写入是否同时唤醒 Session：
// 委托派生的子 Session 需要其 Worker 把终态写回父效果；有定时则需重新计算停放时间。
func WakeOnEnding(st *State) bool {
	return st.Created.GetParent() != nil || len(st.OpenSchedules()) > 0
}

// PlanInterrupt 纯评估中断指定执行的状态转移。
// 若执行已终态且无未结效果则返回空决策；已处于 Interrupted 时仍返回 shouldCancel=true 以便幂等补撤效果。
func PlanInterrupt(st *State, execID, by string) (decision Decision, interrupted *v1.Event, shouldCancel bool, err error) {
	exec := st.Executions.Get(execID)
	if exec == nil {
		return Decision{}, nil, false, fmt.Errorf("%w: execution %s", ErrNotFound, execID)
	}
	if exec.Status.Terminal() && (exec.Status != ExecutionDone || len(exec.PendingEffectIDs(st)) == 0) {
		return Decision{}, nil, exec.Status == ExecutionInterrupted, nil
	}
	interrupted = &v1.Event{Payload: &v1.Event_ExecutionInterrupted{
		ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: execID, By: by},
	}}
	return Decision{Events: []*v1.Event{interrupted}, Wake: WakeOnEnding(st)}, interrupted, true, nil
}

// PlanClose 纯评估关闭 Session 的状态转移：中断全部未终态执行并追加 SessionClosed。
// 会话已关闭或空闲保留策略发现仍有活跃定时时返回空决策。
func PlanClose(st *State, by, reason string) (decision Decision, interrupted []*v1.Event) {
	if st.Closed != nil {
		return Decision{}, nil
	}
	// 在乐观并发决策中复查，避免 Janitor 读取后新建定时被误关。
	if by == "retention" && reason == "idle" {
		if _, active := st.NextScheduleDue(); active {
			return Decision{}, nil
		}
	}
	var events []*v1.Event
	for _, exec := range st.Executions.All {
		if !exec.Status.Terminal() {
			ev := &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: exec.ExecID, By: by}}}
			interrupted = append(interrupted, ev)
			events = append(events, ev)
		}
	}
	events = append(events, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: by, Reason: reason}}})
	return Decision{Events: events, Wake: WakeOnEnding(st)}, interrupted
}

// CreationReplaySpec 描述会话创建重放校验所需的纯字段子集。
type CreationReplaySpec struct {
	SessionID      string
	BusinessLine   string
	EndUser        string
	TargetID       string
	TargetVersion  string
	IdempotencyKey string
	HiddenFromList bool
	DeleteAt       time.Time
	Parent         *v1.ParentRef
}

// EvaluateCreationReplay 纯判定已有会话是否等价于本次创建重放。
func EvaluateCreationReplay(req CreationReplaySpec, existing *State) (string, bool, error) {
	created := existing.Created
	owned := created != nil && created.GetBusinessLine() == req.BusinessLine && created.GetEndUser() == req.EndUser
	if req.IdempotencyKey != "" {
		if owned && created.GetTarget().GetTargetId() == req.TargetID &&
			created.GetHiddenFromList() == req.HiddenFromList &&
			(req.TargetVersion == "" || created.GetTarget().GetVersion() == req.TargetVersion) {
			var deadline time.Time
			if at := created.GetDeleteAt(); at != nil {
				deadline = at.AsTime()
			}
			if sameCreateDeadline(deadline, req.DeleteAt) {
				return existing.SessionID, true, nil
			}
		}
		return "", false, ErrConflict
	}
	if owned && created.GetParent().GetEffectId() == req.Parent.GetEffectId() && created.GetParent().GetSessionId() == req.Parent.GetSessionId() {
		return req.SessionID, true, nil
	}
	return "", false, fmt.Errorf("%w: session %s already exists", ErrConflict, req.SessionID)
}

func sameCreateDeadline(a, b time.Time) bool {
	return a.IsZero() == b.IsZero() && a.Unix() == b.Unix()
}
