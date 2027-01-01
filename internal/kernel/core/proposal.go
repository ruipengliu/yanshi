package core

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ValidateExecutionForProposal 纯校验会话与执行状态是否满足提交提案的前置条件：
// 会话未关闭、执行活跃、exec_epoch 与 expected_state_rev 匹配、来源执行未失效、
// consumed_seq 在 [exec.ConsumedSeq, st.Seq] 范围内，且处于等待态时已满足恢复条件。
func ValidateExecutionForProposal(st *State, p *v1.Proposal, now time.Time) (*Execution, error) {
	if st == nil || p == nil {
		return nil, ErrConflict
	}
	exec := st.Executions.Get(p.GetExecId())
	if st.Closed != nil || exec == nil || !exec.Active || exec.ExecEpoch != p.GetExecEpoch() ||
		!ExecutionSourceRunOpen(st, exec) ||
		exec.StateRev != p.GetExpectedStateRev() || exec.StateRev == math.MaxUint64 ||
		p.GetConsumedSeq() < exec.ConsumedSeq || p.GetConsumedSeq() > st.Seq {
		return nil, ErrConflict
	}
	if exec.Status == ExecutionWaiting {
		if ready, _ := exec.ReadyToResume(st, now); !ready {
			return nil, ErrConflict
		}
	}
	return exec, nil
}

// ExecutionSourceRunOpen 报告发起本次执行的来源链是否仍有效（未被重答撤销）。
func ExecutionSourceRunOpen(st *State, exec *Execution) bool {
	if st == nil || exec == nil {
		return false
	}
	if st.SupersededExecs[exec.ExecID] {
		return false
	}
	if exec.ParentExecID != "" && st.SupersededExecs[exec.ParentExecID] {
		return false
	}
	return true
}

// ProposalDigest 计算规范化后的提案摘要（对各 intent.params_json 先做 RFC 8785 JCS 规范化），
// 并拒绝重复的 intent_id。
func ProposalDigest(p *v1.Proposal) (string, error) {
	normalized := proto.CloneOf(p)
	seen := make(map[string]bool, len(normalized.GetIntents()))
	for _, intent := range normalized.GetIntents() {
		id := intent.GetIntentId()
		if seen[id] {
			return "", fmt.Errorf("%w: duplicate intent_id", ErrInvalid)
		}
		seen[id] = true
		if len(intent.GetParamsJson()) > 0 {
			canonical, err := jcs.Canonicalize(intent.GetParamsJson())
			if err != nil {
				return "", err
			}
			intent.ParamsJson = canonical
		}
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(normalized)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// BarrierNeed 描述当前提案在 CommitBarrier 下对未消费事实的敏感程度。
type BarrierNeed struct {
	AllFacts     bool
	ControlFacts bool
}

// NeedsBarrierFacts 返回提案在给定状态上是否需要读取 (consumed_seq, st.Seq] 区间事件。
func NeedsBarrierFacts(st *State, p *v1.Proposal) BarrierNeed {
	if st == nil || p == nil || p.GetConsumedSeq() == st.Seq {
		return BarrierNeed{}
	}
	barrier := p.GetBarrier()
	allFacts := barrier == v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS ||
		p.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE
	controlFacts := barrier == v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS || len(p.GetIntents()) != 0
	return BarrierNeed{AllFacts: allFacts, ControlFacts: controlFacts}
}

// EvaluateBarrier 基于已读取并投影过的未消费事实切片纯评估提交屏障。
// 通过时返回 nil；触发冲突时返回携带过滤后事实与 SupersededFactRange 的 CONFLICT 响应。
func EvaluateBarrier(st *State, exec *Execution, p *v1.Proposal, unconsumed []*v1.Event) *v1.SubmitProposalResponse {
	need := NeedsBarrierFacts(st, p)
	if !need.AllFacts && !need.ControlFacts {
		return nil
	}
	if !need.AllFacts && !slices.ContainsFunc(unconsumed, IsControlFact) {
		return nil
	}
	visible, hidden := FilterSupersededFacts(st, unconsumed)
	return &v1.SubmitProposalResponse{
		Status:          v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT,
		RejectionCode:   "unconsumed_facts",
		FactsThrough:    st.Seq,
		StateRev:        exec.StateRev,
		NewFacts:        visible,
		SupersededFacts: hidden,
	}
}

// IsControlFact 判定一条事实是否属于控制面事件（会阻断 NO_UNCONSUMED_CONTROL_FACTS 屏障）。
func IsControlFact(e *v1.Event) bool {
	switch e.GetPayload().(type) {
	case *v1.Event_InputAccepted, *v1.Event_ExecutionInterrupted, *v1.Event_SessionClosed,
		*v1.Event_EffectCancelRequested, *v1.Event_InteractionResponded, *v1.Event_ApprovalDecided,
		*v1.Event_TargetSwitched, *v1.Event_ScheduleCancelled:
		return true
	default:
		return false
	}
}

// CloneFact 深拷贝执行可见事实并剥离 ProposalAccepted 的精确恢复快照，避免大快照在热路径反复复制。
func CloneFact(e *v1.Event) *v1.Event {
	p := e.GetProposalAccepted()
	if p == nil {
		return proto.CloneOf(e)
	}
	fact := &v1.Event{
		Id: e.Id, SessionId: e.SessionId, Seq: e.Seq,
		Time: proto.CloneOf(e.Time), Envelope: proto.CloneOf(e.Envelope),
	}
	fact.ProtoReflect().SetUnknown(slices.Clone(e.ProtoReflect().GetUnknown()))
	out := &v1.ProposalAccepted{
		ExecId: p.ExecId, ProposalId: p.ProposalId, ExecEpoch: p.ExecEpoch, StateRev: p.StateRev, ConsumedSeq: p.ConsumedSeq,
		EffectIds: slices.Clone(p.EffectIds), ProposalSha256: p.ProposalSha256, ControlKind: p.ControlKind,
		WaitEffectIds: slices.Clone(p.WaitEffectIds), ResumeAt: proto.CloneOf(p.ResumeAt), FailureCode: p.FailureCode,
	}
	out.ProtoReflect().SetUnknown(slices.Clone(p.ProtoReflect().GetUnknown()))
	fact.Payload = &v1.Event_ProposalAccepted{ProposalAccepted: out}
	return fact
}

// ProjectFact 返回供外部决策器消费的事实投影（剥离内核私有披露约束）。
func ProjectFact(e *v1.Event) *v1.Event {
	fact := CloneFact(e)
	if envelope := fact.GetEnvelope(); envelope != nil {
		envelope.Mandatory = slices.DeleteFunc(envelope.Mandatory, func(c *v1.MandatoryConstraint) bool {
			return c.GetKind() == EffectDisclosuresConstraint || c.GetKind() == InheritedDisclosureConstraint
		})
	}
	return fact
}

// FilterSupersededFacts 从已复制的事实切片中隐藏被重答覆盖的旧执行事件，并合并为连续区间。
func FilterSupersededFacts(st *State, facts []*v1.Event) ([]*v1.Event, []*v1.SupersededFactRange) {
	if len(st.SupersededExecs) == 0 {
		return facts, nil
	}
	var hidden []*v1.SupersededFactRange
	visible := slices.DeleteFunc(facts, func(e *v1.Event) bool {
		if !st.EventSuperseded(e) {
			return false
		}
		if n := len(hidden); n != 0 && hidden[n-1].ThroughSeq == e.Seq-1 {
			hidden[n-1].ThroughSeq = e.Seq
		} else {
			hidden = append(hidden, &v1.SupersededFactRange{FromSeq: e.Seq, ThroughSeq: e.Seq})
		}
		return true
	})
	return visible, hidden
}

// ApplyProposalControl 校验提案控制指令并将结果写入 ProposalAccepted。
func ApplyProposalControl(accepted *v1.ProposalAccepted, control *v1.WaitOrDone, mapping map[string]string, existing EffectIndex) error {
	switch control.GetKind() {
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE:
		accepted.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS:
		accepted.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
		ids := control.GetEffectIds()
		explicit := len(ids) != 0
		if !explicit {
			ids = accepted.GetEffectIds()
		}
		if len(ids) == 0 {
			return fmt.Errorf("%w: wait requires effects", ErrInvalid)
		}
		newEffects := make(map[string]bool, len(accepted.GetEffectIds()))
		for _, eff := range accepted.GetEffectIds() {
			newEffects[eff] = true
		}
		seen := make(map[string]bool, len(ids))
		for _, id := range ids {
			if mapped, ok := mapping[id]; ok && explicit {
				id = mapped
			}
			if _, ok := existing.Lookup(id); id == "" || (!ok && !newEffects[id]) {
				return fmt.Errorf("%w: invalid wait effect %q", ErrInvalid, id)
			}
			if !seen[id] {
				seen[id] = true
				accepted.WaitEffectIds = append(accepted.WaitEffectIds, id)
			}
		}
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER:
		at := control.GetResumeAt()
		if at.CheckValid() != nil || at.AsTime().IsZero() {
			return fmt.Errorf("%w: wait requires valid resume_at", ErrInvalid)
		}
		accepted.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER
		accepted.ResumeAt = at
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
		accepted.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
		accepted.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL
		accepted.FailureCode = control.GetFailureCode()
	default:
		return fmt.Errorf("%w: unknown proposal control", ErrInvalid)
	}
	return nil
}

// ProposalDecision 将提案接受、强制披露约束和审批请求组成同一次提交。
// 只有待派发效果、连续执行或定时等待需要立即唤醒工作队列。
func ProposalDecision(st *State, exec *Execution, accepted *v1.ProposalAccepted, disclosures []byte, approvals []*v1.Event) Decision {
	event := &v1.Event{
		Envelope: ExecutionEnvelope(st, exec),
		Payload:  &v1.Event_ProposalAccepted{ProposalAccepted: accepted},
	}
	if len(disclosures) != 0 {
		event.Envelope.Mandatory = append(event.Envelope.Mandatory, &v1.MandatoryConstraint{
			Kind: EffectDisclosuresConstraint, Version: 1, Value: disclosures,
		})
	}
	kind := accepted.GetControlKind()
	wake := len(accepted.GetEffectIds()) > 0 ||
		kind == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE ||
		kind == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER
	return Decision{Events: append([]*v1.Event{event}, approvals...), Wake: wake}
}

// BarrierTracker 记录单个执行在当前 state_rev 上因 unconsumed_facts 冲突触发的屏障重试状态。
// 作为纯值结构体，供 Worker 零 IO 推进与测试直接校验。
type BarrierTracker struct {
	ExecID   string
	StateRev uint64
	Retries  int
}

// ShouldDebounce 判断当前步骤在重新构建 DecideRequest 之前是否需要等待防抖窗口。
func (b BarrierTracker) ShouldDebounce(execID string, stateRev uint64, debounce time.Duration) bool {
	return b.ExecID == execID && b.StateRev == stateRev && b.Retries > 0 && debounce > 0
}

// RecordConflict 记录一次 unconsumed_facts 屏障冲突并返回更新后的追踪状态与是否允许继续重试。
func (b BarrierTracker) RecordConflict(execID string, stateRev uint64, maxRetries int) (next BarrierTracker, retry bool) {
	if b.ExecID != execID || b.StateRev != stateRev {
		b = BarrierTracker{ExecID: execID, StateRev: stateRev}
	}
	b.Retries++
	return b, b.Retries <= maxRetries
}

// BarrierExhaustionInput 是规划屏障重试耗尽转移所需的纯只读输入。
type BarrierExhaustionInput struct {
	State            *State
	Exec             *Execution
	ExpectedStateRev uint64
	TrailingEvents   []*v1.Event
	NextExecID       string
}

// PlanBarrierExhaustion 生成屏障重试耗尽时应原子提交的系统事件批：
// 失败当前执行（barrier_exhausted）、记录 OutputBlocked，并在存在待处理 steer 输入时
// 为新执行重排 InputAccepted。当状态已推进（StateRev 不匹配）时返回 (nil, false)。
func PlanBarrierExhaustion(in BarrierExhaustionInput) ([]*v1.Event, bool) {
	if in.State == nil || in.Exec == nil || in.Exec.StateRev != in.ExpectedStateRev {
		return nil, false
	}
	var pendingBlocks []*v1.ContentBlock
	for _, e := range in.TrailingEvents {
		if e.GetSeq() > in.State.Seq {
			break
		}
		if acc := e.GetInputAccepted(); acc != nil && acc.GetSteered() && acc.GetExecId() == in.Exec.ExecID {
			pendingBlocks = append(pendingBlocks, acc.GetInput()...)
		}
	}
	env := ExecutionEnvelope(in.State, in.Exec)
	events := []*v1.Event{
		{
			Envelope: env,
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId:      in.Exec.ExecID,
				ExecEpoch:   in.Exec.ExecEpoch,
				ProposalId:  "sys:barrier_exhausted:" + in.Exec.ExecID + ":" + strconv.FormatUint(in.Exec.StateRev, 10),
				StateRev:    in.Exec.StateRev + 1,
				ConsumedSeq: in.Exec.ConsumedSeq,
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
				FailureCode: "barrier_exhausted",
			}},
		},
		{
			Envelope: env,
			Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
				ExecId:    in.Exec.ExecID,
				ExecEpoch: in.Exec.ExecEpoch,
				Reason:    "barrier_exhausted",
			}},
		},
	}
	if len(pendingBlocks) > 0 {
		events = append(events, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: in.NextExecID,
				Input:  pendingBlocks,
			}},
		})
	}
	return events, true
}

// PostCommitAction 描述提案提交同步后的下一步确定性动作分类。
type PostCommitAction uint8

const (
	PostCommitNone PostCommitAction = iota
	PostCommitDispatchWaiting
	PostCommitDispatchOrParkDone
	PostCommitFailUnhandledEffects
)

// ClassifyPostCommit 根据最新执行投影判断提交提案后应派发效果、挂起还是收尾失败。
func ClassifyPostCommit(st *State, execID string, hasWaitingDispatchWork bool) PostCommitAction {
	if st == nil {
		return PostCommitNone
	}
	updated := st.Executions.Get(execID)
	if updated == nil {
		return PostCommitNone
	}
	if updated.Status == ExecutionWaiting && hasWaitingDispatchWork {
		return PostCommitDispatchWaiting
	}
	if updated.Status == ExecutionDone {
		if len(updated.PendingEffectIDs(st)) > 0 {
			return PostCommitDispatchOrParkDone
		}
		if len(updated.UnhandledFailedEffects(st)) > 0 {
			return PostCommitFailUnhandledEffects
		}
	}
	return PostCommitNone
}

// EarliestPendingApprovalDeadline 返回执行名下所有未决审批的最早截止时间（不晚于 until）。
func EarliestPendingApprovalDeadline(st *State, exec *Execution, until time.Time) time.Time {
	if st == nil || exec == nil {
		return until
	}
	for _, id := range exec.PendingEffectIDs(st) {
		tr := st.EffectStates.Get(id)
		if a := tr.Approval; a != nil && tr.Decision == nil && a.Deadline.AsTime().Before(until) {
			until = a.Deadline.AsTime()
		}
	}
	return until
}
