package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type SubmitResult struct {
	// Duplicate 为 true 表示同一 InputID 的输入此前已生效：本次没有写入，其余字段是首次的结果。
	Duplicate bool
	ExecID    string
	// Steered 为 true 表示输入并入了进行中的执行，而非开启新执行。
	Steered bool
	// CallToolRejection 非默认值表示已记录通话工具的终态拒绝。
	CallToolRejection v2.StreamToolDisposition
}

// MaxInputIDLen 是客户端输入 ID 的长度上限。
const MaxInputIDLen = 128

// Submit 提交用户输入：有活跃 Run 时作为 Steer，否则开启新 Run。
func (s *Service) Submit(ctx context.Context, sessionID string, input []*v2.ContentBlock) (*SubmitResult, error) {
	return s.SubmitWithID(ctx, sessionID, "", input)
}

// SubmitWithID 与 Submit 相同，但带客户端生成的输入 ID：结果未知（连接断开）时以同一 ID 重新提交是安全的，
// 已生效的输入返回首次的结果（Duplicate），不会重复写入。
func (s *Service) SubmitWithID(ctx context.Context, sessionID, inputID string, input []*v2.ContentBlock) (*SubmitResult, error) {
	return s.submitInput(ctx, sessionID, submittedInput{inputID: inputID, blocks: input})
}

// SubmitDelegated 提交委托给子 Session 的任务：语义同 SubmitWithID，但不经 Submit
// 准入——子 Run 是进行中的父 Run 的一部分，不是新的交互请求。配额照常检查。copies 是派发时复制进子 Session 的
// 工件，与输入同批写入；输入中引用它们的媒体块照常按本 Session 的工件校验。
func (s *Service) SubmitDelegated(ctx context.Context, sessionID, inputID string, input []*v2.ContentBlock, copies []*v2.ArtifactCopied) (*SubmitResult, error) {
	return s.submitInput(ctx, sessionID, submittedInput{inputID: inputID, blocks: input, delegated: true, copies: copies})
}

// SubmitFromCall 提交 Call 中语音模型派生的任务：语义同 SubmitWithID，
// 输入带上 from_call，Run 据此把结果写成适合朗读的形式。Call 已不在进行中时返回 ErrConflict。
func (s *Service) SubmitFromCall(ctx context.Context, sessionID, callID, inputID string, input []*v2.ContentBlock) (*SubmitResult, error) {
	if callID == "" {
		return nil, fmt.Errorf("%w: call id is required", ErrInvalid)
	}
	return s.submitInput(ctx, sessionID, submittedInput{inputID: inputID, blocks: input, fromCall: callID})
}

type submittedInput struct {
	inputID   string
	blocks    []*v2.ContentBlock
	delegated bool
	copies    []*v2.ArtifactCopied
	fromCall  string
	callFact  *v2.Event
}

func (in *submittedInput) relayed() bool {
	return in.fromCall != "" || in.delegated
}

// preparedInput 固定本次审核的输入与通话实例。冲突只重算决策，不把审核结果移给其他输入。
type preparedInput struct {
	submittedInput
	checkedThrough uint64
	callStartedID  string
}

func (s *Service) submitInput(ctx context.Context, sessionID string, in submittedInput) (*SubmitResult, error) {
	span := s.Tracer.Start(tracing.ExecSubmit, tracing.Session(sessionID))
	if len(in.blocks) == 0 {
		return nil, fmt.Errorf("%w: empty input", ErrInvalid)
	}
	if err := checkInputID(in.inputID); err != nil {
		return nil, err
	}
	if err := rejectPlatformOnly(in.blocks); err != nil {
		return nil, err
	}
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if span != nil && in.delegated {
		span.Set(tracing.LinkRun(st.Created.GetParent().GetExecId()))
	}
	p := preparedInput{submittedInput: in}
	if prior, err := s.prepareInput(ctx, st, &p); prior != nil || err != nil {
		return prior, err
	}
	var result *SubmitResult
	var prev time.Time
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		decision, res, err := s.decideInput(ctx, st, &p)
		result, prev = res, st.Executions.LastRequestedAt()
		return decision, err
	})
	return s.finishSubmit(ctx, st, prev, result, err, span)
}

func (s *Service) prepareInput(ctx context.Context, st *session.State, p *preparedInput) (*SubmitResult, error) {
	// 在审核和准入前取回首次回执，重试沿用已经确定的结果。
	if p.callFact != nil {
		if res, err := s.checkCallTool(ctx, st, p.callFact); res != nil || err != nil {
			return res, err
		}
		p.fromCall = st.ActiveCall.ID
	} else if p.fromCall != "" && st.ActiveCall != nil && st.ActiveCall.ID == p.fromCall {
		// 冲突重算沿用本次读取绑定的实例，不能跨到复用同一 Call ID 的新通话。
		p.callStartedID = st.ActiveCall.StartedEventID()
	}
	prior, err := s.submitReceipt(ctx, st, p)
	if prior != nil || err != nil {
		return prior, gone(st.SessionID, err)
	}
	if p.fromCall != "" && p.callFact == nil && p.callStartedID == "" {
		return nil, fmt.Errorf("%w: call %s is not active", ErrConflict, p.fromCall)
	}
	p.checkedThrough = st.Seq
	if err := checkUIContext(p.blocks); err != nil {
		return nil, err
	}
	if p.blocks, err = s.normalizeMedia(ctx, st.SessionID, p.blocks); err != nil {
		return nil, err
	}
	if s.RecentDevice != nil && p.fromCall == "" {
		if d := s.RecentDevice(ctx, st.Created.GetBusinessLine(), st.Created.GetEndUser()); d != "" {
			p.blocks = WithDevice(p.blocks, d, false)
		}
	}
	return nil, s.moderateInput(ctx, st, p.blocks)
}

func (s *Service) decideInput(ctx context.Context, st *session.State, p *preparedInput) (session.Decision, *SubmitResult, error) {
	if p.callFact != nil {
		if prior, err := s.checkCallTool(ctx, st, p.callFact); prior != nil || err != nil {
			return session.Decision{}, prior, err
		}
	}
	prior, err := s.submitReceipt(ctx, st, p)
	if prior != nil || err != nil {
		return session.Decision{}, prior, err
	}
	if st.Closed != nil {
		return session.Decision{}, nil, fmt.Errorf("%w: session %s is closed", ErrConflict, st.SessionID)
	}
	if p.fromCall != "" && (st.ActiveCall == nil || st.ActiveCall.ID != p.fromCall) {
		return session.Decision{}, nil, fmt.Errorf("%w: call %s is not active", ErrConflict, p.fromCall)
	}
	decision := session.Decision{Wake: true}
	res := &SubmitResult{}
	if active := st.Active(); active != nil {
		in := &v2.InputAccepted{ExecId: active.ExecID, InputId: p.inputID, Input: p.blocks, Steered: true, FromCall: p.fromCall}
		decision.Events = []*v2.Event{{Payload: &v2.Event_InputAccepted{InputAccepted: in}}}
		res.ExecID, res.Steered = active.ExecID, true
	} else {
		req := &v2.InputAccepted{Input: p.blocks, InputId: p.inputID, FromCall: p.fromCall}
		decision, err = s.newExecutionInput(ctx, st, req, !p.delegated)
		if err != nil {
			return session.Decision{}, nil, err
		}
		res.ExecID = req.GetExecId()
	}
	if len(p.copies) > 0 {
		events := make([]*v2.Event, 0, len(p.copies)+len(decision.Events))
		for _, c := range p.copies {
			events = append(events, &v2.Event{Payload: &v2.Event_ArtifactCopied{ArtifactCopied: c}})
		}
		decision.Events = append(events, decision.Events...)
	}
	if p.callFact != nil || s.Policy != nil && s.Policy.Revocations != nil {
		from := v2.Provenance_PROVENANCE_USER_DIRECT
		if p.relayed() {
			from = v2.Provenance_PROVENANCE_MODEL_RELAY
		}
		for _, e := range decision.Events {
			if e.GetInputAccepted() != nil {
				e.Envelope = &v2.EventEnvelope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
					Provenance: from, ArtifactRefs: session.ArtifactRefs(p.blocks), CausalEventId: p.callFact.GetId()}
			}
		}
	}

	// 仅新接受的输入与唤醒同批提交，重放返回零事件。
	return decision, res, nil
}

// finishSubmit 共用写入后的 touch；丢响应重试只返回首次结果，不重复更新索引。
func (s *Service) finishSubmit(ctx context.Context, st *session.State, prev time.Time, res *SubmitResult, err error, span *tracing.Span) (*SubmitResult, error) {
	sessionID, endUser := st.SessionID, st.Created.GetEndUser()
	if errors.Is(err, workqueue.ErrFull) && !errors.Is(err, session.ErrGone) {
		return nil, overloaded(st.Created.GetBusinessLine(), s.Store.Clock.Now(), time.Second)
	}
	if err != nil {
		return nil, gone(sessionID, err)
	}
	if res.Duplicate {
		return res, nil
	}
	// 此时提交及唤醒已生效，索引更新有独立的失败路径。
	span.Set(tracing.Exec(res.ExecID))
	span.End(tracing.OK)
	// 按 TouchEvery 分段：输入与上一个执行落在不同段时更新。
	if err := s.touch(ctx, endUser, sessionID, prev); err != nil {
		return res, err
	}
	return res, nil
}

// submitReceipt 按接受输入的独立键返回首次回执。
func (s *Service) submitReceipt(ctx context.Context, st *session.State, p *preparedInput) (*SubmitResult, error) {
	callEnded := p.callStartedID != "" && (st.ActiveCall == nil || st.ActiveCall.StartedEventID() != p.callStartedID)
	if p.callFact != nil {
		return nil, nil
	}
	if p.fromCall != "" {
		res, err := s.callInputReceipt(ctx, st, p.fromCall, p.inputID, p.callStartedID)
		if callEnded && res == nil && err == nil {
			err = fmt.Errorf("%w: call %s is not active", ErrConflict, p.fromCall)
		}
		return res, err
	}

	// 普通输入的接受索引是固定前缀的投影。第一次决策沿用审核前的未命中；
	// 并发追加会使提交冲突，SyncAfterConflict 推进水位后必须重查。
	if p.checkedThrough != 0 && p.checkedThrough == st.Seq {
		return nil, nil
	}
	return s.duplicateInput(ctx, st, p.inputID)
}

func (s *Service) duplicateInput(ctx context.Context, st *session.State, inputID string) (*SubmitResult, error) {
	if inputID == "" {
		return nil, nil
	}
	hits, err := s.inputAcceptances(ctx, st, inputID)
	if err != nil {
		return nil, err
	}
	if len(hits) == 0 {
		return nil, nil
	}
	if err := s.checkExecutionDeletion(ctx, st.SessionID); err != nil {
		return nil, err
	}
	switch len(hits) {
	case 1:
		hit := hits[0]
		return &SubmitResult{Duplicate: true, ExecID: hit.ExecID, Steered: hit.Kind != "requested"}, nil
	default:
		return nil, inputAcceptedMoreThanOnce()
	}
}
