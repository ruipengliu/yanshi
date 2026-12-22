package service

import (
	"context"
	"fmt"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/interaction"
	"yanshi/internal/session"
	"yanshi/internal/tracing"
)

type SubmitResult struct {
	// Duplicate 为 true 表示同一 InputID 的输入此前已生效：本次没有写入，其余字段是首次的结果。
	Duplicate bool
	RunID     string
	// Steered 为 true 表示输入并入了进行中的 Run，而非开启新 Run。
	Steered bool
	// Answered 非空表示输入作为对该 ask_user 提问的回答（ADR-0025）：Run 正在等用户回答时，
	// 用户直接打字就是在回答，而不是插话。
	Answered string
	// CallToolRejection 非默认值表示已记录通话工具的终态拒绝。
	CallToolRejection v1.StreamToolDisposition
}

// MaxInputIDLen 是客户端输入 ID 的长度上限。
const MaxInputIDLen = 128

// Submit 提交用户输入：有活跃 Run 时作为 Steer，否则开启新 Run。
func (s *Service) Submit(ctx context.Context, sessionID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	return s.SubmitWithID(ctx, sessionID, "", input)
}

// SubmitWithID 与 Submit 相同，但带客户端生成的输入 ID：结果未知（连接断开）时以同一 ID 重新提交是安全的，
// 已生效的输入返回首次的结果（Duplicate），不会重复写入。
func (s *Service) SubmitWithID(ctx context.Context, sessionID, inputID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	return s.submitInput(ctx, sessionID, submittedInput{inputID: inputID, blocks: input})
}

// SubmitDelegated 提交委托给子 Session 的任务（ADR-0031）：语义同 SubmitWithID，但不经 Submit
// 准入——子 Run 是进行中的父 Run 的一部分，不是新的交互请求。配额照常检查。copies 是派发时复制进子 Session 的
// 工件（ADR-0055），与输入同批写入；输入中引用它们的媒体块照常按本 Session 的工件校验。
func (s *Service) SubmitDelegated(ctx context.Context, sessionID, inputID string, input []*v1.ContentBlock, copies []*v1.ArtifactCopied) (*SubmitResult, error) {
	return s.submitInput(ctx, sessionID, submittedInput{inputID: inputID, blocks: input, delegated: true, copies: copies})
}

// SubmitFromCall 提交 Call 中语音模型派生的任务（ADR-0027）：语义同 SubmitWithID，
// 输入带上 from_call，Run 据此把结果写成适合朗读的形式。Call 已不在进行中时返回 ErrConflict。
func (s *Service) SubmitFromCall(ctx context.Context, sessionID, callID, inputID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	if callID == "" {
		return nil, fmt.Errorf("%w: call id is required", ErrInvalid)
	}
	return s.submitInput(ctx, sessionID, submittedInput{inputID: inputID, blocks: input, fromCall: callID})
}

type submittedInput struct {
	inputID   string
	blocks    []*v1.ContentBlock
	delegated bool
	copies    []*v1.ArtifactCopied
	fromCall  string
	callFact  *v1.Event
}

func (in *submittedInput) relayed() bool {
	return in.fromCall != "" || in.delegated
}

// preparedInput 固定本次审核的输入、卡片与通话实例。冲突只重算决策，不把审核结果移给其他输入。
type preparedInput struct {
	submittedInput
	checkedThrough uint64
	cardKey        string
	cardSeq        uint64
	callStartedID  string
}

func (s *Service) submitInput(ctx context.Context, sessionID string, in submittedInput) (*SubmitResult, error) {
	span := s.Tracer.Start(tracing.RunSubmit, tracing.Session(sessionID))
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
		span.Set(tracing.LinkRun(st.Created.GetParent().GetRunId()))
	}
	p := preparedInput{submittedInput: in}
	if prior, err := s.prepareInput(ctx, st, &p); prior != nil || err != nil {
		return prior, err
	}
	var result *SubmitResult
	var prev time.Time
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		decision, res, err := s.decideInput(ctx, st, &p)
		result, prev = res, lastRunAt(st)
		return decision, err
	})
	return s.finishSubmit(ctx, st.Created.GetEndUser(), sessionID, prev, result, err, span)
}

func (s *Service) prepareInput(ctx context.Context, st *session.State, p *preparedInput) (*SubmitResult, error) {
	// 卡片动作的输入 ID 由平台推导：同一版卡片上的同一动作只生效一次，与客户端是否带 ID 无关。
	cardInputID, cardIndex, err := cardActionID(p.blocks)
	if err != nil {
		return nil, err
	}
	if cardIndex >= 0 {
		action := p.blocks[cardIndex].GetCardAction()
		p.cardKey = interaction.CardActionID(action.GetCallId(), action.GetAction())
		p.inputID = cardInputID
	}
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
	prior, cardRow, err := s.submitReceipt(ctx, st, p)
	if prior != nil || err != nil {
		return prior, gone(st.SessionID, err)
	}
	if p.fromCall != "" && p.callFact == nil && p.callStartedID == "" {
		return nil, fmt.Errorf("%w: call %s is not active", ErrConflict, p.fromCall)
	}
	// 解析并审核将要追加的输入。决策重算只复查这份输入绑定的持久交互。
	p.checkedThrough = st.Seq
	p.cardSeq = cardRow.OpenedSeq
	p.blocks, err = s.cardAction(ctx, st, cardRow, p.blocks)
	if err != nil {
		return nil, err
	}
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
	prior, cardRow, err := s.submitReceipt(ctx, st, p)
	if prior != nil || err != nil {
		return session.Decision{}, prior, err
	}
	if st.Closed != nil {
		return session.Decision{}, nil, fmt.Errorf("%w: session %s is closed", ErrConflict, st.SessionID)
	}
	if p.fromCall != "" && (st.ActiveCall == nil || st.ActiveCall.ID != p.fromCall) {
		return session.Decision{}, nil, fmt.Errorf("%w: call %s is not active", ErrConflict, p.fromCall)
	}
	if p.cardKey != "" {
		if cardRow.InvalidatedSeq != 0 {
			return session.Decision{}, nil, fmt.Errorf("%w: card action: superseded_call", ErrConflict)
		}
		if cardRow.OpenedSeq == 0 || cardRow.OpenedSeq != p.cardSeq {
			return session.Decision{}, nil, interaction.ErrNotReady
		}
	}
	var events []*v1.Event
	for _, c := range p.copies {
		events = append(events, &v1.Event{Payload: &v1.Event_ArtifactCopied{ArtifactCopied: c}})
	}

	res := &SubmitResult{}
	if active := st.Active(); active != nil {
		event, err := s.activeInput(ctx, st, active, p)
		if err != nil {
			return session.Decision{}, nil, err
		}
		res.RunID, res.Steered = active.ID, true
		res.Answered = event.GetToolResult().GetCallId()
		events = append(events, event)
	} else {
		request := &v1.RunRequested{Input: p.blocks, InputId: p.inputID, FromCall: p.fromCall}
		next, err := s.newRunEvents(ctx, st, request, !p.delegated)
		if err != nil {
			return session.Decision{}, nil, err
		}
		events = append(events, next...)
		res.RunID = request.GetRunId()
	}
	if p.callFact != nil || s.Policy != nil && s.Policy.Revocations != nil {
		from := v1.Provenance_PROVENANCE_USER_DIRECT
		if p.relayed() {
			from = v1.Provenance_PROVENANCE_MODEL_RELAY
		}
		for _, e := range events {
			if e.GetRunRequested() != nil || e.GetSteered() != nil || e.GetToolResult() != nil {
				e.Envelope = &v1.EventEnvelope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
					Provenance: from, ArtifactRefs: session.ArtifactRefs(p.blocks), CausalEventId: p.callFact.GetId()}
			}
		}
	}

	// 仅新接受的输入与唤醒同批提交，重放返回零事件。
	return session.Decision{Events: events, Wake: true}, res, nil
}

func (s *Service) activeInput(ctx context.Context, st *session.State, run *session.Run, p *preparedInput) (*v1.Event, error) {
	c := pendingQuestion(run, "")
	var waiting bool
	if c != nil {
		var err error
		waiting, err = s.questionPending(ctx, st, run, c)
		if err != nil {
			return nil, err
		}
	}
	if !waiting {
		steer := &v1.Steered{RunId: run.ID, Input: p.blocks, InputId: p.inputID, FromCall: p.fromCall}
		return &v1.Event{Payload: &v1.Event_Steered{Steered: steer}}, nil
	}
	event, err := s.typedAnswer(ctx, st, run, c, p.blocks)
	if err != nil {
		return nil, err
	}
	answer := event.GetToolResult()
	answer.InputId, answer.FromCall = p.inputID, p.fromCall
	if p.relayed() {
		answer.DirectAnswerText = nil
	}
	if err := s.reviewAnswer(ctx, st, answer); err != nil {
		return nil, err
	}
	return event, nil
}

// finishSubmit 共用写入后的 touch；丢响应重试只返回首次结果，不重复更新索引。
func (s *Service) finishSubmit(ctx context.Context, endUser, sessionID string, prev time.Time, res *SubmitResult, err error, span *tracing.Span) (*SubmitResult, error) {
	if err != nil {
		return nil, gone(sessionID, err)
	}
	if res.Duplicate {
		return res, nil
	}
	// 此时提交及唤醒已生效，索引更新有独立的失败路径。
	span.Set(tracing.Run(res.RunID))
	span.End(tracing.OK)
	// 按 TouchEvery 分段：输入与上一个 Run 落在不同段时更新。每段的第一个输入都会写入，索引中的时间因此与
	// 最近的输入在同一段内，滞后不到 TouchEvery；只比较间隔的话，间隔始终短于 TouchEvery 的连续对话永远不会更新。
	if err := s.touch(ctx, endUser, sessionID, prev); err != nil {
		return res, err
	}
	return res, nil
}

// lastRunAt 是最近一个 Run 的请求时间，没有时为零值。
func lastRunAt(st *session.State) time.Time {
	if n := len(st.Runs); n > 0 {
		return st.Runs[n-1].RequestedAt
	}
	return time.Time{}
}

// submitReceipt 按接受输入或消费动作的独立键返回首次回执。
func (s *Service) submitReceipt(ctx context.Context, st *session.State, p *preparedInput) (*SubmitResult, interaction.Row, error) {
	callEnded := p.callStartedID != "" && (st.ActiveCall == nil || st.ActiveCall.StartedEventID() != p.callStartedID)
	if p.cardKey != "" && !callEnded {
		row, err := s.lookupInteraction(ctx, st, p.cardKey)
		if err != nil || row.RespondedSeq == 0 {
			return nil, row, err
		}
		res, err := s.cardReceipt(ctx, st, row)
		return res, row, err
	}
	if p.callFact != nil {
		return nil, interaction.Row{}, nil
	}
	if p.fromCall != "" {
		res, err := s.callInputReceipt(ctx, st, p.fromCall, p.inputID, p.callStartedID)
		if callEnded && res == nil && err == nil {
			err = fmt.Errorf("%w: call %s is not active", ErrConflict, p.fromCall)
		}
		return res, interaction.Row{}, err
	}

	// 普通输入的接受索引是固定前缀的投影。第一次决策沿用审核前的未命中；
	// 并发追加会使提交冲突，SyncAfterConflict 推进水位后必须重查。
	if p.checkedThrough != 0 && p.checkedThrough == st.Seq {
		return nil, interaction.Row{}, nil
	}
	res, err := s.duplicateInput(ctx, st, p.inputID)
	return res, interaction.Row{}, err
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
		return &SubmitResult{Duplicate: true, RunID: hit.RunID, Steered: hit.Kind != "requested", Answered: hit.AnsweredCallID}, nil
	default:
		return nil, inputAcceptedMoreThanOnce()
	}
}
