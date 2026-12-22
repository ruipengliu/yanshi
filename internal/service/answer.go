package service

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/interaction"
	"yanshi/internal/interactionwire"
	"yanshi/internal/model"
	"yanshi/internal/session"
)

// pendingQuestion 返回 Run 中等待回答的 ask_user 提问；callID 为空时返回第一个。
func pendingQuestion(r *session.Run, callID string) *session.Call {
	for _, c := range r.Calls {
		if c.Dispatched() && c.NodeID == capname.UserNodeID && (callID == "" || c.Call.GetCallId() == callID) {
			return c
		}
	}
	return nil
}

// history 返回调用在本 Session 中的记录（可能已回答、已决定或随 Run 结束）：重复的回答与决定据此返回 conflict 而不是
// not found。Run 已移出投影时读日志，这条路径只在重复请求时走到。
func (s *Service) history(ctx context.Context, st *session.State, callID string) (session.CallHistory, error) {
	return s.Store.HistoryCall(ctx, st, callID, capname.AskUserCapability)
}

// typedAnswer 把用户在对话中直接输入的内容作为对提问的回答：文字为回答文字，其余内容块（图片等）随附。
// 输入中的卡片动作（已由 cardAction 核对、规范化）另记在结果的 card_action 中：这条输入不会写成 RunRequested 或
// Steered，客户端只能从这里得知该动作已执行（ADR-0032）。
func (s *Service) typedAnswer(ctx context.Context, st *session.State, r *session.Run, c *session.Call, input []*v1.ContentBlock) (*v1.Event, error) {
	a := &interactionwire.Answer{Text: strings.TrimSpace(model.Text(input))}
	var extra []*v1.ContentBlock
	var action *v1.CardAction
	for _, b := range input {
		ca := b.GetCardAction()
		if ca != nil {
			action = ca
		}
		if ca != nil && a.Text == "" {
			// 等回答时点了卡片上的动作：动作作为回答文字。
			if s.InteractionView.ActionText == nil {
				return nil, ErrExecutionConfiguration
			}
			a.Text = s.InteractionView.ActionText(proto.CloneOf(ca))
			continue
		}
		if b.GetText() == nil {
			extra = append(extra, b)
		}
	}
	if a.Text == "" {
		a.Text = s.InteractionView.AttachmentAnswer
	}
	text, err := s.renderAnswer(ctx, st, c, a)
	if err != nil {
		return nil, err
	}
	ev := session.ExternalResult(r.ID, c.Call.GetCallId(), append(model.TextBlocks(text), extra...), false)
	ev.GetToolResult().CardAction = action
	if action == nil {
		for _, b := range input {
			if raw := b.GetText().GetText(); strings.TrimSpace(raw) != "" {
				ev.GetToolResult().DirectAnswerText = append(ev.GetToolResult().DirectAnswerText, raw)
			}
		}
	}
	return ev, nil
}

// Answer 记录用户在界面上对 ask_user 提问的回答（点选、填写或文字），作为该调用的结果写入日志并唤醒
// Session（ADR-0025）。回答不合法返回 ErrInvalid；提问已被回答、超时或随 Run 结束时返回 ErrConflict。
func (s *Service) Answer(ctx context.Context, sessionID, callID string, a *interactionwire.Answer) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	// 选项是模型给出的、已在输出时检查；用户输入的文字与填写的值按输入检查（ADR-0021）。
	if text := answerUserText(a); text != "" {
		if err := s.moderateInput(ctx, st, model.TextBlocks(text)); err != nil {
			return err
		}
	}
	return gone(sessionID, s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		r := st.Active()
		var c *session.Call
		if r != nil {
			c = pendingQuestion(r, callID)
		}
		if c == nil {
			row, err := s.lookupInteraction(ctx, st, interaction.QuestionID(callID))
			if err != nil {
				return session.Decision{}, err
			}
			if row.OpenedSeq != 0 {
				return session.Decision{}, fmt.Errorf("%w: question %s is no longer waiting for an answer", ErrConflict, callID)
			}
			h, err := s.history(ctx, st, callID)
			if err != nil {
				return session.Decision{}, err
			}
			if h.Asked {
				return session.Decision{}, fmt.Errorf("%w: question %s is no longer waiting for an answer", ErrConflict, callID)
			}
			return session.Decision{}, fmt.Errorf("%w: no question %s", ErrNotFound, callID)
		}
		waiting, err := s.questionPending(ctx, st, r, c)
		if err != nil {
			return session.Decision{}, err
		}
		if !waiting {
			return session.Decision{}, fmt.Errorf("%w: question %s is no longer waiting for an answer", ErrConflict, callID)
		}
		text, err := s.renderAnswer(ctx, st, c, a)
		if err != nil {
			return session.Decision{}, err
		}
		ev := session.ExternalResult(r.ID, c.Call.GetCallId(), model.TextBlocks(text), false)
		if strings.TrimSpace(a.Text) != "" {
			ev.GetToolResult().DirectAnswerText = []string{a.Text}
		}
		if err := s.reviewAnswer(ctx, st, ev.GetToolResult()); err != nil {
			return session.Decision{}, err
		}
		return session.Decision{Events: []*v1.Event{ev}, Wake: true}, nil
	}))
}

// Decide 记录 EndUser 对一次调用的审批决定，并唤醒 Session。
func (s *Service) Decide(ctx context.Context, sessionID, callID string, approved bool, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	if _, ok := st.EffectStates[callID]; ok {
		if by != "end_user:"+st.Created.GetEndUser() {
			return ErrInvalid
		}
		return s.decideEffect(ctx, sessionID, callID, approved, by)
	}
	return gone(sessionID, s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		a := st.Active()
		var call *session.Call
		if a != nil {
			for _, c := range a.Calls {
				if c.Call.GetCallId() == callID {
					call = c
				}
			}
		}
		if call == nil {
			// 已结束的 Run 中请求过审批的调用：重复的决定（如响应丢失后的重试）与 Run 进行中时一样返回 conflict，
			// 客户端不会误以为 Session 不存在（node.proto ClientRequest）。
			h, err := s.history(ctx, st, callID)
			if err != nil {
				return session.Decision{}, err
			}
			if h.ApprovalRequested {
				return session.Decision{}, fmt.Errorf("%w: call %s is not awaiting approval", ErrConflict, callID)
			}
			return session.Decision{}, fmt.Errorf("%w: no active call %s", ErrNotFound, callID)
		}
		if !call.AwaitingApproval() {
			return session.Decision{}, fmt.Errorf("%w: call %s is not awaiting approval", ErrConflict, callID)
		}
		return session.Decision{Events: []*v1.Event{{Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{
			RunId: a.ID, CallId: callID, Approved: approved, By: by,
		}}}}, Wake: true}, nil
	}))
}
