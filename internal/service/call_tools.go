package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/session"
)

const maxStreamToolParams = 64 << 10

// RecordCallToolRequest 保存已审核的模型工具请求，并在同一事务唤醒 Session。
func (s *Service) RecordCallToolRequest(ctx context.Context, sid string, request *v1.StreamToolRequested) error {
	if request.GetStreamId() == "" || request.GetGeneration() == 0 ||
		request.GetProviderToolCallId() == "" || len(request.GetProviderToolCallId()) > MaxCallIDLen ||
		request.GetToolName() == "" || len(request.GetToolName()) > MaxCallIDLen ||
		len(request.GetParams()) == 0 || len(request.GetParams()) > maxStreamToolParams || !utf8.Valid(request.GetParams()) {
		return ErrInvalid
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return err
	}
	f := proto.CloneOf(request)
	f.Provenance = v1.Provenance_PROVENANCE_MODEL_RELAY
	reviewed := false
	return gone(sid, s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		log, err := s.readCallToolLog(ctx, st, f.GetStreamId())
		if err != nil {
			return session.Decision{}, err
		}
		for _, e := range log.requests {
			old := e.GetStreamToolRequested()
			if old.GetGeneration() == f.GetGeneration() && old.GetProviderToolCallId() == f.GetProviderToolCallId() {
				if !proto.Equal(old, f) {
					return session.Decision{}, fmt.Errorf("%w: stream tool request key already bound", ErrConflict)
				}
				return session.Decision{}, nil
			}
		}
		if !reviewed {
			if err := s.moderate(ctx, moderation.ForOutput(st.Created.GetBusinessLine(), sid, f.GetToolName()+"\n"+string(f.GetParams()))); err != nil {
				return session.Decision{}, err
			}
			reviewed = true
		}
		return session.Decision{Wake: true, Events: []*v1.Event{
			{Envelope: &v1.EventEnvelope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
				Provenance: v1.Provenance_PROVENANCE_MODEL_RELAY},
				Payload: &v1.Event_StreamToolRequested{StreamToolRequested: f}},
		}}, nil
	}))
}

type callToolLog struct {
	requests []*v1.Event
	accepted map[string]SubmitResult
}

// readCallToolLog 读到当前 CallStarted 为止。摘要与普通输入去重窗口均不能抹掉事实或接受记录。
func (s *Service) readCallToolLog(ctx context.Context, st *session.State, streamID string) (callToolLog, error) {
	var log callToolLog
	if st.Closed != nil || st.ActiveCall == nil {
		return log, ErrConflict
	}
	for end := st.Seq; end > 0; {
		count := min(end, 128)
		page, err := s.Store.Log.Read(ctx, st.SessionID, end-count, int(count))
		if err != nil {
			return log, err
		}
		if uint64(len(page)) != count {
			return log, session.ErrGone
		}
		for _, e := range slices.Backward(page) {
			if e.GetCallStarted() != nil {
				if streamID != "" && streamID != e.GetId() {
					return log, ErrConflict
				}
				slices.Reverse(log.requests)
				return log, nil
			}
			if e.GetStreamToolRequested() != nil {
				log.requests = append(log.requests, e)
				continue
			}
			if id := e.GetEnvelope().GetCausalEventId(); id != "" {
				if result, ok := CallToolDisposition(e); ok {
					if log.accepted == nil {
						log.accepted = make(map[string]SubmitResult)
					}
					log.accepted[id] = result
				}
			}
		}
		end -= count
	}
	return log, ErrConflict
}

// CallToolDisposition 从派生输入或拒绝决定读取已接受的工具处置。
func CallToolDisposition(e *v1.Event) (SubmitResult, bool) {
	result := SubmitResult{Duplicate: true}
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunRequested:
		result.RunID = p.RunRequested.GetRunId()
	case *v1.Event_Steered:
		result.RunID, result.Steered = p.Steered.GetRunId(), true
	case *v1.Event_ToolResult:
		result.RunID, result.Steered, result.Answered = p.ToolResult.GetRunId(), true, p.ToolResult.GetCallId()
	case *v1.Event_DecisionMade:
		if p.DecisionMade.GetKind() == session.CallToolDecisionKind {
			result.CallToolRejection = p.DecisionMade.GetChosen()
		}
	}
	return result, result.RunID != "" || result.CallToolRejection != ""
}

// SubmitCallTool 从已提交的工具事实派生普通任务输入；接受事件本身就是持久回执。
func (s *Service) SubmitCallTool(ctx context.Context, sid string, fact *v1.Event, text string) (*SubmitResult, error) {
	if fact.GetId() == "" || fact.GetSessionId() != sid || fact.GetStreamToolRequested().GetStreamId() == "" {
		return nil, ErrInvalid
	}
	result, err := s.submitInput(ctx, sid, "", "", model.TextBlocks(text), false, nil, fact)
	switch {
	case errors.Is(err, moderation.ErrRejected):
		return s.RejectCallTool(ctx, sid, fact, session.CallToolRejected)
	case errors.Is(err, ErrInvalid):
		return s.RejectCallTool(ctx, sid, fact, session.CallToolInvalidArguments)
	default:
		return result, err
	}
}

// RejectCallTool 以已有的 DecisionMade 记录不产生 Run 的终态拒绝。
// 若并发执行方已接受或结算此事实，沿用首次提交的处置。
func (s *Service) RejectCallTool(ctx context.Context, sid string, fact *v1.Event, reason string) (*SubmitResult, error) {
	stream := fact.GetStreamToolRequested().GetStreamId()
	if fact.GetId() == "" || fact.GetSessionId() != sid || stream == "" ||
		(reason != session.CallToolRejected && reason != session.CallToolInvalidArguments) {
		return nil, ErrInvalid
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return nil, err
	}
	var result *SubmitResult
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		existing, err := s.checkCallTool(ctx, st, fact)
		if existing != nil || err != nil {
			result = existing
			return session.Decision{}, err
		}
		result = &SubmitResult{CallToolRejection: reason}
		receipt := &v1.Event{
			Envelope: &v1.EventEnvelope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
				Provenance: v1.Provenance_PROVENANCE_PLATFORM_SYSTEM, CausalEventId: fact.GetId()},
			Payload: &v1.Event_DecisionMade{DecisionMade: &v1.DecisionMade{Kind: session.CallToolDecisionKind,
				Subject: stream, Options: []string{session.CallToolRejected, session.CallToolInvalidArguments}, Chosen: reason}},
		}
		return session.Decision{Events: []*v1.Event{receipt}, Wake: true}, nil
	})
	if err != nil {
		return nil, gone(sid, err)
	}
	return result, nil
}

func (s *Service) checkCallTool(ctx context.Context, st *session.State, fact *v1.Event) (*SubmitResult, error) {
	log, err := s.readCallToolLog(ctx, st, fact.GetStreamToolRequested().GetStreamId())
	if err != nil {
		return nil, err
	}
	for _, e := range log.requests {
		if e.GetId() == fact.GetId() && e.GetSeq() == fact.GetSeq() && proto.Equal(e.GetStreamToolRequested(), fact.GetStreamToolRequested()) {
			if result, ok := log.accepted[e.GetId()]; ok {
				return &result, nil
			}
			return nil, nil
		}
	}
	return nil, ErrConflict
}
