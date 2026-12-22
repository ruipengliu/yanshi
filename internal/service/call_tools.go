package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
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

type callToolKey struct {
	streamID   string
	generation uint64
	callID     string
}

type callToolLog struct {
	requests []*v1.Event
	inputs   map[string]SubmitResult
	settled  map[callToolKey]SubmitResult
}

// readCallToolLog 读到当前 CallStarted 为止。摘要与普通输入去重窗口均不能抹掉事实或接受记录。
func (s *Service) readCallToolLog(ctx context.Context, st *session.State, streamID string) (callToolLog, error) {
	var log callToolLog
	if st.Closed != nil || st.ActiveCall == nil {
		return log, ErrConflict
	}
	for end := st.Seq; end > 0; {
		page, err := s.readCallLogPage(ctx, st.SessionID, end)
		if err != nil {
			return log, err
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
			if settled := e.GetStreamToolSettled(); settled != nil {
				if log.settled == nil {
					log.settled = make(map[callToolKey]SubmitResult)
				}
				result, _ := CallToolDisposition(e)
				log.settled[callToolKey{settled.GetStreamId(), settled.GetGeneration(), settled.GetProviderToolCallId()}] = result
			} else if id := e.GetEnvelope().GetCausalEventId(); id != "" {
				if result, ok := CallToolDisposition(e); ok {
					if log.inputs == nil {
						log.inputs = make(map[string]SubmitResult)
					}
					log.inputs[id] = result
				}
			}
		}
		end -= uint64(len(page))
	}
	return log, ErrConflict
}

// CallToolDisposition 从派生输入或专用回执读取工具处置。
func CallToolDisposition(e *v1.Event) (SubmitResult, bool) {
	result := SubmitResult{Duplicate: true}
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunRequested:
		result.RunID = p.RunRequested.GetRunId()
	case *v1.Event_Steered:
		result.RunID, result.Steered = p.Steered.GetRunId(), true
	case *v1.Event_ToolResult:
		result.RunID, result.Steered, result.Answered = p.ToolResult.GetRunId(), true, p.ToolResult.GetCallId()
	case *v1.Event_StreamToolSettled:
		result.CallToolRejection = p.StreamToolSettled.GetDisposition()
	}
	return result, result.RunID != "" || result.CallToolRejection != v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_UNSPECIFIED
}

func (s *Service) readCallLogPage(ctx context.Context, sid string, end uint64) ([]*v1.Event, error) {
	count := min(end, 128)
	page, err := s.Store.Log.Read(ctx, sid, end-count, int(count))
	if err == nil && uint64(len(page)) != count {
		err = session.ErrGone
	}
	return page, err
}

// callInputReceipt 从指定通话实例读取最早的接受事实。未指定实例时读最近一次同 ID 的通话。
// 标准通话工具另有因果回执，这些派生输入都不进入公开的输入接受索引。
func (s *Service) callInputReceipt(ctx context.Context, st *session.State, callID, inputID, startedID string) (*SubmitResult, error) {
	if inputID == "" {
		return nil, nil
	}
	var accepted *v1.Event
	var started bool
	var readErr error
	matches := func(fromCall, id string) bool { return fromCall == callID && id == inputID }
scan:
	for end := st.Seq; end > 0; {
		page, err := s.readCallLogPage(ctx, st.SessionID, end)
		if err != nil {
			readErr = err
			break
		}
		for _, e := range slices.Backward(page) {
			if e.GetCallStarted().GetCallId() == callID {
				if startedID == "" || e.GetId() == startedID {
					started = true
					break scan
				}
				// 复用 Call ID 的新实例可能已有同键回执，不能归给原实例。
				accepted = nil
			}
			if e.GetCallEnded().GetCallId() == callID {
				accepted = nil
			}
			request, steer, answer := e.GetRunRequested(), e.GetSteered(), e.GetToolResult()
			if matches(request.GetFromCall(), request.GetInputId()) ||
				matches(steer.GetFromCall(), steer.GetInputId()) || matches(answer.GetFromCall(), answer.GetInputId()) {
				accepted = e
			}
		}
		end -= uint64(len(page))
	}
	if err := s.checkExecutionDeletion(ctx, st.SessionID); err != nil {
		return nil, err
	}
	if readErr != nil || !started || accepted == nil {
		return nil, readErr
	}
	res, _ := CallToolDisposition(accepted)
	return &res, nil
}

// SubmitCallTool 从已提交的工具事实派生普通任务输入；接受事件本身就是持久回执。
func (s *Service) SubmitCallTool(ctx context.Context, sid string, fact *v1.Event, text string) (*SubmitResult, error) {
	if fact.GetId() == "" || fact.GetSessionId() != sid || fact.GetStreamToolRequested().GetStreamId() == "" {
		return nil, ErrInvalid
	}
	result, err := s.submitInput(ctx, sid, submittedInput{blocks: model.TextBlocks(text), callFact: fact})
	switch {
	case errors.Is(err, moderation.ErrRejected):
		return s.RejectCallTool(ctx, sid, fact, v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_REJECTED_BY_MODERATION)
	case errors.Is(err, ErrInvalid):
		return s.RejectCallTool(ctx, sid, fact, v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS)
	default:
		return result, err
	}
}

// RejectCallTool 提交通话工具的终态拒绝回执。
// 若并发执行方已接受或结算此事实，沿用首次提交的处置。
func (s *Service) RejectCallTool(ctx context.Context, sid string, fact *v1.Event, reason v1.StreamToolDisposition) (*SubmitResult, error) {
	request := fact.GetStreamToolRequested()
	if fact.GetId() == "" || fact.GetSessionId() != sid || request.GetStreamId() == "" ||
		(reason != v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_REJECTED_BY_MODERATION && reason != v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS) {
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
			Payload: &v1.Event_StreamToolSettled{StreamToolSettled: &v1.StreamToolSettled{
				StreamId: request.GetStreamId(), Generation: request.GetGeneration(),
				ProviderToolCallId: request.GetProviderToolCallId(), Disposition: reason}},
		}
		return session.Decision{Events: []*v1.Event{receipt}, Wake: true}, nil
	})
	if err != nil {
		return nil, gone(sid, err)
	}
	return result, nil
}

func (s *Service) checkCallTool(ctx context.Context, st *session.State, fact *v1.Event) (*SubmitResult, error) {
	request := fact.GetStreamToolRequested()
	log, err := s.readCallToolLog(ctx, st, request.GetStreamId())
	if err != nil {
		return nil, err
	}
	for _, e := range log.requests {
		if e.GetId() == fact.GetId() && e.GetSeq() == fact.GetSeq() && proto.Equal(e.GetStreamToolRequested(), request) {
			if result, ok := log.inputs[e.GetId()]; ok {
				return &result, nil
			}
			key := callToolKey{request.GetStreamId(), request.GetGeneration(), request.GetProviderToolCallId()}
			if result, ok := log.settled[key]; ok {
				return &result, nil
			}
			return nil, nil
		}
	}
	return nil, ErrConflict
}
