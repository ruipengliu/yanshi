package service

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Redo 以最后一个已完成执行的原输入开启新执行，接受即替代；绝不转成插话。
func (s *Service) Redo(ctx context.Context, sessionID, inputID, expectedExecID string) (*SubmitResult, error) {
	span := s.Tracer.Start(tracing.RunSubmit, tracing.Session(sessionID))
	if expectedExecID == "" {
		return nil, fmt.Errorf("%w: expected_exec_id is required", ErrInvalid)
	}
	if err := checkInputID(inputID); err != nil {
		return nil, err
	}
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	var res *SubmitResult
	var prev time.Time
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		var err error
		if res, err = s.duplicateInput(ctx, st, inputID); res != nil || err != nil {
			return session.Decision{}, err
		}
		if reason := st.RedoBlocker(expectedExecID); reason != "" {
			return session.Decision{}, &ReasonError{Err: fmt.Errorf("%w: redo: %s", ErrConflict, reason), Reason: reason}
		}
		var original []*v2.ContentBlock
		for _, e := range st.History {
			if in := e.GetInputAccepted(); in != nil && in.GetExecId() == expectedExecID && !in.GetSteered() {
				original = in.GetInput()
				break
			}
		}
		input := make([]*v2.ContentBlock, len(original))
		for i, b := range original {
			if b != nil {
				input[i] = proto.Clone(b).(*v2.ContentBlock)
			}
		}
		if err := s.moderateInput(ctx, st, input); err != nil {
			return session.Decision{}, err
		}
		req := &v2.InputAccepted{InputId: inputID, Input: input, RedoOf: expectedExecID}
		events, err := s.newExecutionInputEvents(ctx, st, req, true)
		if err != nil {
			return session.Decision{}, err
		}
		res = &SubmitResult{ExecID: req.GetExecId()}
		prev = lastInputAt(st)
		return session.Decision{Events: events, Wake: true}, nil
	})
	return s.finishSubmit(ctx, st.Created.GetEndUser(), sessionID, prev, res, err, span)
}
