package channel

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Request 执行一个客户端请求。
func (h *Handler) Request(ctx context.Context, id Identity, req *v1.ClientRequest) *v1.ClientResponse {
	resp := &v1.ClientResponse{RequestId: req.GetRequestId()}
	if err := h.do(ctx, id, req, resp); err != nil {
		resp.Error = h.clientError(err)
	}
	return resp
}

func (h *Handler) do(ctx context.Context, id Identity, req *v1.ClientRequest, resp *v1.ClientResponse) error {
	by := "end_user:" + id.EndUser
	p := clientPrincipal(id)
	switch op := req.GetOp().(type) {
	case *v1.ClientRequest_CreateSession:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsSessionCreation(p) {
			return fmt.Errorf("%w: session creation forbidden for client token", errForbidden)
		}
		sid, err := h.Service.Create(ctx, service.CreateRequest{
			BusinessLine:   id.BusinessLine,
			EndUser:        id.EndUser,
			TargetID:       op.CreateSession.GetTargetId(),
			TargetVersion:  op.CreateSession.GetTargetVersion(),
			IdempotencyKey: op.CreateSession.GetIdempotencyKey(),
		})
		resp.SessionId = sid
		return err
	case *v1.ClientRequest_Submit:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsInput) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsInput)
		}
		input := op.Submit.GetInput()
		if id.Label != "" {
			input = service.WithDevice(input, id.Label, true)
		}
		res, err := h.Service.SubmitWithID(owned(ctx, id), op.Submit.GetSessionId(), op.Submit.GetInputId(), input)
		if err != nil {
			return err
		}
		resp.ExecId, resp.Steered, resp.Duplicate = res.ExecID, res.Steered, res.Duplicate
		return nil
	case *v1.ClientRequest_Interrupt:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsInterrupt) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsInterrupt)
		}
		return h.Service.Interrupt(owned(ctx, id), op.Interrupt.GetSessionId(), op.Interrupt.GetExecId())
	case *v1.ClientRequest_Decide:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsApprovals) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsApprovals)
		}
		return h.Service.Decide(owned(ctx, id), op.Decide.GetSessionId(), op.Decide.GetEffectId(), op.Decide.GetApprove(), by)
	case *v1.ClientRequest_RespondInteraction:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsAnswers) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsAnswers)
		}
		ri := op.RespondInteraction
		_, err := h.Service.SubmitInteractionResponse(owned(ctx, id), ri.GetSessionId(), p, service.InteractionSubmission{
			InteractionID: ri.GetInteractionId(), ResponseID: ri.GetResponseId(), Version: ri.GetVersion(), LegacyVersion: ri.GetVersion() == 0,
			Inline: ri.GetPayloadJson(), DataLabels: ri.GetDataLabels(),
		})
		return err
	case *v1.ClientRequest_Close:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsClose) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsClose)
		}
		return h.Service.Close(owned(ctx, id), op.Close.GetSessionId(), by, op.Close.GetReason())
	case *v1.ClientRequest_CancelEffect:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsBackground) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsBackground)
		}
		return h.Service.CancelEffect(owned(ctx, id), op.CancelEffect.GetSessionId(), op.CancelEffect.GetEffectId())
	}
	return fmt.Errorf("%w: unknown request", service.ErrInvalid)
}

// clientError 与 HTTP API 的状态码一一对应（httpapi.Server.fail）。
func (h *Handler) clientError(err error) *v1.ClientError {
	e := &v1.ClientError{Code: "internal", Message: err.Error()}
	var ov *service.OverloadedError
	switch {
	case errors.Is(err, service.ErrNotFound):
		e.Code = "not_found"
	case errors.Is(err, policy.ErrDenied), errors.Is(err, errForbidden):
		e.Code, e.Message = "forbidden", "forbidden"
	case errors.Is(err, artifact.ErrTooLarge):
		e.Code, e.Message = "too_large", "payload too large"
	case errors.Is(err, artifact.ErrUnavailable):
		e.Code, e.Message = "unavailable", "unavailable"
	case errors.Is(err, service.ErrInvalid):
		e.Code = "invalid"
	case errors.Is(err, service.ErrConflict):
		e.Code = "conflict"
	case errors.Is(err, service.ErrInputIndexNotReady), errors.Is(err, service.ErrInteractionIndexNotReady),
		errors.Is(err, policy.ErrCheckUnavailable):
		e.Code = "unavailable"
	case errors.As(err, &ov):
		e.Code, e.RetryAt = "unavailable", timestamppb.New(ov.RetryAt)
	}
	if e.Code == "internal" {
		h.log().Error("client request failed", "err_code", tracing.ErrorCode(err))
		e.Message = "internal error"
	}
	return e
}
