package channel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Request 执行一个客户端请求。
func (h *Handler) Request(ctx context.Context, id Identity, req *v2.ClientRequest) *v2.ClientResponse {
	resp := &v2.ClientResponse{RequestId: req.GetRequestId()}
	if err := h.do(ctx, id, req, resp); err != nil {
		resp.Error = h.clientError(err)
	}
	return resp
}

func (h *Handler) do(ctx context.Context, id Identity, req *v2.ClientRequest, resp *v2.ClientResponse) error {
	by := "end_user:" + id.EndUser
	p := clientPrincipal(id)
	switch op := req.GetOp().(type) {
	case *v2.ClientRequest_CreateSession:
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
	case *v2.ClientRequest_Submit:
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
	case *v2.ClientRequest_Interrupt:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsInterrupt) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsInterrupt)
		}
		return h.Service.Interrupt(owned(ctx, id), op.Interrupt.GetSessionId(), op.Interrupt.GetExecId())
	case *v2.ClientRequest_Decide:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsApprovals) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsApprovals)
		}
		return h.Service.Decide(owned(ctx, id), op.Decide.GetSessionId(), op.Decide.GetEffectId(), op.Decide.GetApprove(), by)
	case *v2.ClientRequest_RespondInteraction:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsAnswers) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsAnswers)
		}
		ri := op.RespondInteraction
		sum := sha256.Sum256(ri.GetPayloadJson())
		return h.Service.RespondInteraction(owned(ctx, id), ri.GetSessionId(), service.InteractionResponse{
			EffectID:       ri.GetInteractionId(),
			InteractionID:  ri.GetInteractionId(),
			ResponseID:     ri.GetResponseId(),
			Responder:      id.EndUser,
			ResponseSHA256: hex.EncodeToString(sum[:]),
			Version:        1,
			Provenance:     v2.Provenance_PROVENANCE_USER_DIRECT,
		})
	case *v2.ClientRequest_Close:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsClose) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsClose)
		}
		return h.Service.Close(owned(ctx, id), op.Close.GetSessionId(), by, op.Close.GetReason())
	case *v2.ClientRequest_CancelEffect:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsBackground) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsBackground)
		}
		return h.Service.CancelEffect(owned(ctx, id), op.CancelEffect.GetSessionId(), op.CancelEffect.GetEffectId())
	}
	return fmt.Errorf("%w: unknown request", service.ErrInvalid)
}

// clientError 与 HTTP API 的状态码一一对应（httpapi.Server.fail）。
func (h *Handler) clientError(err error) *v2.ClientError {
	e := &v2.ClientError{Code: "internal", Message: err.Error()}
	var ex *usage.ExceededError
	var ov *service.OverloadedError
	switch {
	case errors.Is(err, service.ErrNotFound), errors.Is(err, shard.ErrInvalidID):
		e.Code = "not_found"
	case errors.Is(err, policy.ErrDenied), errors.Is(err, errForbidden):
		e.Code, e.Message = "forbidden", "forbidden"
	case errors.Is(err, service.ErrInvalid):
		e.Code = "invalid"
	case errors.Is(err, service.ErrConflict):
		e.Code = "conflict"
	case errors.Is(err, moderation.ErrRejected):
		e.Code = "rejected"
	case errors.Is(err, service.ErrInputIndexNotReady), errors.Is(err, service.ErrInteractionIndexNotReady),
		errors.Is(err, moderation.ErrUnavailable), errors.Is(err, call.ErrProvider):
		e.Code = "unavailable"
	case errors.As(err, &ov):
		e.Code, e.RetryAt = "unavailable", timestamppb.New(ov.RetryAt)
	case errors.As(err, &ex):
		e.Code, e.RetryAt = "quota_exceeded", timestamppb.New(ex.Period.ResetAt)
	case errors.Is(err, usage.ErrExceeded):
		e.Code = "quota_exceeded"
	}
	if e.Code == "internal" {
		h.log().Error("client request failed", "err_code", tracing.ErrorCode(err))
		e.Message = "internal error"
	}
	return e
}

func (c *Conn) join(ctx context.Context, s *subscription, sid string) error {
	c.mu.Lock()
	s.joined = true
	e := c.entry(s, sid)
	c.mu.Unlock()
	return c.h.Presence.Put(ctx, e)
}

func (c *Conn) entry(s *subscription, sid string) *presence.Entry {
	kind := c.id.Kind
	if kind == presence.KindCall {
		kind = ""
	}
	return &presence.Entry{
		SessionID: sid, ConnID: c.connID, DeviceID: c.id.DeviceID, Label: c.id.Label, Kind: kind,
		Focused: s.focused, TypingUntil: s.typingUntil, Expires: c.h.now().Add(presence.TTL),
	}
}

func (c *Conn) activity(a *v2.Activity) {
	if c.h.Presence == nil {
		return
	}
	sid := a.GetSessionId()
	c.mu.Lock()
	s := c.subs[sid]
	if s == nil {
		c.mu.Unlock()
		return
	}
	s.focused = a.GetFocused()
	s.typingUntil = time.Time{}
	if a.GetTyping() {
		s.typingUntil = c.h.now().Add(presence.TypingFor)
	}
	if !s.joined {
		c.mu.Unlock()
		return
	}
	e := c.entry(s, sid)
	c.mu.Unlock()
	if err := c.h.Presence.Put(c.ctx, e); err != nil && c.ctx.Err() == nil {
		c.h.log().Warn("presence update failed", "session", sid, "err_code", tracing.ErrorCode(err))
	}
}

func (c *Conn) pushPresence(ctx context.Context, sid string) {
	store := c.h.Presence.Store
	var last []*v2.Viewer
	sent := false
	for ctx.Err() == nil {
		now := c.h.now()
		entries, version, err := store.List(ctx, sid, now)
		if err != nil {
			if ctx.Err() == nil {
				c.h.log().Warn("presence list failed", "session", sid, "err_code", tracing.ErrorCode(err))
			}
			waitPresenceRetry(ctx)
			continue
		}
		viewers := presence.Viewers(entries, now)
		if !sent || !slices.EqualFunc(last, viewers, func(a, b *v2.Viewer) bool { return proto.Equal(a, b) }) {
			if c.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Presence{Presence: &v2.Presence{SessionId: sid, Viewers: viewers}}}) != nil {
				return
			}
			last, sent = viewers, true
		}
		wctx, cancel := ctx, context.CancelFunc(func() {})
		if next := presence.NextChange(entries, now); !next.IsZero() {
			wctx, cancel = context.WithDeadline(ctx, next)
		}
		err = store.Wait(wctx, sid, version)
		failed := err != nil && wctx.Err() == nil
		cancel()
		if failed {
			waitPresenceRetry(ctx)
		}
	}
}

func waitPresenceRetry(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
	}
}
