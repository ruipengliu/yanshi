package kernel

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ListSessionsOptions configures GET /v1/sessions pagination and scope filters.
type ListSessionsOptions struct {
	BusinessLine string
	EndUser      string
	Cursor       string
	Limit        int
	Order        string
}

// ListEventsOptions configures GET /v1/sessions/{id}/events pagination and view selection.
type ListEventsOptions struct {
	After             uint64
	Limit             int
	ExcludeSuperseded bool
	EventView         string
	AuditThrough      uint64
}

// GetSession fetches session metadata and executions from GET /v1/sessions/{id}.
func (c *Client) GetSession(ctx context.Context, sessionID string) (*v1.GetSessionResponse, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, ErrInvalidRequest
	}
	var out v1.GetSessionResponse
	if err := c.doProtoJSON(ctx, http.MethodGet, sessionPath(sessionID), nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.GetSessionId() == "" {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// GetInputStatus queries acceptance evidence at the returned session watermark.
// A miss is meaningful only through that watermark.
func (c *Client) GetInputStatus(ctx context.Context, sessionID, inputID string) (*v1.InputStatusResponse, error) {
	if strings.TrimSpace(sessionID) == "" || inputID == "" {
		return nil, ErrInvalidRequest
	}
	path := sessionPath(sessionID) + "/inputs?input_id=" + url.QueryEscape(inputID)
	var out v1.InputStatusResponse
	if err := c.doProtoJSON(ctx, http.MethodGet, path, nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if !validInputStatus(&out, inputID) {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// validInputStatus relies directly on proto3 optional presence to verify evidence fields without confusing missing values with zero.
func validInputStatus(out *v1.InputStatusResponse, inputID string) bool {
	if out.Found == nil || out.AsOfSeq == nil {
		return false
	}
	if !*out.Found {
		return out.InputId == nil && out.ExecId == nil && out.EventId == nil &&
			out.AcceptedSeq == nil && out.AcceptanceKind == nil && out.ExecStatus == nil &&
			out.ExecEpoch == nil && out.Effects == nil && out.SinceAcceptance == nil
	}
	if out.InputId == nil || *out.InputId != inputID ||
		out.ExecId == nil || *out.ExecId == "" ||
		out.EventId == nil || *out.EventId == "" ||
		out.AcceptedSeq == nil || *out.AcceptedSeq == 0 || *out.AcceptedSeq > *out.AsOfSeq ||
		out.AcceptanceKind == nil || out.ExecStatus == nil || out.ExecEpoch == nil ||
		!validEffectEvidence(out.Effects) {
		return false
	}
	if sa := out.SinceAcceptance; sa != nil {
		if sa.AttemptsWithoutPriorSuspend == nil || !validEffectEvidence(sa.Effects) {
			return false
		}
	}
	return true
}

func validEffectEvidence(e *v1.InputEffectEvidence) bool {
	return e != nil &&
		e.DispatchedPending != nil &&
		e.Succeeded != nil &&
		e.FailedConfirmed != nil &&
		e.OutcomeUnknown != nil &&
		e.ConflictedReview != nil &&
		e.ResumesWithPendingEffects != nil
}

// ListSessions fetches a page of sessions from GET /v1/sessions.
func (c *Client) ListSessions(ctx context.Context, opts ListSessionsOptions) (*v1.ListSessionsResponse, error) {
	q := url.Values{}
	if opts.BusinessLine != "" {
		q.Set("business_line", opts.BusinessLine)
	}
	if opts.EndUser != "" {
		q.Set("end_user", opts.EndUser)
	}
	if opts.Cursor != "" {
		q.Set("cursor", opts.Cursor)
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Order != "" {
		q.Set("order", opts.Order)
	}
	path := "/v1/sessions"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var out v1.ListSessionsResponse
	if err := c.doProtoJSON(ctx, http.MethodGet, path, nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.Sessions == nil {
		out.Sessions = []*v1.SessionSummary{}
	}
	return &out, nil
}

// CloseSession closes a session via POST /v1/sessions/{id}/close.
func (c *Client) CloseSession(ctx context.Context, sessionID, reason string) error {
	if strings.TrimSpace(sessionID) == "" {
		return ErrInvalidRequest
	}
	var body *v1.CloseSessionRequest
	if reason != "" {
		body = &v1.CloseSessionRequest{Reason: reason}
	}
	if body == nil {
		return c.doProtoJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/close", nil, nil, http.StatusNoContent)
	}
	return c.doProtoJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/close", body, nil, http.StatusNoContent)
}

// DeleteSession requests asynchronous session deletion via DELETE /v1/sessions/{id}.
func (c *Client) DeleteSession(ctx context.Context, sessionID string) error {
	if strings.TrimSpace(sessionID) == "" {
		return ErrInvalidRequest
	}
	return c.doProtoJSON(ctx, http.MethodDelete, sessionPath(sessionID), nil, nil, http.StatusAccepted)
}

// GetSessionDeletion fetches tombstone deletion status from GET /v1/sessions/{id}/deletion.
func (c *Client) GetSessionDeletion(ctx context.Context, businessLine, sessionID string) (*v1.SessionDeletionResponse, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, ErrInvalidRequest
	}
	path := withScope(sessionPath(sessionID)+"/deletion", businessLine, "")
	var out v1.SessionDeletionResponse
	if err := c.doProtoJSON(ctx, http.MethodGet, path, nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	reqAt := out.GetRequestedAt()
	if reqAt == nil || !reqAt.IsValid() || reqAt.AsTime().IsZero() {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// ListEvents reads a page of committed public events or audit projections from GET /v1/sessions/{id}/events.
func (c *Client) ListEvents(ctx context.Context, sessionID string, opts ListEventsOptions) (*v1.ListEventsResponse, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, ErrInvalidRequest
	}
	q := url.Values{}
	if opts.After > 0 {
		q.Set("after", strconv.FormatUint(opts.After, 10))
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.ExcludeSuperseded {
		q.Set("exclude_superseded", "true")
	}
	if opts.EventView != "" {
		q.Set("event_view", opts.EventView)
	}
	if opts.AuditThrough > 0 {
		q.Set("audit_through", strconv.FormatUint(opts.AuditThrough, 10))
	}
	path := sessionPath(sessionID) + "/events"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var out v1.ListEventsResponse
	if err := c.doProtoJSON(ctx, http.MethodGet, path, nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.Events == nil {
		out.Events = []*v1.Event{}
	}
	return &out, nil
}

// RespondInteraction submits a response via POST /v1/sessions/{id}/interactions/{interaction_id}/responses.
func (c *Client) RespondInteraction(ctx context.Context, sessionID, interactionID string, req *v1.RespondInteractionRequest) (*v1.RespondInteractionResponse, error) {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(interactionID) == "" || req == nil {
		return nil, ErrInvalidRequest
	}
	path := sessionPath(sessionID) + "/interactions/" + url.PathEscape(interactionID) + "/responses"
	var out v1.RespondInteractionResponse
	if err := c.doProtoJSON(ctx, http.MethodPost, path, req, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.GetInteractionId() == "" || out.GetResponseId() == "" {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// CancelEffect requests cancellation of an effect via POST /v1/sessions/{id}/effects/{effect_id}/cancel.
func (c *Client) CancelEffect(ctx context.Context, sessionID, effectID string) error {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(effectID) == "" {
		return ErrInvalidRequest
	}
	path := sessionPath(sessionID) + "/effects/" + url.PathEscape(effectID) + "/cancel"
	return c.doProtoJSON(ctx, http.MethodPost, path, nil, nil, http.StatusNoContent)
}
