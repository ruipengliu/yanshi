package kernel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/ruipengliu/yanshi/api/controljson"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// WaitingView describes a pending approval blocking an execution.
type WaitingView struct {
	Kind     string    `json:"kind"`
	EffectID string    `json:"effect_id,omitempty"`
	Summary  string    `json:"summary,omitempty"`
	Deadline time.Time `json:"deadline"`
}

// ExecutionView describes one execution inside a session detail response.
type ExecutionView struct {
	ExecID      string         `json:"exec_id"`
	Status      string         `json:"status"`
	StateRev    uint64         `json:"state_rev,string"`
	ExecEpoch   uint64         `json:"exec_epoch,string"`
	Active      bool           `json:"active"`
	Waiting     *WaitingView   `json:"waiting,omitempty"`
	WaitingAll  []*WaitingView `json:"waiting_all,omitempty"`
	FailureCode string         `json:"failure_code,omitempty"`
}

// SessionTargetRef identifies the target locked onto a session.
type SessionTargetRef struct {
	TargetID string `json:"target_id"`
	Version  string `json:"version"`
}

// ParentRef links a delegated child session back to its parent execution and effect.
type ParentRef struct {
	SessionID string `json:"session_id"`
	ExecID    string `json:"exec_id"`
	EffectID  string `json:"effect_id"`
}

// SessionDetail is returned by GET /v1/sessions/{id}.
type SessionDetail struct {
	SessionID    string           `json:"session_id"`
	Seq          uint64           `json:"seq"`
	BusinessLine string           `json:"business_line"`
	EndUser      string           `json:"end_user"`
	Target       SessionTargetRef `json:"target"`
	Executions   []ExecutionView  `json:"executions"`
	Closed       bool             `json:"closed"`
	Parent       *ParentRef       `json:"parent,omitempty"`
}

// UnmarshalJSON accepts both numeric and decimal-string sequence numbers.
func (s *SessionDetail) UnmarshalJSON(data []byte) error {
	type detail SessionDetail
	aux := struct {
		*detail
		Seq controljson.Uint64 `json:"seq"`
	}{detail: (*detail)(s)}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	s.Seq = uint64(aux.Seq)
	return nil
}

// UnmarshalJSON preserves the revision limit across the full uint64 range.
func (t *TargetSummary) UnmarshalJSON(data []byte) error {
	type summary TargetSummary
	aux := struct {
		*summary
		MaxRevisions controljson.Uint64 `json:"max_revisions"`
	}{summary: (*summary)(t)}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	t.MaxRevisions = uint64(aux.MaxRevisions)
	return nil
}

// SessionSummary is an entry in GET /v1/sessions.
type SessionSummary struct {
	SessionID   string     `json:"session_id"`
	EndUser     string     `json:"end_user"`
	TargetID    string     `json:"target_id"`
	CreatedAt   time.Time  `json:"created_at"`
	LastInputAt time.Time  `json:"last_input_at"`
	ClosedAt    *time.Time `json:"closed_at,omitempty"`
}

// ListSessionsOptions configures GET /v1/sessions pagination and scope filters.
type ListSessionsOptions struct {
	BusinessLine string
	EndUser      string
	Cursor       string
	Limit        int
	Order        string
}

// SessionPage is a paginated response from GET /v1/sessions.
type SessionPage struct {
	Sessions   []SessionSummary `json:"sessions"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

// SessionDeletion reports tombstone deletion status for a session.
type SessionDeletion struct {
	Reason      string     `json:"reason"`
	RequestedAt time.Time  `json:"requested_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

// ListEventsOptions configures GET /v1/sessions/{id}/events pagination.
type ListEventsOptions struct {
	After             uint64
	Limit             int
	ExcludeSuperseded bool
}

// EventPage contains decoded public events returned by GET /v1/sessions/{id}/events.
type EventPage struct {
	Events          []*v1.Event
	NextAfter       uint64
	SupersededExecs []string
}

// InteractionResponseRequest submits a response to a pending EFFECT_KIND_INTERACTION.
type InteractionResponseRequest struct {
	Version        uint64          `json:"version"`
	ResponseID     string          `json:"response_id"`
	Response       json.RawMessage `json:"response,omitempty"`
	ResponseRef    string          `json:"response_ref,omitempty"`
	ResponseSHA256 string          `json:"response_sha256,omitempty"`
	DataLabels     []string        `json:"data_labels,omitempty"`
}

// InteractionResponseReceipt acknowledges a recorded interaction response.
type InteractionResponseReceipt struct {
	InteractionID  string `json:"interaction_id"`
	ResponseID     string `json:"response_id"`
	ResponseSHA256 string `json:"response_sha256"`
	ResponseRef    string `json:"response_ref,omitempty"`
}

// CreateScheduleRequest creates a one-shot UTC wake trigger on a session.
type CreateScheduleRequest struct {
	ScheduleID string    `json:"schedule_id,omitempty"`
	Input      string    `json:"input"`
	DueAt      time.Time `json:"due_at"`
}

// Schedule describes a scheduled one-shot trigger returned by /v1/sessions/{id}/schedules.
type Schedule struct {
	ScheduleID string     `json:"schedule_id"`
	Input      string     `json:"input"`
	DueAt      time.Time  `json:"due_at"`
	NextDue    *time.Time `json:"next_due,omitempty"`
	By         string     `json:"by"`
}

// GetSession fetches session metadata and executions from GET /v1/sessions/{id}.
func (c *Client) GetSession(ctx context.Context, sessionID string) (*SessionDetail, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, ErrInvalidRequest
	}
	var out SessionDetail
	if err := c.doJSON(ctx, http.MethodGet, sessionPath(sessionID), nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.SessionID == "" {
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
	var raw json.RawMessage
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &raw, http.StatusOK); err != nil {
		return nil, err
	}
	var out v1.InputStatusResponse
	if protojson.Unmarshal(raw, &out) != nil || !completeInputEvidence(raw, out.ProtoReflect().Descriptor(), out.Found) {
		return nil, ErrInvalidResponse
	}
	if out.Found && (out.InputId != inputID || out.ExecId == "" || out.EventId == "" || out.AcceptedSeq == 0 || out.AcceptedSeq > out.AsOfSeq) {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// 原始字段须完整，不能把解码后的默认值当成未发生写入的证据。
func completeInputEvidence(raw json.RawMessage, desc protoreflect.MessageDescriptor, found bool) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	for i := range desc.Fields().Len() {
		f := desc.Fields().Get(i)
		rule := controljson.Field(f)
		value, present := fields[string(f.Name())]
		if rule.FoundOnly && !found || !present && rule.OmitEmpty {
			continue
		}
		if !present || string(value) == "null" || f.Message() != nil && !completeInputEvidence(value, f.Message(), found) {
			return false
		}
		delete(fields, string(f.Name()))
	}
	return len(fields) == 0
}

// ListSessions fetches a page of sessions from GET /v1/sessions.
func (c *Client) ListSessions(ctx context.Context, opts ListSessionsOptions) (*SessionPage, error) {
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
	var out SessionPage
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.Sessions == nil {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// CloseSession closes a session via POST /v1/sessions/{id}/close.
func (c *Client) CloseSession(ctx context.Context, sessionID, reason string) error {
	if strings.TrimSpace(sessionID) == "" {
		return ErrInvalidRequest
	}
	var body any
	if reason != "" {
		body = map[string]string{"reason": reason}
	}
	return c.doJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/close", body, nil, http.StatusNoContent)
}

// DeleteSession requests asynchronous session deletion via DELETE /v1/sessions/{id}.
// When erasure is true, ?reason=erasure is appended (requires a service token).
func (c *Client) DeleteSession(ctx context.Context, sessionID string, erasure bool) error {
	if strings.TrimSpace(sessionID) == "" {
		return ErrInvalidRequest
	}
	path := sessionPath(sessionID)
	if erasure {
		path += "?reason=erasure"
	}
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil, http.StatusAccepted)
}

// GetSessionDeletion fetches tombstone deletion status from GET /v1/sessions/{id}/deletion.
func (c *Client) GetSessionDeletion(ctx context.Context, businessLine, sessionID string) (*SessionDeletion, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, ErrInvalidRequest
	}
	path := withScope(sessionPath(sessionID)+"/deletion", businessLine, "")
	var out SessionDeletion
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.RequestedAt.IsZero() {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// ListEvents reads a page of committed public events from GET /v1/sessions/{id}/events.
func (c *Client) ListEvents(ctx context.Context, sessionID string, opts ListEventsOptions) (*EventPage, error) {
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
	path := sessionPath(sessionID) + "/events"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var raw struct {
		Events          []json.RawMessage  `json:"events"`
		NextAfter       controljson.Uint64 `json:"next_after"`
		SupersededExecs []string           `json:"superseded_execs"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &raw, http.StatusOK); err != nil {
		return nil, err
	}
	if raw.Events == nil {
		return nil, ErrInvalidResponse
	}
	events := make([]*v1.Event, 0, len(raw.Events))
	for _, item := range raw.Events {
		ev := &v1.Event{}
		if err := protojson.Unmarshal(item, ev); err != nil {
			return nil, ErrInvalidResponse
		}
		events = append(events, ev)
	}
	return &EventPage{
		Events:          events,
		NextAfter:       uint64(raw.NextAfter),
		SupersededExecs: raw.SupersededExecs,
	}, nil
}

// RespondInteraction submits a response via POST /v1/sessions/{id}/interactions/{interaction_id}/responses.
func (c *Client) RespondInteraction(ctx context.Context, sessionID, interactionID string, req InteractionResponseRequest) (*InteractionResponseReceipt, error) {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(interactionID) == "" {
		return nil, ErrInvalidRequest
	}
	path := sessionPath(sessionID) + "/interactions/" + url.PathEscape(interactionID) + "/responses"
	var out InteractionResponseReceipt
	if err := c.doJSON(ctx, http.MethodPost, path, req, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.InteractionID == "" || out.ResponseID == "" {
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
	return c.doJSON(ctx, http.MethodPost, path, nil, nil, http.StatusNoContent)
}

// CreateSchedule creates a one-shot UTC trigger via POST /v1/sessions/{id}/schedules.
func (c *Client) CreateSchedule(ctx context.Context, sessionID string, req CreateScheduleRequest) (*Schedule, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, ErrInvalidRequest
	}
	var out Schedule
	if err := c.doJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/schedules", req, &out, http.StatusCreated); err != nil {
		return nil, err
	}
	if out.ScheduleID == "" {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// ListSchedules lists active triggers via GET /v1/sessions/{id}/schedules.
func (c *Client) ListSchedules(ctx context.Context, sessionID string) ([]Schedule, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, ErrInvalidRequest
	}
	var resp struct {
		Schedules []Schedule `json:"schedules"`
	}
	if err := c.doJSON(ctx, http.MethodGet, sessionPath(sessionID)+"/schedules", nil, &resp, http.StatusOK); err != nil {
		return nil, err
	}
	if resp.Schedules == nil {
		return nil, ErrInvalidResponse
	}
	return resp.Schedules, nil
}

// CancelSchedule cancels a scheduled trigger via DELETE /v1/sessions/{id}/schedules/{schedule_id}.
func (c *Client) CancelSchedule(ctx context.Context, sessionID, scheduleID string) error {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(scheduleID) == "" {
		return ErrInvalidRequest
	}
	path := sessionPath(sessionID) + "/schedules/" + url.PathEscape(scheduleID)
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil, http.StatusNoContent)
}
