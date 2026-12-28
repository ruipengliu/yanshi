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

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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

// SessionDetail is returned by GET /v2/sessions/{id}.
type SessionDetail struct {
	SessionID    string           `json:"session_id"`
	Seq          uint64           `json:"seq"`
	BusinessLine string           `json:"business_line"`
	EndUser      string           `json:"end_user"`
	Target       SessionTargetRef `json:"target"`
	Executions   []ExecutionView  `json:"executions"`
	TimeZone     string           `json:"time_zone"`
	Closed       bool             `json:"closed"`
	Parent       *ParentRef       `json:"parent,omitempty"`
}

// SessionSummary is an entry in GET /v2/sessions.
type SessionSummary struct {
	SessionID   string     `json:"session_id"`
	EndUser     string     `json:"end_user"`
	TargetID    string     `json:"target_id"`
	CreatedAt   time.Time  `json:"created_at"`
	LastInputAt time.Time  `json:"last_input_at"`
	ClosedAt    *time.Time `json:"closed_at,omitempty"`
}

// ListSessionsOptions configures GET /v2/sessions pagination and scope filters.
type ListSessionsOptions struct {
	BusinessLine string
	EndUser      string
	Cursor       string
	Limit        int
	Order        string
}

// SessionPage is a paginated response from GET /v2/sessions.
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

// ListEventsOptions configures GET /v2/sessions/{id}/events pagination.
type ListEventsOptions struct {
	After             uint64
	Limit             int
	ExcludeSuperseded bool
}

// EventPage contains decoded public events returned by GET /v2/sessions/{id}/events.
type EventPage struct {
	Events          []*v2.Event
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

// CreateScheduleRequest creates a delayed or recurring input trigger on a session.
type CreateScheduleRequest struct {
	ScheduleID string    `json:"schedule_id,omitempty"`
	Input      string    `json:"input"`
	At         string    `json:"at,omitempty"`
	RRule      string    `json:"rrule,omitempty"`
	TimeZone   string    `json:"time_zone,omitempty"`
	Until      time.Time `json:"until,omitempty"`
}

// Schedule describes a scheduled trigger returned by /v2/sessions/{id}/schedules.
type Schedule struct {
	ScheduleID   string     `json:"schedule_id"`
	Input        string     `json:"input"`
	At           string     `json:"at,omitempty"`
	RRule        string     `json:"rrule,omitempty"`
	TimeZone     string     `json:"time_zone"`
	Until        *time.Time `json:"until,omitempty"`
	Start        time.Time  `json:"start"`
	NextDue      *time.Time `json:"next_due,omitempty"`
	NextDueLocal string     `json:"next_due_local"`
	By           string     `json:"by"`
}

// TierStatus describes an end user's active quota tier and daily limit in micro yuan.
type TierStatus struct {
	Tier        string `json:"tier"`
	LimitMicros int64  `json:"limit_micros"`
}

// QuotaPeriod describes a single quota window returned by GET /v2/quota.
type QuotaPeriod struct {
	Tier         string    `json:"tier,omitempty"`
	Scope        string    `json:"scope"`
	LimitMicros  int64     `json:"limit_micros"`
	SpentMicros  int64     `json:"spent_micros"`
	Start        time.Time `json:"start"`
	ResetsAt     time.Time `json:"resets_at"`
	Exceeded     bool      `json:"exceeded"`
	BusinessLine string    `json:"business_line"`
	EndUser      string    `json:"end_user,omitempty"`
}

// UsageQuery configures GET /v2/usage aggregation filters.
type UsageQuery struct {
	BusinessLine string
	EndUser      string
	From         string
	To           string
	GroupBy      string
}

// UsageRow is an aggregated row returned by GET /v2/usage.
type UsageRow struct {
	Key               string `json:"key"`
	Calls             int64  `json:"calls"`
	CostMicros        int64  `json:"cost_micros"`
	InputTokens       uint64 `json:"input_tokens"`
	CachedInputTokens uint64 `json:"cached_input_tokens"`
	OutputTokens      uint64 `json:"output_tokens"`
	SandboxMillis     uint64 `json:"sandbox_millis"`
}

// UsageReport is returned by GET /v2/usage.
type UsageReport struct {
	BusinessLine string     `json:"business_line"`
	EndUser      string     `json:"end_user,omitempty"`
	From         time.Time  `json:"from"`
	To           time.Time  `json:"to"`
	GroupBy      string     `json:"group_by"`
	Unit         string     `json:"unit"`
	Rows         []UsageRow `json:"rows"`
}

// RevokeSourceRequest registers or advances an external source revocation barrier.
type RevokeSourceRequest struct {
	BusinessLine  string `json:"business_line,omitempty"`
	EndUser       string `json:"end_user"`
	Kind          string `json:"kind"`
	ID            string `json:"id"`
	MinValidEpoch uint64 `json:"min_valid_epoch"`
	SessionID     string `json:"session_id,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

// RevocationRecord is the persisted source revocation barrier returned by POST /v2/revocations.
type RevocationRecord struct {
	BusinessLine  string    `json:"business_line"`
	EndUser       string    `json:"end_user"`
	Kind          string    `json:"kind"`
	ID            string    `json:"id"`
	MinValidEpoch uint64    `json:"min_valid_epoch"`
	SessionID     string    `json:"session_id,omitempty"`
	Reason        string    `json:"reason,omitempty"`
	RevokedAt     time.Time `json:"revoked_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// GetSession fetches session metadata and executions from GET /v2/sessions/{id}.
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

// ListSessions fetches a page of sessions from GET /v2/sessions.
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
	path := "/v2/sessions"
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

// CloseSession closes a session via POST /v2/sessions/{id}/close.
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

// DeleteSession requests asynchronous session deletion via DELETE /v2/sessions/{id}.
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

// GetSessionDeletion fetches tombstone deletion status from GET /v2/sessions/{id}/deletion.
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

// ListEvents reads a page of committed public events from GET /v2/sessions/{id}/events.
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
		Events          []json.RawMessage `json:"events"`
		NextAfter       uint64            `json:"next_after"`
		SupersededExecs []string          `json:"superseded_execs"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &raw, http.StatusOK); err != nil {
		return nil, err
	}
	if raw.Events == nil {
		return nil, ErrInvalidResponse
	}
	events := make([]*v2.Event, 0, len(raw.Events))
	for _, item := range raw.Events {
		ev := &v2.Event{}
		if err := protojson.Unmarshal(item, ev); err != nil {
			return nil, ErrInvalidResponse
		}
		events = append(events, ev)
	}
	return &EventPage{
		Events:          events,
		NextAfter:       raw.NextAfter,
		SupersededExecs: raw.SupersededExecs,
	}, nil
}

// RespondInteraction submits a response via POST /v2/sessions/{id}/interactions/{interaction_id}/responses.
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

// CancelEffect requests cancellation of an effect via POST /v2/sessions/{id}/effects/{effect_id}/cancel.
func (c *Client) CancelEffect(ctx context.Context, sessionID, effectID string) error {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(effectID) == "" {
		return ErrInvalidRequest
	}
	path := sessionPath(sessionID) + "/effects/" + url.PathEscape(effectID) + "/cancel"
	return c.doJSON(ctx, http.MethodPost, path, nil, nil, http.StatusNoContent)
}

// CreateSchedule creates a trigger via POST /v2/sessions/{id}/schedules.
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

// ListSchedules lists active triggers via GET /v2/sessions/{id}/schedules.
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

// CancelSchedule cancels a scheduled trigger via DELETE /v2/sessions/{id}/schedules/{schedule_id}.
func (c *Client) CancelSchedule(ctx context.Context, sessionID, scheduleID string) error {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(scheduleID) == "" {
		return ErrInvalidRequest
	}
	path := sessionPath(sessionID) + "/schedules/" + url.PathEscape(scheduleID)
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil, http.StatusNoContent)
}

// PutTier sets an end user's quota tier via PUT /v2/end_users/{id}/tier.
func (c *Client) PutTier(ctx context.Context, businessLine, endUser, tier string) (*TierStatus, error) {
	if strings.TrimSpace(endUser) == "" || strings.TrimSpace(tier) == "" {
		return nil, ErrInvalidRequest
	}
	path := "/v2/end_users/" + url.PathEscape(endUser) + "/tier"
	var out TierStatus
	if err := c.doJSON(ctx, http.MethodPut, path, map[string]string{
		"business_line": businessLine,
		"tier":          tier,
	}, &out, http.StatusOK); err != nil {
		return nil, err
	}
	return &out, nil
}

// DeleteTier clears an end user's quota tier override via DELETE /v2/end_users/{id}/tier.
func (c *Client) DeleteTier(ctx context.Context, businessLine, endUser string) (*TierStatus, error) {
	if strings.TrimSpace(endUser) == "" {
		return nil, ErrInvalidRequest
	}
	path := withScope("/v2/end_users/"+url.PathEscape(endUser)+"/tier", businessLine, "")
	var out TierStatus
	if err := c.doJSON(ctx, http.MethodDelete, path, nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetQuota retrieves active quota periods from GET /v2/quota.
func (c *Client) GetQuota(ctx context.Context, businessLine, endUser string) ([]QuotaPeriod, error) {
	path := withScope("/v2/quota", businessLine, endUser)
	var resp struct {
		Periods []QuotaPeriod `json:"periods"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp, http.StatusOK); err != nil {
		return nil, err
	}
	if resp.Periods == nil {
		return nil, ErrInvalidResponse
	}
	return resp.Periods, nil
}

// GetUsage retrieves aggregated usage metrics from GET /v2/usage.
func (c *Client) GetUsage(ctx context.Context, query UsageQuery) (*UsageReport, error) {
	q := url.Values{}
	if query.BusinessLine != "" {
		q.Set("business_line", query.BusinessLine)
	}
	if query.EndUser != "" {
		q.Set("end_user", query.EndUser)
	}
	if query.From != "" {
		q.Set("from", query.From)
	}
	if query.To != "" {
		q.Set("to", query.To)
	}
	if query.GroupBy != "" {
		q.Set("group_by", query.GroupBy)
	}
	path := "/v2/usage"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var out UsageReport
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.Rows == nil {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// RevokeSource registers or advances a source revocation barrier via POST /v2/revocations.
func (c *Client) RevokeSource(ctx context.Context, req RevokeSourceRequest) (*RevocationRecord, error) {
	var out RevocationRecord
	if err := c.doJSON(ctx, http.MethodPost, "/v2/revocations", req, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.Kind == "" || out.ID == "" {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}
