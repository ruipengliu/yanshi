package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// StatusError represents a gateway rejection without exposing the response body.
type StatusError struct{ Status int }

func (e *StatusError) Error() string { return fmt.Sprintf("kernel HTTP status %d", e.Status) }

// ErrInvalidResponse indicates a missing, oversized or malformed success response.
var ErrInvalidResponse = errors.New("invalid kernel response")

// ErrInvalidRequest indicates an incomplete local request.
var ErrInvalidRequest = errors.New("invalid kernel request")

// TransportError indicates that the response could not be obtained or read.
// Its message omits URLs, filenames, headers and response contents.
type TransportError struct{ cause error }

func (e *TransportError) Error() string { return "kernel transport failed" }
func (e *TransportError) Unwrap() error { return e.cause }

// CredentialError masks private details from a failing token provider.
// Use errors.Is or errors.As to inspect the provider error explicitly.
type CredentialError struct{ cause error }

func (e *CredentialError) Error() string { return "kernel credentials unavailable" }
func (e *CredentialError) Unwrap() error { return e.cause }

// Client is an HTTP client targeting the Yanshi v2 gateway. Redirects are
// rejected so that credentials and mutations stay on the configured endpoint.
type Client struct {
	BaseURL string
	Token   string
	// TokenSource, if set, must supply a nonempty bearer token for each request.
	// It takes precedence over Token and must be safe for concurrent use.
	TokenSource func(context.Context) (string, error)
	HTTP        *http.Client
}

// CreateSessionRequest binds an optional idempotency key to a session creation.
type CreateSessionRequest struct {
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	BusinessLine   string `json:"business_line,omitempty"`
	EndUser        string `json:"end_user,omitempty"`
	TargetID       string `json:"target_id"`
	TargetVersion  string `json:"target_version,omitempty"`
}

type SessionResponse struct {
	SessionID string `json:"session_id"`
}

// SubmitInputRequest supplies text followed by typed content. Reuse InputID
// with the same content when retrying a submission after an ambiguous result.
type SubmitInputRequest struct {
	Text    string
	InputID string
	Content []*v2.ContentBlock
}

// SubmitInputResponse acknowledges an input, not the completion of its execution.
type SubmitInputResponse struct {
	ExecID    string `json:"exec_id"`
	Steered   bool   `json:"steered"`
	Duplicate bool   `json:"duplicate"`
}

type TargetSummary struct {
	BusinessLine          string   `json:"business_line"`
	ID                    string   `json:"id"`
	Version               string   `json:"version"`
	Default               bool     `json:"default,omitempty"`
	AllowedModels         []string `json:"allowed_models,omitempty"`
	AllowedRealtimeModels []string `json:"allowed_realtime_models,omitempty"`
	Capabilities          []string `json:"capabilities,omitempty"`
	CallSupported         bool     `json:"call_supported"`
}

type Grant struct {
	ID        string     `json:"id"`
	FromLine  string     `json:"from_line"`
	ToLine    string     `json:"to_line"`
	EndUser   string     `json:"end_user"`
	Scopes    []string   `json:"scopes"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
}

func (c *Client) request(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, body)
	if err != nil || req.URL.User != nil || req.URL.Host == "" || (req.URL.Scheme != "https" && req.URL.Scheme != "http") {
		return nil, ErrInvalidRequest
	}
	token := c.Token
	if c.TokenSource != nil {
		token, err = c.TokenSource(ctx)
		if err != nil || strings.TrimSpace(token) == "" {
			return nil, &CredentialError{cause: err}
		}
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req, nil
}

func (c *Client) send(req *http.Request, statuses ...int) (*http.Response, error) {
	base := c.HTTP
	if base == nil {
		base = http.DefaultClient
	}
	client := *base
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return nil, &TransportError{cause: err}
	}
	if !slices.Contains(statuses, resp.StatusCode) {
		resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil, ErrInvalidResponse
		}
		return nil, &StatusError{Status: resp.StatusCode}
	}
	return resp, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, in, out any, statuses ...int) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := c.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", ContentTypeJSON)
	}
	resp, err := c.send(req, statuses...)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return readJSON(resp.Body, out)
}

func readJSON(body io.Reader, out any) error {
	raw, err := io.ReadAll(io.LimitReader(body, MaxBodyBytes+1))
	if err != nil {
		return &TransportError{cause: err}
	}
	if len(raw) > MaxBodyBytes {
		return ErrInvalidResponse
	}
	if out == nil {
		if len(raw) != 0 {
			return ErrInvalidResponse
		}
		return nil
	}
	if json.Unmarshal(raw, out) != nil {
		return ErrInvalidResponse
	}
	return nil
}

func (c *Client) ListTargets(ctx context.Context, businessLine string) ([]TargetSummary, error) {
	path := withScope("/v2/targets", businessLine, "")
	var resp struct {
		Targets []TargetSummary `json:"targets"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp, http.StatusOK); err != nil {
		return nil, err
	}
	if resp.Targets == nil {
		return nil, ErrInvalidResponse
	}
	return resp.Targets, nil
}

func (c *Client) CreateSession(ctx context.Context, req CreateSessionRequest) (string, error) {
	var resp SessionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v2/sessions", req, &resp, http.StatusCreated, http.StatusOK); err != nil {
		return "", err
	}
	if strings.TrimSpace(resp.SessionID) == "" {
		return "", ErrInvalidResponse
	}
	return resp.SessionID, nil
}

func sessionPath(sessionID string) string {
	return "/v2/sessions/" + url.PathEscape(sessionID)
}

// SubmitText sends one unkeyed text input. Use SubmitInput to bind retries.
func (c *Client) SubmitText(ctx context.Context, sessionID, text string) (string, error) {
	resp, err := c.SubmitInput(ctx, sessionID, SubmitInputRequest{Text: text})
	return resp.ExecID, err
}

// SubmitInput sends a single input and verifies the gateway's acceptance receipt.
func (c *Client) SubmitInput(ctx context.Context, sessionID string, in SubmitInputRequest) (SubmitInputResponse, error) {
	var req struct {
		Text    string            `json:"text,omitempty"`
		InputID string            `json:"input_id,omitempty"`
		Content []json.RawMessage `json:"content,omitempty"`
	}
	req.Text, req.InputID = in.Text, in.InputID
	for _, block := range in.Content {
		if block.GetKind() == nil {
			return SubmitInputResponse{}, ErrInvalidRequest
		}
		raw, err := protojson.Marshal(block)
		if err != nil {
			return SubmitInputResponse{}, ErrInvalidRequest
		}
		req.Content = append(req.Content, raw)
	}
	var resp SubmitInputResponse
	if err := c.doJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/inputs", req, &resp, http.StatusAccepted); err != nil {
		return SubmitInputResponse{}, err
	}
	if strings.TrimSpace(resp.ExecID) == "" {
		return SubmitInputResponse{}, ErrInvalidResponse
	}
	return resp, nil
}

// InterruptExecution requests interruption and waits for the HTTP acknowledgement.
func (c *Client) InterruptExecution(ctx context.Context, sessionID, execID string) error {
	return c.doJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/executions/"+url.PathEscape(execID)+"/interrupt", nil, nil, http.StatusNoContent)
}

// DecideApproval records the caller's decision on one pending effect.
func (c *Client) DecideApproval(ctx context.Context, sessionID, effectID string, approve bool) error {
	return c.doJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/approvals/"+url.PathEscape(effectID), map[string]bool{"approve": approve}, nil, http.StatusNoContent)
}

func (c *Client) CreateGrant(ctx context.Context, businessLine, endUser, toLine string, scopes []string, expiresAt *time.Time) (*Grant, error) {
	var resp Grant
	err := c.doJSON(ctx, http.MethodPost, "/v2/grants", map[string]any{
		"business_line": businessLine,
		"end_user":      endUser,
		"to_line":       toLine,
		"scopes":        scopes,
		"expires_at":    expiresAt,
	}, &resp, http.StatusCreated)
	if err != nil {
		return nil, err
	}
	if resp.ID == "" {
		return nil, ErrInvalidResponse
	}
	return &resp, nil
}

func withScope(path, businessLine, endUser string) string {
	q := url.Values{}
	if businessLine != "" {
		q.Set("business_line", businessLine)
	}
	if endUser != "" {
		q.Set("end_user", endUser)
	}
	if len(q) == 0 {
		return path
	}
	return path + "?" + q.Encode()
}

func (c *Client) ListGrants(ctx context.Context, businessLine, endUser string) ([]Grant, error) {
	path := withScope("/v2/grants", businessLine, endUser)
	var resp struct {
		Grants []Grant `json:"grants"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp, http.StatusOK); err != nil {
		return nil, err
	}
	if resp.Grants == nil {
		return nil, ErrInvalidResponse
	}
	return resp.Grants, nil
}

func (c *Client) RevokeGrant(ctx context.Context, businessLine, endUser, grantID string) error {
	path := withScope("/v2/grants/"+url.PathEscape(grantID), businessLine, endUser)
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil, http.StatusNoContent)
}

func (c *Client) setConsent(ctx context.Context, method, businessLine, endUser, kind string) error {
	path := withScope("/v2/end_users/"+url.PathEscape(endUser)+"/consents/"+url.PathEscape(kind), businessLine, "")
	var status struct {
		Kind      string     `json:"kind"`
		GrantedAt *time.Time `json:"granted_at"`
	}
	if err := c.doJSON(ctx, method, path, nil, &status, http.StatusOK); err != nil {
		return err
	}
	if status.Kind == "" || status.Kind != kind || (status.GrantedAt != nil) != (method == http.MethodPut) || status.GrantedAt != nil && status.GrantedAt.IsZero() {
		return ErrInvalidResponse
	}
	return nil
}

func (c *Client) PutConsent(ctx context.Context, businessLine, endUser, kind string) error {
	return c.setConsent(ctx, http.MethodPut, businessLine, endUser, kind)
}

func (c *Client) DeleteConsent(ctx context.Context, businessLine, endUser, kind string) error {
	return c.setConsent(ctx, http.MethodDelete, businessLine, endUser, kind)
}

// DeleteEndUser requests erasure and returns a request ID. Acceptance does not
// imply that all sessions have been erased. Use GetDeletion to check progress.
func (c *Client) DeleteEndUser(ctx context.Context, businessLine, endUser string) (string, error) {
	path := withScope("/v2/end_users/"+url.PathEscape(endUser), businessLine, "")
	var resp struct {
		ID string `json:"request_id"`
	}
	if err := c.doJSON(ctx, http.MethodDelete, path, nil, &resp, http.StatusAccepted); err != nil {
		return "", err
	}
	if strings.TrimSpace(resp.ID) == "" {
		return "", ErrInvalidResponse
	}
	return resp.ID, nil
}

// DeletionProgress reports the gateway's recorded per-session cleanup counts.
type DeletionProgress struct {
	RequestID string    `json:"request_id"`
	CreatedAt time.Time `json:"created_at"`
	Sessions  int       `json:"sessions"`
	Completed int       `json:"completed"`
	Done      bool      `json:"done"`
}

// GetDeletion checks the request ID and verifies the reported completion counts.
func (c *Client) GetDeletion(ctx context.Context, businessLine, requestID string) (DeletionProgress, error) {
	path := withScope("/v2/deletions/"+url.PathEscape(requestID), businessLine, "")
	var reply struct {
		RequestID string    `json:"request_id"`
		CreatedAt time.Time `json:"created_at"`
		Sessions  *int      `json:"sessions"`
		Completed *int      `json:"completed"`
		Done      *bool     `json:"done"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &reply, http.StatusOK); err != nil {
		return DeletionProgress{}, err
	}
	if requestID == "" || reply.RequestID != requestID || reply.CreatedAt.IsZero() || reply.Sessions == nil || reply.Completed == nil || reply.Done == nil ||
		*reply.Completed < 0 || *reply.Completed > *reply.Sessions || *reply.Done != (*reply.Completed == *reply.Sessions) {
		return DeletionProgress{}, ErrInvalidResponse
	}
	return DeletionProgress{RequestID: reply.RequestID, CreatedAt: reply.CreatedAt, Sessions: *reply.Sessions, Completed: *reply.Completed, Done: *reply.Done}, nil
}
