package kernel

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// StatusError represents a gateway rejection without exposing the response body.
type StatusError struct {
	Status int
	// Code and Reason are machine-readable classifications, empty if unavailable.
	Code   string
	Reason string
}

// IsStatus matches a gateway code and, when nonempty, its precise reason.
// Wrapped errors are supported. Missing codes never match.
func IsStatus(err error, code, reason string) bool {
	var status *StatusError
	return code != "" && errors.As(err, &status) && status != nil && status.Code == code && (reason == "" || status.Reason == reason)
}

var classification = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

func statusError(resp *http.Response) *StatusError {
	out := &StatusError{Status: resp.StatusCode}
	const limit = 4096
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	var body v1.ErrorResponse
	if err == nil && len(raw) <= limit {
		if _, canonErr := jcs.Canonicalize(raw); canonErr == nil && protojson.Unmarshal(raw, &body) == nil && classification.MatchString(body.Code) {
			out.Code = body.Code
			if classification.MatchString(body.Reason) {
				out.Reason = body.Reason
			}
		}
	}
	return out
}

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

// Client is an HTTP client targeting the Yanshi v1 gateway. Redirects are
// rejected so that credentials and mutations stay on the configured endpoint.
type Client struct {
	BaseURL string
	Token   string
	// TokenSource, if set, must supply a nonempty bearer token for each request.
	// It takes precedence over Token and must be safe for concurrent use.
	TokenSource func(context.Context) (string, error)
	HTTP        *http.Client
}

// CreateSessionRequest configures POST /v1/sessions.
type CreateSessionRequest struct {
	IdempotencyKey string
	BusinessLine   string
	EndUser        string
	TargetID       string
	TargetVersion  string
	DeleteAt       time.Time
	HiddenFromList bool
}

// SubmitInputRequest supplies text, typed content, or redo controls for POST /v1/sessions/{id}/inputs.
// Reuse InputID with identical content when retrying a submission after an ambiguous result.
type SubmitInputRequest struct {
	Text           string
	InputID        string
	Content        []*v1.ContentBlock
	Redo           bool
	ExpectedExecID string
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
	} else if token != "" && strings.TrimSpace(token) == "" {
		return nil, &CredentialError{}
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
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil, ErrInvalidResponse
		}
		return nil, statusError(resp)
	}
	return resp, nil
}

func (c *Client) doProtoJSON(ctx context.Context, method, path string, in, out proto.Message, statuses ...int) error {
	var body io.Reader
	if in != nil {
		b, err := protojson.Marshal(in)
		if err != nil {
			return ErrInvalidRequest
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
	defer func() { _ = resp.Body.Close() }()
	return readProtoJSON(resp.Body, out)
}

func readProtoJSON(body io.Reader, out proto.Message) error {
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
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return ErrInvalidResponse
	}
	if _, err := jcs.Canonicalize(trimmed); err != nil {
		return ErrInvalidResponse
	}
	if err := protojson.Unmarshal(trimmed, out); err != nil {
		proto.Reset(out)
		return ErrInvalidResponse
	}
	return nil
}

// ListTargets lists available execution targets from GET /v1/targets.
func (c *Client) ListTargets(ctx context.Context, businessLine string) ([]*v1.TargetView, error) {
	path := withScope("/v1/targets", businessLine, "")
	var resp v1.ListTargetsResponse
	if err := c.doProtoJSON(ctx, http.MethodGet, path, nil, &resp, http.StatusOK); err != nil {
		return nil, err
	}
	if resp.Targets == nil {
		return []*v1.TargetView{}, nil
	}
	return resp.Targets, nil
}

// ListNodes lists registered device nodes from GET /v1/nodes.
func (c *Client) ListNodes(ctx context.Context, businessLine, endUser string) ([]*v1.NodeView, error) {
	path := withScope("/v1/nodes", businessLine, endUser)
	var resp v1.ListNodesResponse
	if err := c.doProtoJSON(ctx, http.MethodGet, path, nil, &resp, http.StatusOK); err != nil {
		return nil, err
	}
	if resp.Nodes == nil {
		return []*v1.NodeView{}, nil
	}
	return resp.Nodes, nil
}

// CreateSession creates a session via POST /v1/sessions and returns its session ID.
func (c *Client) CreateSession(ctx context.Context, req CreateSessionRequest) (string, error) {
	wire := &v1.CreateSessionRequest{
		BusinessLine:   req.BusinessLine,
		EndUser:        req.EndUser,
		TargetId:       req.TargetID,
		TargetVersion:  req.TargetVersion,
		HiddenFromList: req.HiddenFromList,
	}
	if req.IdempotencyKey != "" {
		key := req.IdempotencyKey
		wire.IdempotencyKey = &key
	}
	if !req.DeleteAt.IsZero() {
		ts := timestamppb.New(req.DeleteAt.UTC())
		if ts.CheckValid() != nil {
			return "", ErrInvalidRequest
		}
		wire.DeleteAt = ts
	}
	var resp v1.CreateSessionResponse
	if err := c.doProtoJSON(ctx, http.MethodPost, "/v1/sessions", wire, &resp, http.StatusCreated, http.StatusOK); err != nil {
		return "", err
	}
	if strings.TrimSpace(resp.GetSessionId()) == "" {
		return "", ErrInvalidResponse
	}
	return resp.GetSessionId(), nil
}

func sessionPath(sessionID string) string {
	return "/v1/sessions/" + url.PathEscape(sessionID)
}

// NewInputID generates an opaque key. Save it before submitting and reuse it
// only for the same session and unchanged input.
func NewInputID() string {
	var key [16]byte
	rand.Read(key[:])
	return "in_" + hex.EncodeToString(key[:])
}

// SubmitInput sends a single input or redo request and verifies the gateway's acceptance receipt.
func (c *Client) SubmitInput(ctx context.Context, sessionID string, in SubmitInputRequest) (*v1.SubmitInputResponse, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, ErrInvalidRequest
	}
	for _, block := range in.Content {
		if block.GetKind() == nil {
			return nil, ErrInvalidRequest
		}
	}
	wire := &v1.SubmitInputRequest{
		Text:           in.Text,
		Content:        in.Content,
		InputId:        in.InputID,
		Redo:           in.Redo,
		ExpectedExecId: in.ExpectedExecID,
	}
	var resp v1.SubmitInputResponse
	if err := c.doProtoJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/inputs", wire, &resp, http.StatusAccepted); err != nil {
		return nil, err
	}
	if strings.TrimSpace(resp.GetExecId()) == "" {
		return nil, ErrInvalidResponse
	}
	return &resp, nil
}

// Redo requests a redo of the last execution via POST /v1/sessions/{id}/inputs.
func (c *Client) Redo(ctx context.Context, sessionID, expectedExecID, inputID string) (*v1.SubmitInputResponse, error) {
	return c.SubmitInput(ctx, sessionID, SubmitInputRequest{
		Redo:           true,
		ExpectedExecID: expectedExecID,
		InputID:        inputID,
	})
}

// InterruptExecution requests interruption and waits for the HTTP acknowledgement.
func (c *Client) InterruptExecution(ctx context.Context, sessionID, execID string) error {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(execID) == "" {
		return ErrInvalidRequest
	}
	return c.doProtoJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/executions/"+url.PathEscape(execID)+"/interrupt", nil, nil, http.StatusNoContent)
}

// DecideApproval records the caller's decision on one pending effect.
// An optional approver identity may be passed as by (at most one value).
func (c *Client) DecideApproval(ctx context.Context, sessionID, effectID string, approve bool, by ...string) error {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(effectID) == "" || len(by) > 1 {
		return ErrInvalidRequest
	}
	var approver string
	if len(by) == 1 {
		approver = by[0]
	}
	wire := &v1.DecideApprovalRequest{
		Approve: &approve,
		By:      approver,
	}
	return c.doProtoJSON(ctx, http.MethodPost, sessionPath(sessionID)+"/approvals/"+url.PathEscape(effectID), wire, nil, http.StatusNoContent)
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

// DeleteEndUser requests erasure and returns a request ID. Acceptance does not
// imply that all sessions have been erased. Use GetDeletion to check progress.
func (c *Client) DeleteEndUser(ctx context.Context, businessLine, endUser string) (string, error) {
	if strings.TrimSpace(endUser) == "" {
		return "", ErrInvalidRequest
	}
	path := withScope("/v1/end_users/"+url.PathEscape(endUser), businessLine, "")
	var resp v1.DeleteEndUserResponse
	if err := c.doProtoJSON(ctx, http.MethodDelete, path, nil, &resp, http.StatusAccepted); err != nil {
		return "", err
	}
	if strings.TrimSpace(resp.GetRequestId()) == "" {
		return "", ErrInvalidResponse
	}
	return resp.GetRequestId(), nil
}

// DeletionProgress reports the gateway's recorded per-session cleanup counts.
type DeletionProgress struct {
	RequestID string
	CreatedAt time.Time
	Sessions  int
	Completed int
	Done      bool
}

// GetDeletion checks the request ID and verifies the reported completion counts.
func (c *Client) GetDeletion(ctx context.Context, businessLine, requestID string) (DeletionProgress, error) {
	if strings.TrimSpace(requestID) == "" {
		return DeletionProgress{}, ErrInvalidRequest
	}
	path := withScope("/v1/deletions/"+url.PathEscape(requestID), businessLine, "")
	var reply v1.DeletionRequestResponse
	if err := c.doProtoJSON(ctx, http.MethodGet, path, nil, &reply, http.StatusOK); err != nil {
		return DeletionProgress{}, err
	}
	createdAt := reply.GetCreatedAt()
	if reply.GetRequestId() != requestID || createdAt == nil || !createdAt.IsValid() || createdAt.AsTime().IsZero() ||
		reply.Sessions == nil || reply.Completed == nil || reply.Done == nil ||
		*reply.Sessions > math.MaxInt32 || *reply.Completed > *reply.Sessions ||
		*reply.Done != (*reply.Completed == *reply.Sessions) {
		return DeletionProgress{}, ErrInvalidResponse
	}
	return DeletionProgress{
		RequestID: reply.GetRequestId(),
		CreatedAt: createdAt.AsTime(),
		Sessions:  int(*reply.Sessions),
		Completed: int(*reply.Completed),
		Done:      *reply.Done,
	}, nil
}
