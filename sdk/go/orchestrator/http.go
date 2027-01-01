package orchestrator

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/api/yanshi/v1/negotiation"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

const MaxHTTPBody = kernel.MaxBodyBytes

type DecideHandler interface {
	HandleDecide(context.Context, *v1.DecideRequest) (*v1.Proposal, error)
}

// StreamingDecideHandler extends DecideHandler with incremental draft streaming before returning the final proposal.
type StreamingDecideHandler interface {
	HandleDecideStream(context.Context, *v1.DecideRequest, kernel.DraftWriter) (*v1.Proposal, error)
}

// Decider receives facts from the kernel and returns a proposal for kernel adjudication.
type Decider = DecideHandler

const (
	TierL0Mediated     = negotiation.TierL0Mediated
	TierStepCheckpoint = negotiation.TierStepCheckpoint
)

type DecideFunc func(context.Context, *v1.DecideRequest) (*v1.Proposal, error)

func (f DecideFunc) HandleDecide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return f(ctx, req)
}

// StreamingDecideFunc adapts a streaming decision callback to both DecideHandler and StreamingDecideHandler.
type StreamingDecideFunc func(context.Context, *v1.DecideRequest, kernel.DraftWriter) (*v1.Proposal, error)

func (f StreamingDecideFunc) HandleDecide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return f(ctx, req, nil)
}

func (f StreamingDecideFunc) HandleDecideStream(ctx context.Context, req *v1.DecideRequest, draft kernel.DraftWriter) (*v1.Proposal, error) {
	return f(ctx, req, draft)
}

// ValidateDecide checks execution identity and the fact window.
func ValidateDecide(req *v1.DecideRequest) error { return v1.ValidateDecide(req) }

// HTTPHandler serves a unary or streaming decision endpoint using the same validation checks.
func HTTPHandler(handler DecideHandler, mandatory v1.MandatoryValidator) http.Handler {
	return unary(handler, mandatory).DecideHTTPHandler()
}

func unary(handler DecideHandler, mandatory v1.MandatoryValidator) kernel.DeciderHandler {
	h := kernel.DeciderHandler{
		Mandatory: mandatory,
		Decide: func(ctx context.Context, req *v1.DecideRequest, draft kernel.DraftWriter) (*v1.Proposal, error) {
			if sh, ok := handler.(StreamingDecideHandler); ok {
				return sh.HandleDecideStream(ctx, req, draft)
			}
			return handler.HandleDecide(ctx, req)
		},
	}
	if supporter, ok := handler.(interface{ SupportedMandatoryKinds() []string }); ok {
		h.SupportedMandatoryKinds = supporter.SupportedMandatoryKinds()
	}
	return h
}

// NegotiateHandler negotiates guarantee tier and supported mandatory constraints over the v1 wire protocol.
func NegotiateHandler(guaranteeTier string, supportedMandatory ...string) http.Handler {
	profile := negotiation.StandardProfile(guaranteeTier)
	profile.Mandatory = supportedMandatory
	return profile.HTTPHandler()
}

// NewServerMux exposes an L0-mediated Entry B server; deciders advertising mandatory constraints may implement SupportedMandatoryKinds.
func NewServerMux(decider Decider, token string, mandatory v1.MandatoryValidator) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	expected := []byte("Bearer " + token)
	protected := func(handler http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), expected) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			handler.ServeHTTP(w, r)
		})
	}
	h := unary(decider, mandatory)
	api := protected(h.Handler())
	mux.Handle("POST /negotiate", api)
	mux.Handle("POST /decide", api)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

type Client struct {
	// URL is the server root URL. DecidePath defaults to /decide when empty.
	URL        string
	DecidePath string
	HTTP       *http.Client
	Token      string
	Mandatory  v1.MandatoryValidator
}

type StatusError struct{ Status int }

func (e *StatusError) Error() string { return fmt.Sprintf("execution HTTP status %d", e.Status) }

func (c Client) HandleDecide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	if err := ValidateDecide(req); err != nil {
		return nil, err
	}
	binding := v1.BindingFor(req)
	if err := v1.ValidateFactConstraints(req, c.Mandatory); err != nil {
		return nil, err
	}
	path := c.DecidePath
	if path == "" {
		path = "/decide"
	}
	raw, _, err := c.exchange(ctx, http.MethodPost, path, req)
	if err != nil {
		return nil, err
	}
	p, err := v1.DecodeProposalJSON(raw, c.Mandatory)
	if err != nil {
		return nil, err
	}
	if err := binding.Check(p); err != nil {
		return nil, err
	}
	return p, nil
}

func (c Client) BuildDecideRequest(ctx context.Context, sessionID, execID string) (*v1.DecideRequest, error) {
	raw, _, err := c.exchange(ctx, http.MethodPost, executionPath(sessionID, execID)+"/decide", nil)
	if err != nil {
		return nil, err
	}
	req := &v1.DecideRequest{}
	if err := protojson.Unmarshal(raw, req); err != nil {
		return nil, err
	}
	if req.GetSessionId() != sessionID || req.GetExecId() != execID {
		return nil, errors.New("decision request has different execution binding")
	}
	if err := ValidateDecide(req); err != nil {
		return nil, err
	}
	return req, v1.ValidateFactConstraints(req, c.Mandatory)
}

// Submit sends the caller proposal; callers may safely replay the identical proposal after a lost response.
func (c Client) Submit(ctx context.Context, sessionID string, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
	if p == nil {
		return nil, errors.New("missing proposal")
	}
	body, err := protojson.Marshal(p)
	if err != nil {
		return nil, err
	}
	if _, err := v1.DecodeProposalJSON(body, c.Mandatory); err != nil {
		return nil, err
	}
	raw, status, err := c.exchange(ctx, http.MethodPost, executionPath(sessionID, p.GetExecId())+"/proposals", p)
	if err != nil && status != http.StatusConflict {
		return nil, err
	}
	result := &v1.SubmitProposalResponse{}
	if decodeErr := protojson.Unmarshal(raw, result); decodeErr != nil {
		return nil, errors.Join(err, decodeErr)
	}
	want := v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED
	if status == http.StatusConflict {
		want = v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT
	}
	if result.GetStatus() != want {
		return nil, errors.Join(err, errors.New("invalid proposal receipt"))
	}
	return result, err
}

func executionPath(sid, execID string) string {
	return "/v1/sessions/" + url.PathEscape(sid) + "/executions/" + url.PathEscape(execID)
}

func (c Client) exchange(ctx context.Context, method, path string, payload proto.Message) ([]byte, int, error) {
	var body []byte
	if payload != nil {
		var err error
		body, err = protojson.Marshal(payload)
		if err != nil {
			return nil, 0, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	var hc http.Client
	if c.HTTP != nil {
		hc = *c.HTTP
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := hc.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxHTTPBody+1))
	if err != nil || len(raw) > MaxHTTPBody {
		return nil, resp.StatusCode, errors.New("invalid execution response body")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return raw, resp.StatusCode, &StatusError{Status: resp.StatusCode}
	}
	return raw, resp.StatusCode, nil
}
