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
	"slices"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const MaxHTTPBody = 8 << 20

type DecideHandler interface {
	HandleDecide(context.Context, *v2.DecideRequest) (*v2.Proposal, error)
}

// Decider receives facts from the kernel and returns a proposal for kernel adjudication.
type Decider = DecideHandler

const (
	TierL0Mediated     = "TIER_L0_MEDIATED"
	TierStepCheckpoint = "TIER_STEP_CHECKPOINT"
)

type DecideFunc func(context.Context, *v2.DecideRequest) (*v2.Proposal, error)

func (f DecideFunc) HandleDecide(ctx context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
	return f(ctx, req)
}

// ValidateDecide validates revision binding and fact window; mandatory constraints are checked by the adapter entry point.
func ValidateDecide(req *v2.DecideRequest) error {
	if req.GetSessionId() == "" || req.GetExecId() == "" || req.GetBizVersion() == "" || req.GetExecEpoch() == 0 ||
		req.GetConsumedSeq() > req.GetFactsThrough() ||
		(req.GetExactSnapshotArtifactRef() != "" && len(req.GetExactSnapshot()) != 0) ||
		len(req.GetExactSnapshot()) > MaxExactSnapshotBytes {
		return errors.New("invalid decide envelope")
	}
	// Merge visible facts and superseded ranges in sequence order without expanding large ranges or allowing gaps, duplicates, or reordering.
	seq, through := req.GetConsumedSeq(), req.GetFactsThrough()
	facts, hidden := req.GetNewFacts(), req.GetSupersededFacts()
	for len(facts) > 0 || len(hidden) > 0 {
		if seq >= through {
			return errors.New("decide facts exceed upper bound")
		}
		if len(hidden) > 0 && hidden[0].GetFromSeq() == seq+1 {
			end := hidden[0].GetThroughSeq()
			if end <= seq || end > through {
				return errors.New("invalid superseded fact range")
			}
			seq, hidden = end, hidden[1:]
			continue
		}
		if len(facts) == 0 || facts[0].GetSeq() != seq+1 || facts[0].GetSessionId() != req.GetSessionId() {
			return errors.New("invalid decide fact sequence")
		}
		seq, facts = seq+1, facts[1:]
	}
	if seq != through {
		return errors.New("incomplete decide fact sequence")
	}
	return nil
}

func CheckMandatory(req *v2.DecideRequest, validate v2.MandatoryValidator) error {
	for _, fact := range req.GetNewFacts() {
		for _, c := range fact.GetEnvelope().GetMandatory() {
			if c.GetKind() == "" || c.GetVersion() == 0 || validate == nil || !validate(c) {
				return errors.New("unsupported mandatory fact constraint")
			}
		}
	}
	return nil
}

func CheckBinding(req *v2.DecideRequest, proposal *v2.Proposal) error {
	if proposal.GetExecId() != req.GetExecId() || proposal.GetExecEpoch() != req.GetExecEpoch() ||
		proposal.GetExpectedStateRev() != req.GetStateRev() || proposal.GetConsumedSeq() < req.GetConsumedSeq() ||
		proposal.GetConsumedSeq() > req.GetFactsThrough() {
		return errors.New("proposal does not match the decision request")
	}
	return nil
}

// HTTPHandler handles a single decide step; deployers may wrap it with authentication middleware.
func HTTPHandler(handler DecideHandler, mandatory v2.MandatoryValidator) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxHTTPBody))
		req := &v2.DecideRequest{}
		if err != nil || protojson.Unmarshal(body, req) != nil || ValidateDecide(req) != nil || CheckMandatory(req, mandatory) != nil {
			http.Error(w, "invalid decide request", http.StatusBadRequest)
			return
		}
		p, err := handler.HandleDecide(r.Context(), req)
		if err != nil {
			http.Error(w, "decision failed", http.StatusUnprocessableEntity)
			return
		}
		raw, err := protojson.Marshal(p)
		if err == nil {
			_, err = v2.DecodeProposalJSON(raw, mandatory)
		}
		if err != nil || CheckBinding(req, p) != nil {
			http.Error(w, "invalid decision", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	})
}

// NegotiateHandler negotiates guarantee tier and supported mandatory constraints over the v2 wire protocol.
func NegotiateHandler(guaranteeTier string, supportedMandatory ...string) http.Handler {
	mandatory := slices.Clone(supportedMandatory)
	semantics := []string{"strict_proposal_json", "effect_intents", "durable_control"}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		req := &v2.NegotiateRequest{}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil || protojson.Unmarshal(raw, req) != nil {
			http.Error(w, "invalid negotiation request", http.StatusBadRequest)
			return
		}
		out := &v2.NegotiateResponse{ProtocolMajor: 2, GuaranteeTier: guaranteeTier}
		switch {
		case req.GetProtocolMajor() != 2:
			out.RejectionCode = "unsupported_protocol"
		case (guaranteeTier != TierL0Mediated && guaranteeTier != TierStepCheckpoint) ||
			(req.GetGuaranteeTier() != "" && req.GetGuaranteeTier() != guaranteeTier):
			out.RejectionCode = "unsupported_guarantee_tier"
		case !supportsNegotiation(semantics, req.GetRequiredSemantics()):
			out.RejectionCode = "unsupported_required_semantics"
		case !supportsNegotiation(mandatory, req.GetSupportedMandatoryKinds()) ||
			!supportsNegotiation(req.GetSupportedMandatoryKinds(), mandatory):
			out.RejectionCode = "unsupported_mandatory_kinds"
		default:
			out.SupportedMandatoryKinds = mandatory
			out.RequiredSemantics = req.GetRequiredSemantics()
		}
		body, err := protojson.Marshal(out)
		if err != nil {
			http.Error(w, "invalid negotiation response", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if out.GetRejectionCode() != "" {
			w.WriteHeader(http.StatusUnprocessableEntity)
		}
		_, _ = w.Write(body)
	})
}

func supportsNegotiation(have, needed []string) bool {
	seen := make(map[string]bool, len(needed))
	for _, name := range needed {
		if name == "" || seen[name] || !slices.Contains(have, name) {
			return false
		}
		seen[name] = true
	}
	return true
}

// NewServerMux exposes an L0-mediated Entry B server; deciders advertising mandatory constraints may implement SupportedMandatoryKinds.
func NewServerMux(decider Decider, token string, mandatory v2.MandatoryValidator) http.Handler {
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
	var kinds []string
	if supporter, ok := decider.(interface{ SupportedMandatoryKinds() []string }); ok && mandatory != nil {
		kinds = supporter.SupportedMandatoryKinds()
	}
	mux.Handle("POST /negotiate", protected(NegotiateHandler(TierL0Mediated, kinds...)))
	mux.Handle("POST /decide", protected(HTTPHandler(decider, mandatory)))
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
	Mandatory  v2.MandatoryValidator
}

type StatusError struct{ Status int }

func (e *StatusError) Error() string { return fmt.Sprintf("execution HTTP status %d", e.Status) }

func (c Client) HandleDecide(ctx context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
	if err := ValidateDecide(req); err != nil {
		return nil, err
	}
	if err := CheckMandatory(req, c.Mandatory); err != nil {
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
	p, err := v2.DecodeProposalJSON(raw, c.Mandatory)
	if err != nil {
		return nil, err
	}
	if err := CheckBinding(req, p); err != nil {
		return nil, err
	}
	return p, nil
}

func (c Client) BuildDecideRequest(ctx context.Context, sessionID, execID string) (*v2.DecideRequest, error) {
	raw, _, err := c.exchange(ctx, http.MethodPost, executionPath(sessionID, execID)+"/decide", nil)
	if err != nil {
		return nil, err
	}
	req := &v2.DecideRequest{}
	if err := protojson.Unmarshal(raw, req); err != nil {
		return nil, err
	}
	if req.GetSessionId() != sessionID || req.GetExecId() != execID {
		return nil, errors.New("decision request has different execution binding")
	}
	if err := ValidateDecide(req); err != nil {
		return nil, err
	}
	return req, CheckMandatory(req, c.Mandatory)
}

// Submit sends the caller proposal; callers may safely replay the identical proposal after a lost response.
func (c Client) Submit(ctx context.Context, sessionID string, p *v2.Proposal) (*v2.SubmitProposalResponse, error) {
	if p == nil {
		return nil, errors.New("missing proposal")
	}
	body, err := protojson.Marshal(p)
	if err != nil {
		return nil, err
	}
	if _, err := v2.DecodeProposalJSON(body, c.Mandatory); err != nil {
		return nil, err
	}
	raw, status, err := c.exchange(ctx, http.MethodPost, executionPath(sessionID, p.GetExecId())+"/proposals", p)
	if err != nil && status != http.StatusConflict {
		return nil, err
	}
	result := &v2.SubmitProposalResponse{}
	if decodeErr := protojson.Unmarshal(raw, result); decodeErr != nil {
		return nil, errors.Join(err, decodeErr)
	}
	want := v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED
	if status == http.StatusConflict {
		want = v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT
	}
	if result.GetStatus() != want {
		return nil, errors.Join(err, errors.New("invalid proposal receipt"))
	}
	return result, err
}

func executionPath(sid, execID string) string {
	return "/v2/sessions/" + url.PathEscape(sid) + "/executions/" + url.PathEscape(execID)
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
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxHTTPBody+1))
	if err != nil || len(raw) > MaxHTTPBody {
		return nil, resp.StatusCode, errors.New("invalid execution response body")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return raw, resp.StatusCode, &StatusError{Status: resp.StatusCode}
	}
	return raw, resp.StatusCode, nil
}
