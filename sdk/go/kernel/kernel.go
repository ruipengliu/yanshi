// Package kernel provides a lightweight public Go SDK (Go 1.24+, zero server dependencies)
// for integrating external services with a pure-L0 Yanshi kernel:
//   - DeciderHandler implements /negotiate and /decide (unary JSON Proposal and streaming application/x-ndjson drafts)
//   - CallPrepareHandler implements POST /v2/call/prepare for cross-process realtime calls
//   - Client manages sessions, inputs, target discovery, consents, cross-line grants, and end-user erasure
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

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const (
	ContentTypeJSON       = "application/json"
	ContentTypeNDJSON     = "application/x-ndjson"
	MaxBodyBytes          = 8 << 20
	MaxExactSnapshotBytes = 64 << 10
	ProtocolMajor         = 2
	ProtocolMinor         = 0
	TierL0Mediated        = "TIER_L0_MEDIATED"
	TierStepCheckpoint    = "TIER_STEP_CHECKPOINT"
)

var defaultRequiredSemantics = []string{
	"strict_proposal_json",
	"effect_intents",
	"durable_control",
}

// DraftWriter streams incremental text and reasoning deltas before a remote Decider returns its final Proposal.
// The kernel worker assigns stream generations, enforces disclosure gates, and emits StreamCancelled signals.
type DraftWriter interface {
	SendDelta(text, reasoning string) error
}

// DeciderFunc handles a non-streaming execution decision request.
type DeciderFunc func(ctx context.Context, req *v2.DecideRequest) (*v2.Proposal, error)

// StreamingDeciderFunc handles an execution decision request with optional draft streaming.
type StreamingDeciderFunc func(ctx context.Context, req *v2.DecideRequest, draft DraftWriter) (*v2.Proposal, error)

// DeciderHandler exposes /negotiate and /decide endpoints conforming to the L0 v2 wire contract.
type DeciderHandler struct {
	GuaranteeTier           string
	RequiredSemantics       []string
	SupportedMandatoryKinds []string
	// Mandatory validates mandatory constraints on incoming facts and outgoing proposals.
	// When nil, any mandatory constraint is rejected fail-closed.
	Mandatory v2.MandatoryValidator
	Decide    StreamingDeciderFunc
}

// Handler returns an http.Handler mounting POST /negotiate and POST /decide.
func (h DeciderHandler) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /negotiate", h.handleNegotiate)
	mux.HandleFunc("POST /decide", h.handleDecide)
	return mux
}

func knownTier(tier string) bool {
	return tier == TierL0Mediated || tier == TierStepCheckpoint
}

func supports(have, needed []string) bool {
	seen := make(map[string]bool, len(needed))
	for _, name := range needed {
		if name == "" || seen[name] || !slices.Contains(have, name) {
			return false
		}
		seen[name] = true
	}
	return true
}

func (h DeciderHandler) handleNegotiate(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil || len(raw) > MaxBodyBytes {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	var req v2.NegotiateRequest
	if err := protojson.Unmarshal(raw, &req); err != nil {
		http.Error(w, "invalid negotiate request", http.StatusBadRequest)
		return
	}
	tier := h.GuaranteeTier
	if tier == "" {
		tier = TierL0Mediated
	}
	semantics := h.RequiredSemantics
	if len(semantics) == 0 {
		semantics = defaultRequiredSemantics
	}
	resp := &v2.NegotiateResponse{
		ProtocolMajor: ProtocolMajor,
		ProtocolMinor: ProtocolMinor,
		GuaranteeTier: tier,
	}
	switch {
	case req.GetProtocolMajor() != ProtocolMajor:
		resp.RejectionCode = "unsupported_protocol"
	case !knownTier(tier) || (req.GetGuaranteeTier() != "" && req.GetGuaranteeTier() != tier):
		resp.RejectionCode = "unsupported_guarantee_tier"
	case !supports(semantics, req.GetRequiredSemantics()):
		resp.RejectionCode = "unsupported_required_semantics"
	case !supports(h.SupportedMandatoryKinds, h.SupportedMandatoryKinds) ||
		!supports(req.GetSupportedMandatoryKinds(), h.SupportedMandatoryKinds) ||
		!supports(h.SupportedMandatoryKinds, req.GetSupportedMandatoryKinds()):
		resp.RejectionCode = "unsupported_mandatory_kinds"
	default:
		resp.ProtocolMinor = min(req.GetProtocolMinor(), ProtocolMinor)
		resp.RequiredSemantics = slices.Clone(req.GetRequiredSemantics())
		resp.SupportedMandatoryKinds = slices.Clone(h.SupportedMandatoryKinds)
	}
	b, err := protojson.Marshal(resp)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", ContentTypeJSON)
	if resp.GetRejectionCode() != "" {
		w.WriteHeader(http.StatusUnprocessableEntity)
	}
	_, _ = w.Write(b)
}

// validateDecide 校验决策请求信封与事实窗口连续性（与内核 decider.ValidateDecide 保持一致）。
func validateDecide(req *v2.DecideRequest) error {
	if req.GetSessionId() == "" || req.GetExecId() == "" || req.GetBizVersion() == "" || req.GetExecEpoch() == 0 ||
		req.GetConsumedSeq() > req.GetFactsThrough() ||
		(req.GetExactSnapshotArtifactRef() != "" && len(req.GetExactSnapshot()) != 0) ||
		len(req.GetExactSnapshot()) > MaxExactSnapshotBytes {
		return errors.New("invalid decide envelope")
	}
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

func checkMandatory(req *v2.DecideRequest, validate v2.MandatoryValidator) error {
	for _, fact := range req.GetNewFacts() {
		for _, c := range fact.GetEnvelope().GetMandatory() {
			if c.GetKind() == "" || c.GetVersion() == 0 || validate == nil || !validate(c) {
				return errors.New("unsupported mandatory fact constraint")
			}
		}
	}
	return nil
}

func checkBinding(req *v2.DecideRequest, proposal *v2.Proposal) error {
	if proposal.GetExecId() != req.GetExecId() || proposal.GetExecEpoch() != req.GetExecEpoch() ||
		proposal.GetExpectedStateRev() != req.GetStateRev() || proposal.GetConsumedSeq() < req.GetConsumedSeq() ||
		proposal.GetConsumedSeq() > req.GetFactsThrough() {
		return errors.New("proposal does not match the decision request")
	}
	return nil
}

func (h DeciderHandler) handleDecide(w http.ResponseWriter, r *http.Request) {
	if h.Decide == nil {
		http.Error(w, "decider not configured", http.StatusNotImplemented)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil || len(raw) > MaxBodyBytes {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	var req v2.DecideRequest
	if err := protojson.Unmarshal(raw, &req); err != nil {
		http.Error(w, "invalid decide request", http.StatusBadRequest)
		return
	}
	if err := validateDecide(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := checkMandatory(&req, h.Mandatory); err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	wantsNDJSON := strings.Contains(r.Header.Get("Accept"), ContentTypeNDJSON)
	flusher, _ := w.(http.Flusher)
	var wroteHeader bool
	dw := &ndjsonDraftWriter{
		enabled: wantsNDJSON,
		writeLine: func(b []byte) error {
			if !wroteHeader {
				w.Header().Set("Content-Type", ContentTypeNDJSON)
				w.WriteHeader(http.StatusOK)
				wroteHeader = true
			}
			if _, err := w.Write(b); err != nil {
				return err
			}
			if flusher != nil {
				flusher.Flush()
			}
			return nil
		},
	}
	prop, err := h.Decide(r.Context(), &req, dw)
	if err != nil {
		if !wroteHeader {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	if prop == nil {
		if !wroteHeader {
			http.Error(w, "empty proposal", http.StatusInternalServerError)
		}
		return
	}
	propBytes, err := protojson.Marshal(prop)
	if err != nil {
		if !wroteHeader {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	decoded, err := v2.DecodeProposalJSON(propBytes, h.Mandatory)
	if err == nil {
		err = checkBinding(&req, decoded)
	}
	if err != nil {
		if !wroteHeader {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	if wantsNDJSON && wroteHeader {
		var buf bytes.Buffer
		buf.WriteString(`{"proposal":`)
		buf.Write(propBytes)
		buf.WriteString("}\n")
		_, _ = w.Write(buf.Bytes())
		if flusher != nil {
			flusher.Flush()
		}
		return
	}
	w.Header().Set("Content-Type", ContentTypeJSON)
	_, _ = w.Write(propBytes)
}

type ndjsonDraftWriter struct {
	enabled   bool
	writeLine func([]byte) error
}

func (d *ndjsonDraftWriter) SendDelta(text, reasoning string) error {
	if !d.enabled || (text == "" && reasoning == "") {
		return nil
	}
	line, err := json.Marshal(struct {
		Delta struct {
			Text      string `json:"text,omitempty"`
			Reasoning string `json:"reasoning,omitempty"`
		} `json:"delta"`
	}{
		Delta: struct {
			Text      string `json:"text,omitempty"`
			Reasoning string `json:"reasoning,omitempty"`
		}{Text: text, Reasoning: reasoning},
	})
	if err != nil {
		return err
	}
	return d.writeLine(append(line, '\n'))
}

// NewOutputIntent builds an EFFECT_KIND_OUTPUT intent with a valid RFC 8785 JCS SHA-256 digest and SafetyProjection.
func NewOutputIntent(intentID, recipient, text, speechText string) (*v2.EffectIntent, error) {
	if intentID == "" || recipient == "" || text == "" {
		return nil, errors.New("sdk/go/kernel: intentID, recipient, and text are required")
	}
	payload := map[string]string{"text": text}
	texts := []string{text}
	if speechText != "" {
		payload["speech_text"] = speechText
		if speechText != text {
			texts = append(texts, speechText)
		}
	}
	params, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	sha, err := jcs.ParamsSHA256(params)
	if err != nil {
		return nil, err
	}
	return &v2.EffectIntent{
		IntentId:          intentID,
		Kind:              v2.EffectKind_EFFECT_KIND_OUTPUT,
		CapabilityId:      "output",
		CapabilityVersion: "v1",
		Recipient:         recipient,
		Resource:          "output://" + recipient + "/" + intentID,
		ParamsJson:        params,
		SafetyProjection: &v2.SafetyProjection{
			Recipient:     recipient,
			PayloadSha256: sha,
			Texts:         texts,
		},
	}, nil
}

// CallPrepareHandler wraps a call-preparation callback as a POST /v2/call/prepare HTTP handler.
func CallPrepareHandler(fn func(context.Context, *v2.PrepareCallRequest) (*v2.PrepareCallResponse, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
		if err != nil || len(raw) > MaxBodyBytes {
			http.Error(w, "invalid body", http.StatusBadRequest)
			return
		}
		var req v2.PrepareCallRequest
		if err := protojson.Unmarshal(raw, &req); err != nil {
			http.Error(w, "invalid prepare call request", http.StatusBadRequest)
			return
		}
		resp, err := fn(r.Context(), &req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		b, err := protojson.Marshal(resp)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", ContentTypeJSON)
		_, _ = w.Write(b)
	})
}

// Client is a lightweight HTTP client targeting the Yanshi v2 gateway.
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

type CreateSessionRequest struct {
	BusinessLine  string `json:"business_line,omitempty"`
	EndUser       string `json:"end_user,omitempty"`
	TargetID      string `json:"target_id"`
	TargetVersion string `json:"target_version,omitempty"`
}

type SessionResponse struct {
	SessionID string `json:"session_id"`
}

type SubmitInputResponse struct {
	ExecID string `json:"exec_id"`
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

func (c *Client) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

func (c *Client) doJSON(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", ContentTypeJSON)
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxBodyBytes))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("kernel http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}

func (c *Client) ListTargets(ctx context.Context, businessLine string) ([]TargetSummary, error) {
	path := "/v2/targets"
	if businessLine != "" {
		path += "?business_line=" + url.QueryEscape(businessLine)
	}
	var resp struct {
		Targets []TargetSummary `json:"targets"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Targets, nil
}

func (c *Client) CreateSession(ctx context.Context, req CreateSessionRequest) (string, error) {
	var resp SessionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v2/sessions", req, &resp); err != nil {
		return "", err
	}
	return resp.SessionID, nil
}

func (c *Client) SubmitText(ctx context.Context, sessionID, text string) (string, error) {
	var resp SubmitInputResponse
	err := c.doJSON(ctx, http.MethodPost, "/v2/sessions/"+url.PathEscape(sessionID)+"/inputs", map[string]any{
		"text": text,
	}, &resp)
	return resp.ExecID, err
}

func (c *Client) CreateGrant(ctx context.Context, businessLine, endUser, toLine string, scopes []string, expiresAt *time.Time) (*Grant, error) {
	var resp Grant
	err := c.doJSON(ctx, http.MethodPost, "/v2/grants", map[string]any{
		"business_line": businessLine,
		"end_user":      endUser,
		"to_line":       toLine,
		"scopes":        scopes,
		"expires_at":    expiresAt,
	}, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) ListGrants(ctx context.Context, businessLine, endUser string) ([]Grant, error) {
	q := url.Values{}
	if businessLine != "" {
		q.Set("business_line", businessLine)
	}
	if endUser != "" {
		q.Set("end_user", endUser)
	}
	path := "/v2/grants"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var resp struct {
		Grants []Grant `json:"grants"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Grants, nil
}

func (c *Client) RevokeGrant(ctx context.Context, businessLine, endUser, grantID string) error {
	q := url.Values{}
	if businessLine != "" {
		q.Set("business_line", businessLine)
	}
	if endUser != "" {
		q.Set("end_user", endUser)
	}
	path := "/v2/grants/" + url.PathEscape(grantID)
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil)
}

func (c *Client) PutConsent(ctx context.Context, businessLine, endUser, kind string) error {
	path := "/v2/end_users/" + url.PathEscape(endUser) + "/consents/" + url.PathEscape(kind)
	if businessLine != "" {
		path += "?business_line=" + url.QueryEscape(businessLine)
	}
	return c.doJSON(ctx, http.MethodPut, path, nil, nil)
}

func (c *Client) DeleteConsent(ctx context.Context, businessLine, endUser, kind string) error {
	path := "/v2/end_users/" + url.PathEscape(endUser) + "/consents/" + url.PathEscape(kind)
	if businessLine != "" {
		path += "?business_line=" + url.QueryEscape(businessLine)
	}
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil)
}

func (c *Client) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	path := "/v2/end_users/" + url.PathEscape(endUser)
	if businessLine != "" {
		path += "?business_line=" + url.QueryEscape(businessLine)
	}
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil)
}
