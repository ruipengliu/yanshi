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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

const MaxHTTPBody = 8 << 20

type DecideHandler interface {
	HandleDecide(context.Context, *v1.DecideRequest) (*v1.Proposal, error)
}

// Decider 接收内核提供的事实并返回由内核裁决的提案。
type Decider = DecideHandler

const (
	TierL0Mediated     = "TIER_L0_MEDIATED"
	TierStepCheckpoint = "TIER_STEP_CHECKPOINT"
)

type DecideFunc func(context.Context, *v1.DecideRequest) (*v1.Proposal, error)

func (f DecideFunc) HandleDecide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return f(ctx, req)
}

// ValidateDecide 验证修订绑定以及事实窗口。强制约束由适配入口逐条校验。
func ValidateDecide(req *v1.DecideRequest) error {
	if req.GetSessionId() == "" || req.GetExecId() == "" || req.GetBizVersion() == "" || req.GetExecEpoch() == 0 ||
		req.GetConsumedSeq() > req.GetFactsThrough() ||
		(req.GetExactSnapshotArtifactRef() != "" && len(req.GetExactSnapshot()) != 0) ||
		len(req.GetExactSnapshot()) > MaxExactSnapshotBytes {
		return errors.New("invalid decide envelope")
	}
	// 按原始序号合并可见事实和重答区间。每步必须恰好接上前一个序号，
	// 不逐项展开区间，也不允许未声明的空洞、重复或乱序。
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

func CheckMandatory(req *v1.DecideRequest, validate v1.MandatoryValidator) error {
	for _, fact := range req.GetNewFacts() {
		for _, c := range fact.GetEnvelope().GetMandatory() {
			if c.GetKind() == "" || c.GetVersion() == 0 || validate == nil || !validate(c) {
				return errors.New("unsupported mandatory fact constraint")
			}
		}
	}
	return nil
}

func CheckBinding(req *v1.DecideRequest, proposal *v1.Proposal) error {
	if proposal.GetExecId() != req.GetExecId() || proposal.GetExecEpoch() != req.GetExecEpoch() ||
		proposal.GetExpectedStateRev() != req.GetStateRev() || proposal.GetConsumedSeq() < req.GetConsumedSeq() ||
		proposal.GetConsumedSeq() > req.GetFactsThrough() {
		return errors.New("proposal does not match the decision request")
	}
	return nil
}

// HTTPHandler 处理单步请求。部署方可用中间件绑定调用方身份。
func HTTPHandler(handler DecideHandler, mandatory v1.MandatoryValidator) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxHTTPBody))
		req := &v1.DecideRequest{}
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
			_, err = v1.DecodeProposalJSON(raw, mandatory)
		}
		if err != nil || CheckBinding(req, p) != nil {
			http.Error(w, "invalid decision", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	})
}

// NegotiateHandler 按 v2 线协议协商保证等级及双方理解的强制约束。
func NegotiateHandler(guaranteeTier string, supportedMandatory ...string) http.Handler {
	mandatory := slices.Clone(supportedMandatory)
	semantics := []string{"strict_proposal_json", "effect_intents", "durable_control"}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		req := &v1.NegotiateRequest{}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil || protojson.Unmarshal(raw, req) != nil {
			http.Error(w, "invalid negotiation request", http.StatusBadRequest)
			return
		}
		out := &v1.NegotiateResponse{ProtocolMajor: 2, GuaranteeTier: guaranteeTier}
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

// NewServerMux 提供受 L0 裁决的入口 B。需要在协商中声明约束的 Decider
// 可实现 SupportedMandatoryKinds，实际约束仍逐条交给 mandatory 验证。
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
	var kinds []string
	if supporter, ok := decider.(interface{ SupportedMandatoryKinds() []string }); ok && mandatory != nil {
		kinds = supporter.SupportedMandatoryKinds()
	}
	mux.Handle("POST /v1/l1/negotiate", protected(NegotiateHandler(TierL0Mediated, kinds...)))
	mux.Handle("POST /v1/l1/decide", protected(HTTPHandler(decider, mandatory)))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

type Client struct {
	// URL 为服务根地址。DecidePath 为空时使用 /v1/l1/decide。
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
	if err := CheckMandatory(req, c.Mandatory); err != nil {
		return nil, err
	}
	path := c.DecidePath
	if path == "" {
		path = "/v1/l1/decide"
	}
	raw, _, err := c.exchange(ctx, http.MethodPost, path, req)
	if err != nil {
		return nil, err
	}
	p, err := v1.DecodeProposalJSON(raw, c.Mandatory)
	if err != nil {
		return nil, err
	}
	if err := CheckBinding(req, p); err != nil {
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
	return req, CheckMandatory(req, c.Mandatory)
}

// Submit 使用调用方原有的提案。丢回包后调用方可重复提交同一提案。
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
