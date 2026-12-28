package httpadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	defaultPolicyTimeout  = 3 * time.Second
	maxPolicyRespBytes    = 64 << 10
	defaultRelayTimeout   = 2 * time.Second
	policyTokenHeaderName = "Authorization"
)

var (
	// ErrPolicyHook 表示外部披露或转发策略钩子返回异常、超时或无效响应（调用方须安全失败）。
	ErrPolicyHook = tracing.NewError("policy_hook_failed", "httpadapter: policy hook failed")
)

func validatePolicyURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || strings.ContainsAny(raw, "?#\\") {
		return "", fmt.Errorf("httpadapter: invalid policy webhook URL")
	}
	return raw, nil
}

func newPolicyHTTPClient(timeout time.Duration, base *http.Client) *http.Client {
	h := http.Client{Timeout: timeout}
	if base != nil {
		h = *base
		if h.Timeout == 0 {
			h.Timeout = timeout
		}
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &h
}

// DisclosureHookClient 通过 HTTP POST 调用外部风控披露钩子（零 PII、仅允许单调收紧、失败即拒绝）。
type DisclosureHookClient struct {
	endpoint string
	token    string
	http     *http.Client
}

var _ policy.RiskHook = (*DisclosureHookClient)(nil)

// NewDisclosureHookClient 构造披露策略 HTTP 钩子客户端。
func NewDisclosureHookClient(endpointURL, token string, timeout time.Duration, client *http.Client) (*DisclosureHookClient, error) {
	clean, err := validatePolicyURL(endpointURL)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = defaultPolicyTimeout
	}
	return &DisclosureHookClient{
		endpoint: clean,
		token:    strings.TrimSpace(token),
		http:     newPolicyHTTPClient(timeout, client),
	}, nil
}

type disclosureHookRequest struct {
	Exit                    uint8    `json:"exit"`
	SessionID               string   `json:"session_id"`
	BusinessLine            string   `json:"business_line"`
	Destination             string   `json:"destination"`
	DestinationBusinessLine string   `json:"destination_business_line,omitempty"`
	Local                   bool     `json:"local"`
	Provenance              int32    `json:"provenance"`
	Labels                  []string `json:"labels,omitempty"`
	Decision                string   `json:"decision"`
	RequiredApproval        bool     `json:"required_approval"`
}

type disclosureHookResponse struct {
	Decision             string   `json:"decision"`
	RequiredApproval     bool     `json:"required_approval"`
	AddLabels            []string `json:"add_labels"`
	RestrictDestinations bool     `json:"restrict_destinations"`
	Destinations         []string `json:"destinations"`
}

func decisionString(d policy.Decision) string {
	switch d {
	case policy.Allow:
		return "allow"
	case policy.RequireApproval:
		return "require_approval"
	default:
		return "deny"
	}
}

func parseDecision(s string) (policy.Decision, bool) {
	switch s {
	case "allow":
		return policy.Allow, true
	case "require_approval":
		return policy.RequireApproval, true
	case "deny":
		return policy.Deny, true
	default:
		return policy.Deny, false
	}
}

// TightenDisclosure 请求外部钩子并严格校验其仅执行单调收紧，绝不发送 EndUser 或正文内容。
func (c *DisclosureHookClient) TightenDisclosure(ctx context.Context, req policy.DisclosureRequest, base policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	payload, err := json.Marshal(disclosureHookRequest{
		Exit:                    uint8(req.Exit),
		SessionID:               req.SessionID,
		BusinessLine:            req.BusinessLine,
		Destination:             req.Destination,
		DestinationBusinessLine: req.DestinationBusinessLine,
		Local:                   req.Local,
		Provenance:              int32(req.Provenance),
		Labels:                  base.Labels,
		Decision:                decisionString(base.Decision),
		RequiredApproval:        base.RequiredApproval,
	})
	if err != nil {
		return policy.DisclosureDecision{Decision: policy.Deny}, fmt.Errorf("%w: marshal request", ErrPolicyHook)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return policy.DisclosureDecision{Decision: policy.Deny}, fmt.Errorf("%w: build request", ErrPolicyHook)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		httpReq.Header.Set(policyTokenHeaderName, "Bearer "+c.token)
	}
	tracing.InjectHTTP(ctx, httpReq.Header)
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return policy.DisclosureDecision{Decision: policy.Deny}, fmt.Errorf("%w: upstream error", ErrPolicyHook)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return policy.DisclosureDecision{Decision: policy.Deny}, fmt.Errorf("%w: status %d", ErrPolicyHook, resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPolicyRespBytes+1))
	if err != nil || len(raw) > maxPolicyRespBytes {
		return policy.DisclosureDecision{Decision: policy.Deny}, fmt.Errorf("%w: response unreadable or too large", ErrPolicyHook)
	}
	var out disclosureHookResponse
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil {
		return policy.DisclosureDecision{Decision: policy.Deny}, fmt.Errorf("%w: invalid response json", ErrPolicyHook)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return policy.DisclosureDecision{Decision: policy.Deny}, fmt.Errorf("%w: trailing response json", ErrPolicyHook)
	}
	hookDecision, ok := parseDecision(out.Decision)
	if !ok {
		return policy.DisclosureDecision{Decision: policy.Deny}, fmt.Errorf("%w: unknown decision", ErrPolicyHook)
	}
	if hookDecision < base.Decision || (base.RequiredApproval && !out.RequiredApproval && hookDecision < policy.Deny) {
		return policy.DisclosureDecision{Decision: policy.Deny}, fmt.Errorf("%w: hook attempted to weaken decision", ErrPolicyHook)
	}
	tightened := policy.Tighten(base, policy.DisclosureDecision{
		Decision:             hookDecision,
		RequiredApproval:     out.RequiredApproval,
		Labels:               out.AddLabels,
		RestrictDestinations: out.RestrictDestinations,
		Destinations:         out.Destinations,
	})
	return tightened, nil
}

// RelayPolicyClient 通过有界 HTTP POST 判定跨业务线转发是否允许；任何故障均安全拒绝。
type RelayPolicyClient struct {
	endpoint string
	token    string
	timeout  time.Duration
	http     *http.Client
}

// NewRelayPolicyClient 构造跨业务线转发裁决 HTTP 客户端。
func NewRelayPolicyClient(endpointURL, token string, timeout time.Duration, client *http.Client) (*RelayPolicyClient, error) {
	clean, err := validatePolicyURL(endpointURL)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = defaultRelayTimeout
	}
	return &RelayPolicyClient{
		endpoint: clean,
		token:    strings.TrimSpace(token),
		timeout:  timeout,
		http:     newPolicyHTTPClient(timeout, client),
	}, nil
}

// AcceptRelay 返回 true 当且仅当策略服务返回 HTTP 200 且 {"allow": true}。
// 网络错误、非 200 状态或畸形响应返回 policy.ErrCheckUnavailable，由调用方退避重试而非误判为策略拒绝。
func (c *RelayPolicyClient) AcceptRelay(ctx context.Context, businessLine, destination string) (bool, error) {
	if c == nil || businessLine == "" || destination == "" {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	payload, err := json.Marshal(struct {
		BusinessLine string `json:"business_line"`
		Destination  string `json:"destination"`
	}{
		BusinessLine: businessLine,
		Destination:  destination,
	})
	if err != nil {
		return false, errors.Join(policy.ErrCheckUnavailable, ErrPolicyHook, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return false, errors.Join(policy.ErrCheckUnavailable, ErrPolicyHook, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set(policyTokenHeaderName, "Bearer "+c.token)
	}
	tracing.InjectHTTP(ctx, req.Header)
	resp, err := c.http.Do(req)
	if err != nil {
		return false, errors.Join(policy.ErrCheckUnavailable, ErrPolicyHook, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return false, errors.Join(policy.ErrCheckUnavailable, ErrPolicyHook)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPolicyRespBytes+1))
	if err != nil || len(raw) > maxPolicyRespBytes {
		return false, errors.Join(policy.ErrCheckUnavailable, ErrPolicyHook)
	}
	var out struct {
		Allow bool `json:"allow"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil {
		return false, errors.Join(policy.ErrCheckUnavailable, ErrPolicyHook)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return false, errors.Join(policy.ErrCheckUnavailable, ErrPolicyHook)
	}
	return out.Allow, nil
}
