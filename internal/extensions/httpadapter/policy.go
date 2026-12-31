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

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

const (
	defaultPolicyTimeout  = 3 * time.Second
	maxPolicyRespBytes    = 64 << 10
	policyTokenHeaderName = "Authorization"
)

// ErrPolicyHook 表示外部策略钩子返回异常、超时或无效响应（调用方须安全失败）。
var ErrPolicyHook = tracing.NewError("policy_hook_failed", "httpadapter: policy hook failed")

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

// PolicyClient 通过有界 HTTP POST 实现统一的 Fail-Closed spi/policy.Evaluator（零 PII、仅允许单调收紧）。
type PolicyClient struct {
	endpoint string
	token    string
	http     *http.Client
}

var _ spipolicy.Evaluator = (*PolicyClient)(nil)

// NewPolicyClient 构造统一外部策略 HTTP 客户端。
func NewPolicyClient(endpointURL, token string, timeout time.Duration, client *http.Client) (*PolicyClient, error) {
	clean, err := validatePolicyURL(endpointURL)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = defaultPolicyTimeout
	}
	return &PolicyClient{
		endpoint: clean,
		token:    strings.TrimSpace(token),
		http:     newPolicyHTTPClient(timeout, client),
	}, nil
}

type policyEvalRequest struct {
	Stage            spipolicy.Stage `json:"stage"`
	BusinessLine     string          `json:"business_line"`
	SessionID        string          `json:"session_id,omitempty"`
	ExitKind         string          `json:"exit_kind,omitempty"`
	Destination      string          `json:"destination,omitempty"`
	Resource         string          `json:"resource,omitempty"`
	Labels           []string        `json:"labels,omitempty"`
	Untrusted        bool            `json:"untrusted,omitempty"`
	LocalDestination bool            `json:"local_destination,omitempty"`
	BaseAllow        bool            `json:"base_allow"`
	BaseApproval     bool            `json:"base_require_approval"`
}

type policyEvalResponse struct {
	Allow           bool     `json:"allow"`
	RequireApproval bool     `json:"require_approval"`
	Reason          string   `json:"reason,omitempty"`
	AddLabels       []string `json:"add_labels,omitempty"`
}

// Evaluate 请求外部策略服务并严格校验其仅执行单调收紧，绝不发送 EndUser 或正文内容。
func (c *PolicyClient) Evaluate(ctx context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	payload, err := json.Marshal(policyEvalRequest{
		Stage:            req.Stage,
		BusinessLine:     req.Tenant.BusinessLine,
		SessionID:        req.SessionID,
		ExitKind:         req.ExitKind,
		Destination:      req.Destination,
		Resource:         req.Resource,
		Labels:           req.Labels,
		Untrusted:        req.Untrusted,
		LocalDestination: req.LocalDestination,
		BaseAllow:        base.Allow,
		BaseApproval:     base.RequireApproval,
	})
	if err != nil {
		return spipolicy.Decision{Allow: false}, fmt.Errorf("%w: marshal request", ErrPolicyHook)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return spipolicy.Decision{Allow: false}, fmt.Errorf("%w: build request", ErrPolicyHook)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		httpReq.Header.Set(policyTokenHeaderName, "Bearer "+c.token)
	}
	tracing.InjectHTTP(ctx, httpReq.Header)
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return spipolicy.Decision{Allow: false}, fmt.Errorf("%w: %w: upstream error", ErrPolicyHook, spipolicy.ErrUnavailable)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode >= http.StatusInternalServerError || resp.StatusCode == http.StatusTooManyRequests {
			return spipolicy.Decision{Allow: false}, fmt.Errorf("%w: %w: status %d", ErrPolicyHook, spipolicy.ErrUnavailable, resp.StatusCode)
		}
		return spipolicy.Decision{Allow: false}, fmt.Errorf("%w: status %d", ErrPolicyHook, resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPolicyRespBytes+1))
	if err != nil || len(raw) > maxPolicyRespBytes {
		return spipolicy.Decision{Allow: false}, fmt.Errorf("%w: response unreadable or too large", ErrPolicyHook)
	}
	var out policyEvalResponse
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil {
		return spipolicy.Decision{Allow: false}, fmt.Errorf("%w: invalid response json", ErrPolicyHook)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return spipolicy.Decision{Allow: false}, fmt.Errorf("%w: trailing response json", ErrPolicyHook)
	}
	// 非 StageRelay 时外部策略不得放宽基线决策。
	if req.Stage != spipolicy.StageRelay && ((!base.Allow && out.Allow) || (base.RequireApproval && !out.RequireApproval && out.Allow)) {
		return spipolicy.Decision{Allow: false}, fmt.Errorf("%w: hook attempted to weaken decision", ErrPolicyHook)
	}
	return spipolicy.Decision{
		Allow:           out.Allow,
		RequireApproval: base.RequireApproval || out.RequireApproval,
		Reason:          out.Reason,
		Labels:          append(append([]string(nil), base.Labels...), out.AddLabels...),
	}, nil
}
