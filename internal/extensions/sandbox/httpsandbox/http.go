// Package httpsandbox 实现面向远程沙箱控制面的 HTTP sandbox.Provider 客户端。
package httpsandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	defaultTimeout    = 60 * time.Second
	execTimeoutBuffer = 15 * time.Second
	maxJSONBytes      = 4 << 20
	maxFileCopyBytes  = 128 << 20
	sandboxTokenHdr   = "X-Yanshi-Sandbox-Token" //nolint:gosec // G101: HTTP header name, not a credential
	sandboxesPathPfx  = "/v2/sandboxes/"
)

var defaultTransport = &http.Transport{
	Proxy:               http.ProxyFromEnvironment,
	DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	TLSHandshakeTimeout: 10 * time.Second,
	MaxIdleConns:        128,
	MaxIdleConnsPerHost: 16,
	IdleConnTimeout:     90 * time.Second,
}

// Provider 通过远程 HTTP 契约驱动代码沙箱。
type Provider struct {
	base    string
	token   string
	timeout time.Duration
	http    *http.Client
}

var _ sandbox.Provider = (*Provider)(nil)

// New 构造远程 HTTP 沙箱提供方；禁用重定向并强制校验地址格式。
func New(baseURL, token string, client *http.Client) (*Provider, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || strings.ContainsAny(baseURL, "?#\\") {
		return nil, errors.New("httpsandbox: invalid base URL")
	}
	timeout := defaultTimeout
	var h http.Client
	if client != nil {
		h = *client
		if h.Timeout > 0 {
			timeout = h.Timeout
		}
	} else {
		h.Transport = defaultTransport
	}
	// 由单次请求的上下文截止时间控制超时，避免长时 Exec（最高 300s）被固定的 60s 客户端超时截断。
	h.Timeout = 0
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Provider{
		base:    strings.TrimRight(baseURL, "/"),
		token:   token,
		timeout: timeout,
		http:    &h,
	}, nil
}

func (p *Provider) withTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		d = p.timeout
	}
	if d <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}

func (p *Provider) newReq(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, p.base+path, body)
	if err != nil {
		return nil, err
	}
	if p.token != "" {
		req.Header.Set(sandboxTokenHdr, p.token)
	}
	tracing.InjectHTTP(ctx, req.Header)
	return req, nil
}

func (p *Provider) Ensure(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("httpsandbox: empty sandbox id")
	}
	ctx, cancel := p.withTimeout(ctx, p.timeout)
	defer cancel()
	req, err := p.newReq(ctx, http.MethodPost, sandboxesPathPfx+url.PathEscape(id)+"/ensure", nil)
	if err != nil {
		return err
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	return checkStatus(resp, false)
}

func (p *Provider) Exec(ctx context.Context, id string, execReq sandbox.ExecRequest) (*sandbox.ExecResult, error) {
	if strings.TrimSpace(id) == "" {
		return nil, errors.New("httpsandbox: empty sandbox id")
	}
	payload, err := json.Marshal(struct {
		Argv      []string `json:"argv"`
		Stdin     []byte   `json:"stdin,omitempty"`
		TimeoutMs int64    `json:"timeout_ms,omitempty"`
	}{
		Argv:      execReq.Argv,
		Stdin:     execReq.Stdin,
		TimeoutMs: execReq.Timeout.Milliseconds(),
	})
	if err != nil {
		return nil, err
	}
	callTimeout := p.timeout
	if execReq.Timeout > 0 {
		if want := execReq.Timeout + execTimeoutBuffer; want > callTimeout {
			callTimeout = want
		}
	}
	ctx, cancel := p.withTimeout(ctx, callTimeout)
	defer cancel()
	req, err := p.newReq(ctx, http.MethodPost, sandboxesPathPfx+url.PathEscape(id)+"/exec", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := checkStatus(resp, false); err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxJSONBytes+1))
	if err != nil || len(raw) > maxJSONBytes {
		return nil, errors.New("httpsandbox: exec response unreadable or too large")
	}
	var out sandbox.ExecResult
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("httpsandbox: decode exec response: %w", err)
	}
	return &out, nil
}

func (p *Provider) CopyIn(ctx context.Context, id, path string, r io.Reader) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("httpsandbox: empty sandbox id")
	}
	clean, err := sandbox.WorkspacePath(path)
	if err != nil {
		return err
	}
	ctx, cancel := p.withTimeout(ctx, p.timeout)
	defer cancel()
	endpoint := sandboxesPathPfx + url.PathEscape(id) + "/files?path=" + url.QueryEscape(clean)
	req, err := p.newReq(ctx, http.MethodPut, endpoint, r)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := p.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	return checkStatus(resp, false)
}

func (p *Provider) CopyOut(ctx context.Context, id, path string, w io.Writer) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("httpsandbox: empty sandbox id")
	}
	clean, err := sandbox.WorkspacePath(path)
	if err != nil {
		return err
	}
	ctx, cancel := p.withTimeout(ctx, p.timeout)
	defer cancel()
	endpoint := sandboxesPathPfx + url.PathEscape(id) + "/files?path=" + url.QueryEscape(clean)
	req, err := p.newReq(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := checkStatus(resp, false); err != nil {
		return err
	}
	n, err := io.Copy(w, io.LimitReader(resp.Body, maxFileCopyBytes+1))
	if err != nil {
		return err
	}
	if n > maxFileCopyBytes {
		return errors.New("httpsandbox: file exceeds maximum copy size")
	}
	return nil
}

func (p *Provider) ReadFile(ctx context.Context, id, path string, maxBytes int) ([]byte, bool, error) {
	if strings.TrimSpace(id) == "" {
		return nil, false, errors.New("httpsandbox: empty sandbox id")
	}
	if maxBytes < 0 {
		return nil, false, errors.New("httpsandbox: negative max bytes")
	}
	clean, err := sandbox.WorkspacePath(path)
	if err != nil {
		return nil, false, err
	}
	ctx, cancel := p.withTimeout(ctx, p.timeout)
	defer cancel()
	endpoint := sandboxesPathPfx + url.PathEscape(id) + "/files?path=" + url.QueryEscape(clean) + "&max=" + strconv.Itoa(maxBytes)
	req, err := p.newReq(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, false, err
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := checkStatus(resp, false); err != nil {
		return nil, false, err
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
	if err != nil {
		return nil, false, err
	}
	if len(raw) > maxBytes {
		return raw[:maxBytes], true, nil
	}
	return raw, false, nil
}

func (p *Provider) Stop(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("httpsandbox: empty sandbox id")
	}
	ctx, cancel := p.withTimeout(ctx, p.timeout)
	defer cancel()
	req, err := p.newReq(ctx, http.MethodPost, sandboxesPathPfx+url.PathEscape(id)+"/stop", nil)
	if err != nil {
		return err
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	return checkStatus(resp, true)
}

func (p *Provider) Destroy(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("httpsandbox: empty sandbox id")
	}
	ctx, cancel := p.withTimeout(ctx, p.timeout)
	defer cancel()
	req, err := p.newReq(ctx, http.MethodDelete, sandboxesPathPfx+url.PathEscape(id), nil)
	if err != nil {
		return err
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	return checkStatus(resp, false)
}

func checkStatus(resp *http.Response, isStop bool) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var errDoc struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	_ = json.Unmarshal(body, &errDoc)
	switch {
	case resp.StatusCode == http.StatusRequestEntityTooLarge || errDoc.Code == "workspace_too_large" || errDoc.Error == "workspace_too_large":
		return sandbox.ErrWorkspaceTooLarge
	case isStop && resp.StatusCode == http.StatusConflict:
		return sandbox.ErrStopConflict
	default:
		return fmt.Errorf("httpsandbox: remote status %d", resp.StatusCode)
	}
}
