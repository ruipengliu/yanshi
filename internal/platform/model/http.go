package model

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// defaultProviderClient 是调用模型的 HTTP 客户端。http.DefaultClient 没有建连与等待响应头的时限，且每个主机只保留
// 2 个空闲连接：并发的流式调用多了，每次都要重新握手。整次调用的时限由 model.Guard 控制，这里不设。
var defaultProviderClient = &http.Client{Transport: &http.Transport{
	Proxy:                 http.ProxyFromEnvironment,
	DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	TLSHandshakeTimeout:   10 * time.Second,
	ResponseHeaderTimeout: 2 * time.Minute,
	MaxIdleConns:          1024,
	MaxIdleConnsPerHost:   256,
	IdleConnTimeout:       90 * time.Second,
	ForceAttemptHTTP2:     true,
}}

// HTTPEndpoint 固定配置的目的端。每次调用只能指定该端点下的资源，不能改写主机。
type HTTPEndpoint struct {
	BaseURL string
	Client  *http.Client
}

// Post 在同一处组装、核验和发送请求，保留查询串与注入的传输和超时。
func (e HTTPEndpoint) Post(ctx context.Context, path, modelID string, headers http.Header, body io.Reader) (*http.Response, error) {
	base, err := url.Parse(e.BaseURL)
	if err != nil || base.Hostname() == "" || (base.Scheme != "http" && base.Scheme != "https") {
		return nil, errors.New("invalid model endpoint")
	}
	resource, err := url.ParseRequestURI(path)
	if err != nil || !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") {
		return nil, errors.New("invalid model resource")
	}
	// 保留路径段中转义的斜杠。不能让查询串中的认证材料变成路径的一部分。
	base.RawPath = strings.TrimRight(base.EscapedPath(), "/") + resource.EscapedPath()
	base.Path, err = url.PathUnescape(base.RawPath)
	if err != nil {
		return nil, errors.New("invalid model path")
	}
	query, err := url.ParseQuery(base.RawQuery)
	if err != nil {
		return nil, errors.New("invalid model endpoint query")
	}
	if resource.RawQuery != "" {
		options, err := url.ParseQuery(resource.RawQuery)
		if err != nil {
			return nil, errors.New("invalid model resource query")
		}
		for k, v := range options {
			query[k] = v
		}
		base.RawQuery = query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.String(), body)
	if err != nil {
		return nil, errors.New("invalid model request")
	}
	if headers != nil {
		req.Header = headers.Clone()
	}
	// 调用链控制每次重试，不能由 HTTP 客户端自行重放正文。
	req.GetBody = nil
	c := e.Client
	if c == nil {
		c = defaultProviderClient
	}
	protected := *c
	transport := c.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	protected.Transport = noRedirectTransport{base: transport}
	resp, err := protected.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			clean := *urlErr
			address := *req.URL
			address.User, address.RawQuery, address.ForceQuery, address.Fragment, address.RawFragment = nil, "", false, "", ""
			clean.URL = address.String()
			clean.Err = &transportFailure{cause: urlErr.Err}
			return nil, &clean
		}
		return nil, &transportFailure{cause: err}
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		_ = resp.Body.Close()
		return nil, &ProviderError{Model: modelID, Status: resp.StatusCode}
	}
	return resp, nil
}

// 注入的传输层可能在错误中回显凭据。保留原始错误链与超时分类，禁止直接展示正文。
type transportFailure struct{ cause error }

func (e *transportFailure) Error() string { return "model transport failed" }
func (e *transportFailure) Unwrap() error { return e.cause }
func (e *transportFailure) Timeout() bool {
	t, ok := e.cause.(interface{ Timeout() bool })
	return ok && t.Timeout()
}

type noRedirectTransport struct {
	base http.RoundTripper
}

func (t noRedirectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err == nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		// Client 在调用 CheckRedirect 前解析 Location，坏地址可能被写进错误。
		resp.Header.Del("Location")
	}
	return resp, err
}
