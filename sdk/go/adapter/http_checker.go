package adapter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// HTTPExecutionChecker consumes deliveries through a configured gateway.
type HTTPExecutionChecker struct {
	endpoint, token string
	client          http.Client
}

var _ ExecutionChecker = (*HTTPExecutionChecker)(nil)

// NewHTTPExecutionChecker accepts a gateway base URL or an explicit check URL.
// The checker never follows redirects or modifies the supplied client.
func NewHTTPExecutionChecker(endpointURL, bearerToken string, client *http.Client) (*HTTPExecutionChecker, error) {
	// Unlike external disclosure URLs, internal gateways may use HTTP and private hosts.
	u, err := url.Parse(endpointURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil ||
		strings.ContainsAny(endpointURL, "?#\\") {
		return nil, errors.New("adapter: invalid execution check URL")
	}
	if u.EscapedPath() == "" || u.EscapedPath() == "/" {
		u.Path = "/v1/internal/effects/check-execution"
	}
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	c := &HTTPExecutionChecker{endpoint: u.String(), token: bearerToken, client: *client}
	c.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return c, nil
}

// CheckExecution sends a protobuf request and strictly decodes the gateway decision.
func (c *HTTPExecutionChecker) CheckExecution(ctx context.Context, req *v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error) {
	body, err := proto.Marshal(req)
	if err != nil {
		return nil, err
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body)) //nolint:gosec // G704: c.endpoint validated in NewHTTPExecutionChecker
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", "application/x-protobuf")
	r.Header.Set("Accept", "application/x-protobuf")
	if c.token != "" {
		r.Header.Set("Authorization", "Bearer "+c.token)
	}
	res, err := c.client.Do(r) //nolint:gosec // G704: c.endpoint validated in NewHTTPExecutionChecker
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: execution check HTTP %d", ErrExecutionDenied, res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, (1<<20)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > 1<<20 {
		return nil, errors.New("adapter: execution check response too large")
	}
	return v1.DecodeExecutionCheckResponseProto(data)
}
