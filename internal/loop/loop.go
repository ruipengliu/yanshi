// Package loop 接入业务线登记的外部循环：服务只决定回复与调用，动作由平台执行（ADR-0041）。
package loop

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/session"
)

var ErrConfig = errors.New("loop configuration error")

// Client 是 Worker 每步访问外部循环的边界；模拟测试在这里注入超时、重复请求与故障。
type Client interface {
	Step(ctx context.Context, server, businessLine string, req *v1.LoopStepRequest) (*v1.LoopStepResponse, error)
}

// Server 是 loops/*.yaml 中的登记。完整上下文将离开平台，业务线须确认保留与删除的义务。
type Server struct {
	Name               string            `yaml:"name"`
	BusinessLine       string            `yaml:"business_line"`
	URL                string            `yaml:"url"`
	Headers            map[string]string `yaml:"headers"`
	Timeout            time.Duration     `yaml:"timeout"`
	DataPolicyAccepted bool              `yaml:"data_policy_accepted"`
}

// HTTP 只访问显式登记的地址；跨业务线与缺失配置在发出 HTTP 之前被拒绝。
type HTTP struct {
	Servers    []Server
	HTTPClient *http.Client
}

func (c *HTTP) Step(ctx context.Context, name, businessLine string, req *v1.LoopStepRequest) (*v1.LoopStepResponse, error) {
	var server *Server
	for i := range c.Servers {
		if s := &c.Servers[i]; s.Name == name && s.BusinessLine == businessLine {
			server = s
			break
		}
	}
	if server == nil {
		return nil, fmt.Errorf("%w: server is not registered for this business line", ErrConfig)
	}
	timeout := server.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	body, err := protojson.Marshal(req)
	if err != nil {
		return nil, errors.New("loop: invalid request")
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid server address", ErrConfig)
	}
	for k, v := range server.Headers {
		r.Header.Set(k, v)
	}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json")
	r.Header.Set("X-Yanshi-Business-Line", businessLine)
	r.Header.Set("X-Yanshi-End-User", req.GetEndUser())
	r.Header.Set("X-Yanshi-Session", req.GetSessionId())
	client := http.Client{}
	if c.HTTPClient != nil {
		client = *c.HTTPClient
	}
	// 重定向不能扩大登记的地址范围，也不能把请求中的上下文或凭证带到另一个服务。
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(r)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// URL 与上游错误可能含凭证或内容；不把它们放入日志或 RunFailed。
		return nil, errors.New("loop: HTTP request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("loop: HTTP status %d", resp.StatusCode)
	}
	const maxResponse = 8 << 20
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil || len(b) > maxResponse {
		return nil, errors.New("loop: response could not be read within limit")
	}
	var out v1.LoopStepResponse
	if err := protojson.Unmarshal(b, &out); err != nil {
		return nil, errors.New("loop: invalid response")
	}
	if err := session.ValidateLoopOutput(&v1.AssistantMessage{Loop: name, LoopState: out.GetState(), Content: out.GetContent(), ToolCalls: out.GetToolCalls()}); err != nil {
		return nil, err
	}
	return &out, nil
}
