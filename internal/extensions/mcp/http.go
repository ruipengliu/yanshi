package mcp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

const (
	controlledDispatchPath = "/v2/adapter/mcp/controlled-dispatch"
	toolsPath              = "/v2/adapter/mcp/tools"
	invokePath             = "/v2/adapter/mcp/invoke"
	tokenHeader            = "X-Yanshi-Adapter-Token" //nolint:gosec // G101: HTTP header name, not a credential
)

// Handler 为受信 Worker 提供既有 MCP 目录和执行入口。部署方负责限制监听地址。
type Handler struct {
	RequireControlled bool
	Source            capability.MCPSource
	Token             string
}

func (h Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != toolsPath && r.URL.Path != invokePath && r.URL.Path != controlledDispatchPath {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if h.Token != "" && !validToken(h.Token, r.Header.Get(tokenHeader)) {
		http.Error(w, "invalid adapter token", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.Path == invokePath {
		conn, _ := h.Source.(*mcpcap.Connector)
		if h.RequireControlled || (conn != nil && conn.Controlled != nil) {
			metrics.RecordControlledRejection("mcp", "uncontrolled_blocked")
			http.Error(w, "MCP tools require controlled dispatch", http.StatusForbidden)
			return
		}
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || (mediaType != "application/json" && (r.URL.Path != controlledDispatchPath || mediaType != "application/x-protobuf")) {
		http.Error(w, "unsupported media type", http.StatusUnsupportedMediaType)
		return
	}
	if r.URL.Path == controlledDispatchPath {
		h.controlled(w, r, mediaType)
		return
	}
	if r.URL.Path == toolsPath {
		h.tools(w, r)
		return
	}
	h.invoke(w, r)
}

func validToken(expected, provided string) bool {
	want, got := sha256.Sum256([]byte(expected)), sha256.Sum256([]byte(provided))
	return subtle.ConstantTimeCompare(want[:], got[:]) == 1
}

func decodeRequest(w http.ResponseWriter, r *http.Request, target any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(target) != nil || dec.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid adapter request", http.StatusBadRequest)
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func (h Handler) tools(w http.ResponseWriter, r *http.Request) {
	var req toolsRequest
	if !decodeRequest(w, r, &req) {
		return
	}
	tools, err := h.Source.Tools(r.Context(), req.BusinessLine, req.Patterns)
	if err != nil {
		if errors.Is(err, capability.ErrConfig) {
			http.Error(w, err.Error(), http.StatusBadRequest)
		} else {
			http.Error(w, "MCP tool discovery failed", http.StatusBadGateway)
		}
		return
	}
	out := make([]toolSpec, 0, len(tools))
	for _, tool := range tools {
		out = append(out, toolSpec{
			Spec: tool.Spec, EffectSpec: mcpcap.EffectSpec(tool),
			TaintGated: tool.Spec.TaintGated,
		})
	}
	writeJSON(w, out)
}

func (h Handler) invoke(w http.ResponseWriter, r *http.Request) {
	var req invokeRequest
	if !decodeRequest(w, r, &req) {
		return
	}
	if !capname.IsMCPServer(req.Server) || req.Tool == "" || req.BusinessLine == "" {
		http.Error(w, "business_line, server and tool are required", http.StatusBadRequest)
		return
	}
	tools, err := h.Source.Tools(r.Context(), req.BusinessLine, []string{req.Server + "/*"})
	if err != nil {
		http.Error(w, "MCP tool discovery failed", http.StatusBadGateway)
		return
	}
	name := mcpcap.ToolName(req.Server, req.Tool)
	var target capability.Capability
	for _, tool := range tools {
		if tool.Spec.Name != name {
			continue
		}
		if !tool.Spec.ReadOnly || tool.Spec.Risk != v2.Risk_RISK_LOW {
			metrics.RecordControlledRejection("mcp", "uncontrolled_blocked")
			http.Error(w, "write MCP tools require controlled dispatch", http.StatusForbidden)
			return
		}
		if target != nil {
			http.Error(w, "ambiguous MCP tool", http.StatusConflict)
			return
		}
		target = tool.Local
	}
	if target == nil {
		http.Error(w, "MCP tool unavailable", http.StatusNotFound)
		return
	}
	inv := capability.Invocation{
		BusinessLine: req.BusinessLine, EndUser: req.EndUser, SessionID: req.SessionID,
		ExecID: req.ExecID, CallID: req.CallID, Arguments: req.Arguments,
	}
	result, err := invokeTool(r.Context(), target, inv)
	writeResult(w, result, err)
}

func (h Handler) controlled(w http.ResponseWriter, r *http.Request, mediaType string) {
	decode := v2.DecodeControlledDispatchJSON
	if mediaType == "application/x-protobuf" {
		decode = v2.DecodeControlledDispatchProto
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8<<20))
	if err != nil {
		metrics.RecordControlledRejection("mcp", "binding_mismatch")
		http.Error(w, "invalid dispatch", http.StatusBadRequest)
		return
	}
	d, err := decode(raw)
	if err != nil {
		metrics.RecordControlledRejection("mcp", "binding_mismatch")
		http.Error(w, "invalid dispatch", http.StatusBadRequest)
		return
	}
	source, ok := h.Source.(ControlledSource)
	if !ok {
		http.Error(w, "controlled dispatch unavailable", http.StatusForbidden)
		return
	}
	result, err := source.InvokeControlled(r.Context(), d)
	switch {
	case errors.Is(err, adapter.ErrExecutionDenied), errors.Is(err, adapter.ErrInvalidToken), errors.Is(err, adapter.ErrInvalidBinding),
		errors.Is(err, adapter.ErrDispatchDeadline), errors.Is(err, adapter.ErrReplayConflict):
		http.Error(w, "controlled dispatch denied", http.StatusForbidden)
	case err != nil && !capability.IsToolError(err):
		http.Error(w, "MCP upstream failed", http.StatusBadGateway)
	default:
		writeResult(w, result, err)
	}
}

func writeResult(w http.ResponseWriter, result capability.Result, err error) {
	if err != nil {
		message := err.Error()
		writeJSON(w, invokeResponse{Error: &message, IsToolError: capability.IsToolError(err)})
		return
	}
	var out invokeResponse
	for _, block := range result.Content {
		data, err := protojson.Marshal(block)
		if err != nil {
			http.Error(w, "invalid MCP result", http.StatusBadGateway)
			return
		}
		out.Content = append(out.Content, data)
	}
	writeJSON(w, out)
}

func invokeTool(ctx context.Context, target capability.Capability, inv capability.Invocation) (capability.Result, error) {
	if target, ok := target.(capability.ResultInvoker); ok {
		return target.InvokeResult(ctx, inv)
	}
	content, err := target.Invoke(ctx, inv)
	return capability.Result{Content: content}, err
}

// RemoteSource 实现 Worker 的 MCP 目录。连接器、外部地址与请求头都留在 Adapter 进程。
type RemoteSource struct {
	url    string
	token  string
	client http.Client
}

var _ capability.MCPSource = (*RemoteSource)(nil)

const maxMCPResponseBytes = 16 << 20

var defaultRemoteClient = &http.Client{
	Timeout: 30 * time.Second,
	Transport: &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	},
}

func NewRemoteSource(baseURL, token string, client *http.Client) (*RemoteSource, error) {
	base, err := url.Parse(baseURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return nil, errors.New("adapter URL must be an http(s) URL without user credentials, query or fragment")
	}
	if client == nil {
		client = defaultRemoteClient
	}
	remote := &RemoteSource{url: strings.TrimRight(base.String(), "/"), token: token, client: *client}
	// 阻止对状态变更请求的重定向重发，避免令牌流向其他目的端。
	remote.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return remote, nil
}

func (s *RemoteSource) Tools(ctx context.Context, businessLine string, patterns []string) ([]capability.Tool, error) {
	var specs []toolSpec
	if err := s.post(ctx, toolsPath, toolsRequest{BusinessLine: businessLine, Patterns: patterns}, &specs); err != nil {
		return nil, err
	}
	tools := make([]capability.Tool, 0, len(specs))
	for _, spec := range specs {
		if !capname.IsMCP(spec.Spec.Name) {
			return nil, errors.New("adapter returned an invalid MCP tool name")
		}
		// 旧版适配器只在外层返回 taint_gated，任一声明要求门控时均保留。
		spec.Spec.TaintGated = spec.Spec.TaintGated || spec.TaintGated
		spec.TaintGated = spec.Spec.TaintGated
		tools = append(tools, capability.Tool{Spec: spec.Spec, Local: remoteTool{toolSpec: spec, source: s, businessLine: businessLine}})
	}
	return tools, nil
}

func (s *RemoteSource) invoke(ctx context.Context, request invokeRequest) (capability.Result, error) {
	var response invokeResponse
	if err := s.post(ctx, invokePath, request, &response); err != nil {
		return capability.Result{}, err
	}
	return response.result()
}

func (s *RemoteSource) invokeControlled(ctx context.Context, d *v2.ControlledDispatch) (capability.Result, error) {
	data, err := proto.Marshal(d)
	if err != nil {
		return capability.Result{}, err
	}
	var response invokeResponse
	if err := s.send(ctx, controlledDispatchPath, "application/x-protobuf", data, &response); err != nil {
		return capability.Result{}, err
	}
	return response.result()
}

func (response invokeResponse) result() (capability.Result, error) {
	if response.Error != nil {
		if response.IsToolError {
			return capability.Result{}, &capability.ToolError{Message: *response.Error}
		}
		return capability.Result{}, errors.New(*response.Error)
	}
	var result capability.Result
	for _, data := range response.Content {
		block := new(v2.ContentBlock)
		if err := protojson.Unmarshal(data, block); err != nil {
			return capability.Result{}, fmt.Errorf("invalid adapter content: %w", err)
		}
		result.Content = append(result.Content, block)
	}
	return result, nil
}

func (s *RemoteSource) post(ctx context.Context, path string, input, output any) error {
	data, err := json.Marshal(input)
	if err != nil {
		return err
	}
	return s.send(ctx, path, "application/json", data, output)
}

func (s *RemoteSource) send(ctx context.Context, path, mediaType string, data []byte, output any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url+path, bytes.NewReader(data)) //nolint:gosec // G704: operator-configured internal adapter URL
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", mediaType)
	if s.token != "" {
		req.Header.Set(tokenHeader, s.token)
	}
	res, err := s.client.Do(req) //nolint:gosec // G704: operator-configured internal adapter URL
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	switch res.StatusCode {
	case http.StatusOK:
		raw, err := io.ReadAll(io.LimitReader(res.Body, maxMCPResponseBytes+1))
		if err != nil {
			return err
		}
		if len(raw) > maxMCPResponseBytes {
			return errors.New("adapter MCP response exceeded maximum size")
		}
		return json.Unmarshal(raw, output)
	case http.StatusForbidden:
		return fmt.Errorf("%w: adapter MCP HTTP %d", adapter.ErrExecutionDenied, res.StatusCode)
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusUnsupportedMediaType:
		return fmt.Errorf("%w: adapter MCP HTTP %d", adapter.ErrInvalidToken, res.StatusCode)
	default:
		return fmt.Errorf("adapter MCP request failed (HTTP %d)", res.StatusCode)
	}
}
