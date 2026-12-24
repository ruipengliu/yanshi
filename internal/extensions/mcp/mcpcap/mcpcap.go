// Package mcpcap 把业务线登记的远程 MCP Server（Streamable HTTP）接成 Capability
// （docs/guides/configuration.md，ADR-0017）。调用由 Worker 进程内的受信客户端以业务线级凭证发起，
// 语义与进程内 Capability 相同：执行前落盘 ToolCallStarted，崩溃后按幂等性重试或返回"结果未知"。
package mcpcap

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"gopkg.in/yaml.v3"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/platform/configenv"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// Server 是一个远程 MCP Server 的登记（mcp/*.yaml）。
type Server struct {
	Name         string            `yaml:"name"`
	BusinessLine string            `yaml:"business_line"`
	URL          string            `yaml:"url"`
	Headers      map[string]string `yaml:"headers"`
	Timeout      time.Duration     `yaml:"timeout"`
	Tools        struct {
		// Allow 为空表示开放全部工具。
		Allow []string `yaml:"allow"`
		// NoApproval 是业务线确认无需审批的工具；明确声明 destructiveHint 的工具不受影响。
		NoApproval []string `yaml:"no_approval"`
		// TaintGated 为经 NoApproval 放宽的写工具恢复按来源审批。
		TaintGated []string `yaml:"taint_gated"`
	} `yaml:"tools"`
	// CiteCaptures 为 true 时，调用参数中的旁听引用编号（"#57.3"）由平台按发起调用的 Session 解析，被引用片段的说话人
	// 放在 _meta["yanshi/captures"] 中交给业务线（ADR-0052）。
	CiteCaptures bool `yaml:"cite_captures"`
	// AttestsSpeakers 只为同业务线的结构化页提供说话人信任锚（ADR-0052）。
	AttestsSpeakers bool `yaml:"attests_speakers"`
}

type serverKey struct{ businessLine, name string }

func (s Server) key() serverKey { return serverKey{s.BusinessLine, s.Name} }

var varRE = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// LoadDir 读取 dir 下所有 *.yaml 登记；目录不存在时返回空。URL 和请求头中的 ${VAR} 从环境变量注入，
// 使凭证不以明文出现在登记文件中。
func LoadDir(dir string) ([]Server, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	var out []Server
	seen := map[serverKey]bool{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		s, err := ParseServer(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		key := s.key()
		if seen[key] {
			return nil, fmt.Errorf("%s: MCP server %q registered twice", f, s.Name)
		}
		seen[key] = true
		out = append(out, s)
	}
	return out, nil
}

// ParseServer 与目录登记共用校验，使外部进程的就绪登记遵守同一个契约。
func ParseServer(b []byte) (Server, error) {
	var s Server
	if err := yaml.Unmarshal(b, &s); err != nil {
		return Server{}, err
	}
	if err := s.validate(os.Getenv); err != nil {
		return Server{}, err
	}
	return s, nil
}

func (s *Server) validate(getenv func(string) string) error {
	if !capname.IsMCPServer(s.Name) {
		return fmt.Errorf("name %q must match %s", s.Name, capname.MCPServerPattern)
	}
	url, err := configenv.ExpandURL(s.URL, getenv)
	if err != nil {
		return fmt.Errorf("MCP server %q: %w", s.Name, err)
	}
	s.URL = url
	if s.BusinessLine == "" || !(strings.HasPrefix(s.URL, "https://") || strings.HasPrefix(s.URL, "http://")) {
		return fmt.Errorf("business_line and an http(s) url are required")
	}
	if s.Timeout <= 0 {
		s.Timeout = 30 * time.Second
	}
	for k, v := range s.Headers {
		var missing []string
		s.Headers[k] = varRE.ReplaceAllStringFunc(v, func(m string) string {
			name := varRE.FindStringSubmatch(m)[1]
			val := getenv(name)
			if val == "" {
				missing = append(missing, name)
			}
			return val
		})
		if len(missing) > 0 {
			return fmt.Errorf("header %s: environment variables %v are not set", k, missing)
		}
	}
	for _, globs := range [][]string{s.Tools.Allow, s.Tools.NoApproval, s.Tools.TaintGated} {
		for _, g := range globs {
			if _, err := path.Match(g, ""); err != nil {
				return fmt.Errorf("bad tool pattern %q: %w", g, err)
			}
		}
	}
	return nil
}

func matchAny(globs []string, name string) bool {
	for _, g := range globs {
		if ok, _ := path.Match(g, name); ok {
			return true
		}
	}
	return false
}

// ToolName 是模型看到的工具名 "mcp_<server>__<tool>"。设备标签不含下划线，不会与 "<label>__<capability>" 冲突。
func ToolName(server, tool string) string {
	return capname.Routed(capname.MCPToolPrefix+server, nodesdk.SafeName(tool, 64-len(capname.MCPToolPrefix)-len(server)-len(capname.Separator)))
}

// Connector 管理到各远程 MCP Server 的连接与工具缓存，实现 capability.MCPSource。
type Connector struct {
	Controlled *ControlledConfig
	Servers    []Server
	// PageOptions 提供登记了可信页的 MCP Server 所需的分页元数据。
	PageOptions func(int) any
	// Artifacts 非 nil 时，结果中的图片、音频保存为 Session 的工件。
	Artifacts *artifact.Service
	// HTTPClient 为 nil 时使用默认客户端。
	HTTPClient *http.Client
	Logger     *slog.Logger
	// Log 是 Session 日志，用于解析旁听引用（Server.CiteCaptures）；为 nil 时不解析。
	Log eventlog.Log
	// CacheTTL 是工具列表的缓存时长，默认 5 分钟。
	CacheTTL time.Duration

	mu    sync.Mutex
	conns map[serverKey]*conn
}

type conn struct {
	session *mcp.ClientSession
	tools   []*mcp.Tool
	listed  time.Time
}

var _ capability.MCPSource = (*Connector)(nil)

func (c *Connector) log() *slog.Logger {
	if c.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return c.Logger
}

type identityKey struct{}

type identity struct{ businessLine, endUser, session string }

// transport 注入登记中的凭证，并以请求头传递调用方身份（docs/guides/configuration.md）。
type transport struct {
	base    http.RoundTripper
	headers map[string]string
}

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for k, v := range t.headers {
		r.Header.Set(k, v)
	}
	if id, ok := r.Context().Value(identityKey{}).(identity); ok {
		r.Header.Set("X-Yanshi-Business-Line", id.businessLine)
		r.Header.Set("X-Yanshi-End-User", id.endUser)
		r.Header.Set("X-Yanshi-Session", id.session)
	}
	tracing.InjectHTTP(r.Context(), r.Header)
	return t.base.RoundTrip(r)
}

func (c *Connector) connect(ctx context.Context, s Server) (*mcp.ClientSession, error) {
	base := http.DefaultTransport
	if c.HTTPClient != nil && c.HTTPClient.Transport != nil {
		base = c.HTTPClient.Transport
	}
	hc := &http.Client{Transport: transport{base: base, headers: s.Headers}}
	client := mcp.NewClient(&mcp.Implementation{Name: "yanshi", Version: "1"}, nil)
	cctx, cancel := context.WithTimeout(ctx, s.Timeout)
	defer cancel()
	// 只用请求-响应：不建立常驻的 SSE 流，工具变化靠缓存过期与调用失败时刷新发现。
	return client.Connect(cctx, &mcp.StreamableClientTransport{Endpoint: s.URL, HTTPClient: hc, DisableStandaloneSSE: true, MaxRetries: -1}, nil)
}

// state 返回 Server 的连接与工具列表；refresh 为 true 时强制重新列出工具。
func (c *Connector) state(ctx context.Context, s Server, refresh bool) (*conn, error) {
	key := s.key()
	ttl := c.CacheTTL
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	c.mu.Lock()
	if c.conns == nil {
		c.conns = map[serverKey]*conn{}
	}
	cur := c.conns[key]
	c.mu.Unlock()
	if cur != nil && !refresh && time.Since(cur.listed) < ttl {
		return cur, nil
	}
	session := (*mcp.ClientSession)(nil)
	if cur != nil {
		session = cur.session
	}
	var tools []*mcp.Tool
	list := func() error {
		tools = tools[:0]
		lctx, cancel := context.WithTimeout(ctx, s.Timeout)
		defer cancel()
		for t, err := range session.Tools(lctx, nil) {
			if err != nil {
				return err
			}
			tools = append(tools, t)
		}
		return nil
	}
	if session == nil || list() != nil {
		// 首次连接，或连接已失效：重连一次。
		if session != nil {
			_ = session.Close()
		}
		var err error
		if session, err = c.connect(ctx, s); err != nil {
			return nil, err
		}
		if err := list(); err != nil {
			_ = session.Close()
			return nil, err
		}
	}
	next := &conn{session: session, tools: tools, listed: time.Now()}
	c.mu.Lock()
	c.conns[key] = next
	c.mu.Unlock()
	return next, nil
}

// Tools 返回业务线 businessLine 可用、且匹配 patterns（"<server>/<glob>"，已去掉 "mcp:" 前缀）的工具。
// 某个 Server 不可用时跳过它（记录日志），不影响其他工具。
func (c *Connector) Tools(ctx context.Context, businessLine string, patterns []string) ([]capability.Tool, error) {
	var out []capability.Tool
	for _, s := range c.Servers {
		if s.BusinessLine != businessLine {
			continue
		}
		globs, err := serverGlobs(s.Name, patterns)
		if err != nil {
			return nil, err
		}
		if len(globs) == 0 {
			continue
		}
		st, err := c.state(ctx, s, false)
		if err != nil {
			c.log().Warn("MCP server unavailable", "server", s.Name, "err_code", tracing.ErrorCode(err))
			continue
		}
		for _, t := range st.tools {
			if !matchAny(globs, t.Name) || (len(s.Tools.Allow) > 0 && !matchAny(s.Tools.Allow, t.Name)) {
				continue
			}
			out = append(out, c.tool(s, t))
		}
	}
	return out, nil
}

// tool 把 MCP 工具映射为 Capability：只读免审批；业务线可用 no_approval 放宽，但明确声明 destructiveHint 的不行。
func (c *Connector) tool(s Server, t *mcp.Tool) capability.Tool {
	spec, _ := toolSpec(s, t)
	return capability.Tool{Spec: spec, Local: remoteTool{spec: spec, connector: c, server: s, name: t.Name}}
}

func toolSpec(s Server, t *mcp.Tool) (capability.Spec, bool) {
	risk, idem := nodesdk.MCPRisk(t)
	taintGated := false
	if risk == v2.Risk_RISK_HIGH && matchAny(s.Tools.NoApproval, t.Name) && !nodesdk.MCPDestructive(t) {
		risk = v2.Risk_RISK_LOW
		taintGated = matchAny(s.Tools.TaintGated, t.Name)
	}
	schema, err := json.Marshal(t.InputSchema)
	if err != nil || string(schema) == "null" {
		schema = []byte(`{"type":"object"}`)
	}
	return capability.Spec{
		Name: ToolName(s.Name, t.Name), Description: t.Description, InputSchema: schema, Idempotent: idem, Risk: risk, TaintGated: taintGated,
		// no_approval 只放宽审批，不把写入变成只读。
		ReadOnly: t.Annotations != nil && t.Annotations.ReadOnlyHint,
	}, taintGated
}

// remoteTool 沿用进程内结果接缝，把模型内容与平台元数据分别交给 Worker。
type remoteTool struct {
	PageValidator
	spec      capability.Spec
	connector *Connector
	server    Server
	name      string
}

func (t remoteTool) Spec() capability.Spec { return t.spec }

const taintGatedSuffix = "（这次对话包含不是你直接说的内容，需要你确认）"

func (t remoteTool) ApprovalSummary(inv capability.Invocation) string {
	if !t.spec.TaintGated {
		return ""
	}
	args, cut := model.Truncate(inv.Arguments, 200)
	if cut {
		args += "…"
	}
	// 与 schedule 的摘要一样说明为什么这次需要确认：干净的上下文中同一调用不审批（ADR-0061）。
	return fmt.Sprintf("在云端上执行 %s，参数 %s%s", t.spec.Name, args, taintGatedSuffix)
}

func (t remoteTool) Invoke(ctx context.Context, inv capability.Invocation) ([]*v2.ContentBlock, error) {
	out, err := t.InvokeResult(ctx, inv)
	return out.Content, err
}

func (t remoteTool) InvokeResult(ctx context.Context, inv capability.Invocation) (capability.Result, error) {
	if cfg := t.connector.Controlled; cfg != nil && (!cfg.AllowLegacyReadOnly || !t.spec.ReadOnly || t.spec.Risk != v2.Risk_RISK_LOW) {
		metrics.RecordControlledRejection("mcp", "legacy_blocked")
		return capability.Result{}, ErrControlledDispatchRequired
	}
	st, err := t.connector.state(ctx, t.server, false)
	if err != nil {
		return capability.Result{}, fmt.Errorf("MCP server %s unavailable: %w", t.server.Name, err)
	}
	return t.connector.call(ctx, st, t.server, t.name, inv, nil)
}

func (c *Connector) call(ctx context.Context, st *conn, s Server, tool string, inv capability.Invocation, canStart func() bool) (capability.Result, error) {
	ctx = context.WithValue(ctx, identityKey{}, identity{inv.BusinessLine, inv.EndUser, inv.SessionID})
	cctx, cancel := context.WithTimeout(ctx, s.Timeout)
	defer cancel()
	args := json.RawMessage(inv.Arguments)
	if len(bytes.TrimSpace(args)) == 0 {
		args = json.RawMessage(`{}`)
	}
	meta := mcp.Meta{"yanshi/business_line": inv.BusinessLine, "yanshi/end_user": inv.EndUser, "yanshi/session": inv.SessionID}
	if s.AttestsSpeakers {
		metrics.RecordLegacyPath(metrics.LegacyMCPAttestsSpeakers)
		if c.PageOptions == nil {
			return capability.Result{}, fmt.Errorf("可信片段分页策略未配置")
		}
		options := c.PageOptions(0)
		if options == nil {
			return capability.Result{}, fmt.Errorf("可信片段分页策略未返回选项")
		}
		meta["yanshi/page_options"] = options
	}
	if s.CiteCaptures && s.BusinessLine == inv.BusinessLine && c.Log != nil {
		var through uint64
		if inv.State != nil {
			through = inv.State.Seq
		}
		cites, err := AttestedCitations(ctx, c.Log, inv.SessionID, through, args)
		if err != nil {
			return capability.Result{}, err
		}
		if len(cites) > 0 {
			meta["yanshi/captures"] = cites
		}
	}
	if canStart != nil && !canStart() {
		return capability.Result{}, ErrControlledDispatchRejected
	}
	res, err := st.session.CallTool(cctx, &mcp.CallToolParams{Name: tool, Arguments: args, Meta: meta})
	if err != nil {
		if ctx.Err() == nil && cctx.Err() == nil {
			// 连接或协议错误：下次调用前重新连接并刷新工具列表。
			c.mu.Lock()
			delete(c.conns, s.key())
			c.mu.Unlock()
		}
		return capability.Result{}, fmt.Errorf("MCP %s/%s: %w", s.Name, tool, err)
	}
	// 必须先丢弃业务线 content：连媒体上传与错误回显也不能绕过页审核。
	if s.AttestsSpeakers && s.BusinessLine == inv.BusinessLine {
		if value, ok := res.Meta["yanshi/page"]; ok {
			if res.IsError {
				return capability.Result{}, &capability.ToolError{Message: "业务线返回的旁听页无效：调用失败"}
			}
			raw, err := json.Marshal(value)
			if err != nil {
				return capability.Result{}, invalidPage()
			}
			if _, err := parsePage(raw, meta["yanshi/page_options"]); err != nil {
				return capability.Result{}, err
			}
			return capability.Result{Page: raw}, nil
		}
	}
	var upload nodesdk.Uploader
	if c.Artifacts != nil {
		upload = func(ctx context.Context, name, mimeType string, data []byte) (*v2.ContentBlock, error) {
			m, err := c.Artifacts.Put(ctx, inv.SessionID, name, mimeType, bytes.NewReader(data))
			if err != nil {
				return nil, err
			}
			return &v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{Uri: artifact.URI(m.ID), Name: m.Name, MimeType: m.MimeType, Size: uint64(m.Size)}}}, nil
		}
	}
	content, isErr, err := nodesdk.MCPContent(ctx, res, upload)
	if err != nil {
		return capability.Result{}, err
	}
	if isErr {
		var b strings.Builder
		for _, x := range content {
			b.WriteString(x.GetText().GetText())
		}
		return capability.Result{Content: content}, &capability.ToolError{Message: b.String()}
	}
	out := capability.Result{Content: content}
	return out, nil
}

// Close 关闭全部连接。
func (c *Connector) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, x := range c.conns {
		_ = x.session.Close()
	}
	c.conns = nil
}
