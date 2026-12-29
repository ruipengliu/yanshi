// Package mcpcap 把业务线登记的远程 MCP Server（Streamable HTTP）接成 Capability。
// 调用由 Worker 进程内的受信客户端以业务线级凭证发起，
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

// LoadEntries 从内存条目映射（文件名 → YAML 内容）加载远程 MCP Server 登记，供通用 ConfigSource 使用。
func LoadEntries(entries map[string][]byte) ([]Server, error) {
	names := make([]string, 0, len(entries))
	for name := range entries {
		ext := strings.ToLower(filepath.Ext(name))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	var out []Server
	seen := map[serverKey]bool{}
	for _, name := range names {
		s, err := ParseServer(entries[name])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		key := s.key()
		if seen[key] {
			return nil, fmt.Errorf("%s: MCP server %q registered twice", name, s.Name)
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
	if s.BusinessLine == "" || (!strings.HasPrefix(s.URL, "https://") && !strings.HasPrefix(s.URL, "http://")) {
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
	// Artifacts 非 nil 时，结果中的图片、音频保存为 Session 的工件。
	Artifacts *artifact.Service
	// HTTPClient 为 nil 时使用默认客户端。
	HTTPClient *http.Client
	Logger     *slog.Logger
	// CacheTTL 是工具列表的缓存时长，默认 5 分钟。
	CacheTTL time.Duration

	mu       sync.Mutex
	conns    map[serverKey]*conn
	inflight map[serverKey]*connectCall
	closed   bool
}

type connectCall struct {
	done chan struct{}
	st   *conn
	err  error
}

type conn struct {
	session *mcp.ClientSession
	tools   []*mcp.Tool
	listed  time.Time
	refs    int
	retired bool
}

func (c *Connector) release(st *conn) {
	if st == nil {
		return
	}
	c.mu.Lock()
	st.refs--
	var toClose *mcp.ClientSession
	if st.retired && st.refs == 0 && st.session != nil {
		toClose = st.session
		st.session = nil
	}
	c.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (c *Connector) retireLocked(st *conn) *mcp.ClientSession {
	if st == nil || st.retired {
		return nil
	}
	st.retired = true
	if st.refs == 0 && st.session != nil {
		sess := st.session
		st.session = nil
		return sess
	}
	return nil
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

// transport 注入登记中的凭证，并以请求头传递调用方身份。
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
// retain 为 true 时返回已增加引用计数的 conn，调用方须调用 c.release。
func (c *Connector) state(ctx context.Context, s Server, refresh, retain bool) (*conn, error) {
	key := s.key()
	ttl := c.CacheTTL
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, fmt.Errorf("MCP connector closed")
		}
		if c.conns == nil {
			c.conns = map[serverKey]*conn{}
		}
		if c.inflight == nil {
			c.inflight = map[serverKey]*connectCall{}
		}
		if cur := c.conns[key]; cur != nil && !cur.retired && !refresh && time.Since(cur.listed) < ttl {
			if retain {
				cur.refs++
			}
			c.mu.Unlock()
			return cur, nil
		}
		if call := c.inflight[key]; call != nil {
			c.mu.Unlock()
			select {
			case <-call.done:
				if call.err != nil {
					return nil, call.err
				}
				if !retain {
					return call.st, nil
				}
				c.mu.Lock()
				if !c.closed && call.st != nil && !call.st.retired {
					call.st.refs++
					c.mu.Unlock()
					return call.st, nil
				}
				c.mu.Unlock()
				refresh = false
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		cur := c.conns[key]
		if cur != nil {
			cur.refs++
		}
		call := &connectCall{done: make(chan struct{})}
		c.inflight[key] = call
		c.mu.Unlock()

		// 使用脱离单请求取消的超时上下文完成共享连接/列举，避免单个调用方取消连带中断等待者。
		opCtx := context.WithoutCancel(ctx)
		session := (*mcp.ClientSession)(nil)
		if cur != nil {
			session = cur.session
		}
		var tools []*mcp.Tool
		list := func(sess *mcp.ClientSession) error {
			tools = tools[:0]
			lctx, cancel := context.WithTimeout(opCtx, s.Timeout)
			defer cancel()
			for t, err := range sess.Tools(lctx, nil) {
				if err != nil {
					return err
				}
				tools = append(tools, t)
			}
			return nil
		}
		var nextSess *mcp.ClientSession
		var err error
		reused := false
		if session != nil && list(session) == nil {
			nextSess = session
			reused = true
		} else {
			nextSess, err = c.connect(opCtx, s)
			if err == nil {
				if err = list(nextSess); err != nil {
					_ = nextSess.Close()
					nextSess = nil
				}
			}
		}

		var toClose []*mcp.ClientSession
		var result *conn
		c.mu.Lock()
		delete(c.inflight, key)
		if cur != nil {
			cur.refs--
		}
		switch {
		case err != nil:
			if cur != nil && !reused {
				if c.conns[key] == cur {
					delete(c.conns, key)
				}
				if s := c.retireLocked(cur); s != nil {
					toClose = append(toClose, s)
				}
			} else if cur != nil && cur.retired && cur.refs == 0 && cur.session != nil {
				toClose = append(toClose, cur.session)
				cur.session = nil
			}
		case c.closed:
			if cur != nil {
				if s := c.retireLocked(cur); s != nil {
					toClose = append(toClose, s)
				}
			}
			if nextSess != nil && !reused {
				toClose = append(toClose, nextSess)
			}
			err = fmt.Errorf("MCP connector closed")
		case reused:
			if cur.retired {
				err = fmt.Errorf("MCP session retired")
				break
			}
			// 复用了现有 session，持锁更新工具快照并保持旧引用有效。
			cur.tools = tools
			cur.listed = time.Now()
			result = cur
			if retain {
				result.refs++
			}
		default:
			if old := c.conns[key]; old != nil {
				if s := c.retireLocked(old); s != nil {
					toClose = append(toClose, s)
				}
			}
			if cur != nil && cur.retired && cur.refs == 0 && cur.session != nil {
				toClose = append(toClose, cur.session)
				cur.session = nil
			}
			result = &conn{session: nextSess, tools: tools, listed: time.Now()}
			if retain {
				result.refs = 1
			}
			c.conns[key] = result
		}
		call.st, call.err = result, err
		close(call.done)
		c.mu.Unlock()
		for _, sess := range toClose {
			_ = sess.Close()
		}
		if err != nil {
			return nil, err
		}
		return result, nil
	}
}

func (c *Connector) snapshotTools(st *conn) []*mcp.Tool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if st == nil {
		return nil
	}
	cp := make([]*mcp.Tool, len(st.tools))
	copy(cp, st.tools)
	return cp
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
		st, err := c.state(ctx, s, false, false)
		if err != nil {
			c.log().Warn("MCP server unavailable", "server", s.Name, "err_code", tracing.ErrorCode(err))
			continue
		}
		for _, t := range c.snapshotTools(st) {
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
	// 与 schedule 的摘要一样说明为什么这次需要确认：干净的上下文中同一调用不审批。
	return fmt.Sprintf("在云端上执行 %s，参数 %s%s", t.spec.Name, args, taintGatedSuffix)
}

func (t remoteTool) Invoke(ctx context.Context, inv capability.Invocation) ([]*v2.ContentBlock, error) {
	out, err := t.InvokeResult(ctx, inv)
	return out.Content, err
}

func (t remoteTool) InvokeResult(ctx context.Context, inv capability.Invocation) (capability.Result, error) {
	if t.connector.Controlled != nil {
		metrics.RecordControlledRejection("mcp", "uncontrolled_blocked")
		return capability.Result{}, ErrControlledDispatchRequired
	}
	st, err := t.connector.state(ctx, t.server, false, true)
	if err != nil {
		return capability.Result{}, fmt.Errorf("MCP server %s unavailable: %w", t.server.Name, err)
	}
	defer t.connector.release(st)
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
	if canStart != nil && !canStart() {
		return capability.Result{}, ErrControlledDispatchRejected
	}
	res, err := st.session.CallTool(cctx, &mcp.CallToolParams{Name: tool, Arguments: args, Meta: meta})
	if err != nil {
		if ctx.Err() == nil && cctx.Err() == nil {
			// 连接或协议错误：仅淘汰当前失效连接，引用归零后再关闭底层会话。
			c.mu.Lock()
			var toClose *mcp.ClientSession
			if c.conns[s.key()] == st {
				delete(c.conns, s.key())
				toClose = c.retireLocked(st)
			}
			c.mu.Unlock()
			if toClose != nil {
				_ = toClose.Close()
			}
		}
		return capability.Result{}, fmt.Errorf("MCP %s/%s: %w", s.Name, tool, err)
	}
	var upload nodesdk.Uploader
	if c.Artifacts != nil {
		upload = func(ctx context.Context, name, mimeType string, data []byte) (*v2.ContentBlock, error) {
			m, err := c.Artifacts.Put(ctx, inv.SessionID, name, mimeType, bytes.NewReader(data))
			if err != nil {
				return nil, err
			}
			if m.Size < 0 {
				return nil, fmt.Errorf("invalid artifact size")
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
	c.closed = true
	var toClose []*mcp.ClientSession
	for _, x := range c.conns {
		if sess := c.retireLocked(x); sess != nil {
			toClose = append(toClose, sess)
		}
	}
	c.conns = nil
	c.mu.Unlock()
	for _, sess := range toClose {
		_ = sess.Close()
	}
}

func serverGlobs(server string, patterns []string) ([]string, error) {
	var globs []string
	for _, p := range patterns {
		srv, glob, ok := strings.Cut(p, "/")
		if !ok {
			return nil, fmt.Errorf("bad MCP capability pattern %q: want mcp:<server>/<glob>", capability.MCPPrefix+p)
		}
		if m, _ := path.Match(srv, server); m {
			globs = append(globs, glob)
		}
	}
	return globs, nil
}
