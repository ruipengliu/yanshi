package capability

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// AgentDef 白名单中的前缀条目：
//
//	"device:<glob>"   EndUser 设备上名称匹配的能力，如 "device:*"
//	"sandbox:<glob>"  本 Session 云端沙箱中名称匹配的能力
const (
	// MCPPrefix 标记远程 MCP 工具："mcp:<server>/<glob>"。
	MCPPrefix     = "mcp:"
	DevicePrefix  = "device:"
	SandboxPrefix = "sandbox:"
	// SandboxLabel 是沙箱工具名的前缀部分："sandbox__<capability>"。
	SandboxLabel = capname.SandboxLabel
	// AgentPrefix 标记可委托的 Agent："agent:<glob>"；工具名为 "agent__<名称>"。
	AgentPrefix = "agent:"
	AgentLabel  = capname.AgentLabel
)

// AgentInfo 是一个可委托的 AgentDef 对某个 EndUser 生效版本的说明。
type AgentInfo struct {
	Name, Description string
	// Timeout 是委托给它的任务的时限（AgentDef 的 delegation.timeout）。
	Timeout time.Duration
}

// AgentSource 列出业务线可委托的 AgentDef；版本按发布配置对 EndUser 分流。
type AgentSource interface {
	Agents(businessLine, endUser string) []AgentInfo
}

// agentSchema 是委托工具的输入契约：task 必填，context 与 artifacts 可选。
// artifacts 是交给它的本会话文件，平台复制给子 Run；子 Run 回复中提到的它自己的文件同样复制回来。
const agentSchema = `{"type":"object","properties":{"task":{"type":"string","description":"要交给这个 Agent 完成的任务，写清目标与交付物"},` +
	`"context":{"type":"string","description":"它完成任务需要知道的背景（可选）"},` +
	`"artifacts":{"type":"array","maxItems":8,"items":{"type":"string"},"description":"它需要用到的本会话文件，写 artifact://<id>（可选）；它只能看到这里列出的文件"}},"required":["task"]}`

// ErrConfig 表示 AgentDef 的能力白名单本身有误（未知能力、非法的通配）：与查询设备目录、MCP Server 的
// 暂时性故障不同，重试不会成功。Tools 返回的此类错误满足 errors.Is(err, ErrConfig)，错误文本不变。
var ErrConfig = tracing.NewError("capability_config_invalid", "invalid capability configuration")

type configError struct{ err error }

func (e configError) Error() string   { return e.err.Error() }
func (e configError) Unwrap() []error { return []error{ErrConfig, e.err} }

// Target 是解析工具时的上下文：Scope 决定可见的设备，SessionID 决定沙箱。
type Target struct {
	Scope     node.Scope
	SessionID string
}

// SandboxTools 配置沙箱能力；Catalog.Sandbox 为 nil 时不提供沙箱。
type SandboxTools struct {
	Specs  []*v1.CapabilitySpec
	NodeID func(sessionID string) string
}

// Tool 是面向模型的一个工具及其执行目标：Local 非空为进程内调用，否则路由到 NodeID。
type Tool struct {
	// Spec.Name 是面向模型的工具名；路由工具为 "<label>__<capability>"。
	Spec  Spec
	Local Capability

	NodeID     string
	Capability string
	Timeout    time.Duration
	// TargetID 非空表示委托工具：调用派生子 Session，NodeID 按调用推导（delegation.NodeID），这里为空。
	TargetID              string
	ValidateUserArguments func(string) error
}

func (t *Tool) RequiresApproval() bool { return t.Spec.Risk != v1.Risk_RISK_LOW }

// UserTool 是装配层登记的用户交互能力。Catalog 决定其固定路由。
type UserTool struct {
	Spec     Spec
	Timeout  time.Duration
	Validate func(string) error
}

// Catalog 解析某个 Session 可用的工具（能力路由）。
type Catalog struct {
	Local *Registry
	// Nodes 为 nil 时没有设备能力。
	Nodes interface {
		List(context.Context, node.Scope) ([]*node.Info, error)
	}
	Sandbox *SandboxTools
	// MCP 为 nil 时没有远程 MCP 工具。
	MCP MCPSource
	// Agents 为 nil 时不能委托。
	Agents AgentSource
	// DefaultTimeout 用于未声明超时的设备能力。
	DefaultTimeout time.Duration
	// UserTools 按名称登记不经 Inbox、直接路由给 EndUser 的能力。
	UserTools map[string]UserTool
	// UserTimeout 非零时覆盖登记的用户交互时限。
	UserTimeout time.Duration
	// NodeCacheTTL > 0 时缓存每个 EndUser 的 Node 列表（时间取自 Clock）：每次模型调用与每个调用的每个阶段都要解析
	// 工具，不缓存时每次都查一次 Node 目录。代价是新登记的设备、变化的能力至多晚 TTL 可见；
	// 工具不含在线状态（见 deviceTool），设备上下线不受影响。
	NodeCacheTTL time.Duration
	Clock        clock.Clock

	mu      sync.Mutex
	nodes   map[node.Scope]cachedNodes
	nodeSeq uint64
}

type cachedNodes struct {
	list    []*node.Info
	at      time.Time
	usedSeq uint64
}

const maxCachedNodeScopes = 4096

// listNodes 返回 scope 的 Node 列表，按 NodeCacheTTL 缓存（硬上限 4096 条 LRU）。
func (c *Catalog) listNodes(ctx context.Context, scope node.Scope) ([]*node.Info, error) {
	if c.NodeCacheTTL <= 0 {
		return c.Nodes.List(ctx, scope)
	}
	now := c.Clock.Now()
	c.mu.Lock()
	if e, ok := c.nodes[scope]; ok && now.Sub(e.at) < c.NodeCacheTTL {
		c.nodeSeq++
		e.usedSeq = c.nodeSeq
		c.nodes[scope] = e
		c.mu.Unlock()
		return e.list, nil
	}
	c.mu.Unlock()
	list, err := c.Nodes.List(ctx, scope)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nodes == nil {
		c.nodes = map[node.Scope]cachedNodes{}
	}
	if _, exists := c.nodes[scope]; !exists && len(c.nodes) >= maxCachedNodeScopes {
		for k, e := range c.nodes {
			if now.Sub(e.at) >= c.NodeCacheTTL {
				delete(c.nodes, k)
			}
		}
		for len(c.nodes) >= maxCachedNodeScopes {
			var oldestKey node.Scope
			var oldestSeq uint64
			first := true
			for k, e := range c.nodes {
				if first || e.usedSeq < oldestSeq {
					oldestKey, oldestSeq, first = k, e.usedSeq, false
				}
			}
			delete(c.nodes, oldestKey)
		}
	}
	c.nodeSeq++
	c.nodes[scope] = cachedNodes{list: list, at: now, usedSeq: c.nodeSeq}
	return list, nil
}

// Tools 返回 allow 白名单允许、对 target 可见的全部工具：进程内工具、沙箱工具、设备工具（按标签排序）。
func (c *Catalog) Tools(ctx context.Context, target Target, allow []string) ([]Tool, error) {
	var out []Tool
	var globs, sandboxGlobs, mcpPatterns, agentGlobs []string
	for _, a := range allow {
		if g, ok := strings.CutPrefix(a, AgentPrefix); ok {
			if _, err := path.Match(g, ""); err != nil {
				return nil, configError{fmt.Errorf("bad capability pattern %q: %w", a, err)}
			}
			agentGlobs = append(agentGlobs, g)
			continue
		}
		if p, ok := strings.CutPrefix(a, MCPPrefix); ok {
			mcpPatterns = append(mcpPatterns, p)
			continue
		}
		if g, ok := strings.CutPrefix(a, DevicePrefix); ok {
			if _, err := path.Match(g, ""); err != nil {
				return nil, configError{fmt.Errorf("bad capability pattern %q: %w", a, err)}
			}
			globs = append(globs, g)
			continue
		}
		if g, ok := strings.CutPrefix(a, SandboxPrefix); ok {
			if _, err := path.Match(g, ""); err != nil {
				return nil, configError{fmt.Errorf("bad capability pattern %q: %w", a, err)}
			}
			sandboxGlobs = append(sandboxGlobs, g)
			continue
		}
		if user, ok := c.UserTools[a]; ok {
			timeout := user.Timeout
			if c.UserTimeout != 0 {
				timeout = c.UserTimeout
			}
			out = append(out, Tool{Spec: user.Spec, NodeID: capname.UserNodeID, Capability: a,
				Timeout: timeout, ValidateUserArguments: user.Validate})
			continue
		}
		cp, ok := c.Local.Get(a)
		if !ok {
			return nil, configError{fmt.Errorf("unknown capability %q", a)}
		}
		out = append(out, Tool{Spec: cp.Spec(), Local: cp})
	}
	if c.MCP != nil && len(mcpPatterns) > 0 {
		tools, err := c.MCP.Tools(ctx, target.Scope.BusinessLine, mcpPatterns)
		if err != nil {
			return nil, err
		}
		out = append(out, byName(tools)...)
	}
	if c.Agents != nil && len(agentGlobs) > 0 {
		var agents []Tool
		for _, a := range c.Agents.Agents(target.Scope.BusinessLine, target.Scope.EndUser) {
			if !matchAny(agentGlobs, a.Name) {
				continue
			}
			desc := a.Description
			if desc == "" {
				desc = "把任务委托给 Agent " + a.Name
			}
			agents = append(agents, Tool{
				Spec:     Spec{Name: capname.Routed(capname.AgentLabel, a.Name), Description: desc, InputSchema: json.RawMessage(agentSchema), Risk: v1.Risk_RISK_LOW},
				TargetID: a.Name, Capability: a.Name, Timeout: a.Timeout,
			})
		}
		out = append(out, byName(agents)...)
	}
	if c.Sandbox != nil && target.SessionID != "" {
		for _, cs := range c.Sandbox.Specs {
			if matchAny(sandboxGlobs, cs.GetName()) {
				out = append(out, Tool{
					Spec:   Spec{Name: capname.Routed(capname.SandboxLabel, cs.GetName()), Description: cs.GetDescription(), InputSchema: json.RawMessage(cs.GetParamsSchemaJson()), Idempotent: cs.GetIdempotent(), Risk: cs.GetRisk()},
					NodeID: c.Sandbox.NodeID(target.SessionID), Capability: cs.GetName(),
					Timeout: time.Duration(cs.GetTimeoutSeconds()) * time.Second,
				})
			}
		}
	}
	if len(globs) == 0 || c.Nodes == nil {
		return out, nil
	}
	nodes, err := c.listNodes(ctx, target.Scope)
	if err != nil {
		return nil, err
	}
	var devices []Tool
	for _, n := range nodes {
		if node.Reserved(n.NodeID) || capname.IsReservedLabel(n.Label) {
			continue // 平台的 ID 与标签不属于设备（node.Hub.Connect 已拒绝，这里防御此前写入的登记）
		}
		for _, cs := range n.Capabilities {
			if !matchAny(globs, cs.GetName()) {
				continue
			}
			devices = append(devices, c.deviceTool(n, cs))
		}
	}
	return append(out, byName(devices)...), nil
}

// byName 按名称排序：工具定义是请求前缀的一部分，顺序不能随 Node 列表或 MCP Server 的返回顺序变化，
// 否则提供商的前缀缓存失效。
func byName(tools []Tool) []Tool {
	slices.SortFunc(tools, func(a, b Tool) int { return strings.Compare(a.Spec.Name, b.Spec.Name) })
	return tools
}

// Resolve 按工具名解析；不存在时返回 nil。
func (c *Catalog) Resolve(ctx context.Context, target Target, allow []string, name string) (*Tool, error) {
	tools, err := c.Tools(ctx, target, allow)
	if err != nil {
		return nil, err
	}
	for i := range tools {
		if tools[i].Spec.Name == name {
			return &tools[i], nil
		}
	}
	return nil, nil
}

func matchAny(globs []string, name string) bool {
	for _, g := range globs {
		if ok, _ := path.Match(g, name); ok {
			return true
		}
	}
	return false
}

// deviceTool 是设备能力对应的工具。描述只含设备的标签与类型，不含在线状态：工具定义在请求前缀中，手机等设备
// 频繁上下线会使同一 Run 中之后每次请求的前缀缓存失效。调用离线设备时 Run 挂起，设备被唤醒、上线后继续。
func (c *Catalog) deviceTool(n *node.Info, cs *v1.CapabilitySpec) Tool {
	schema := json.RawMessage(cs.GetParamsSchemaJson())
	if len(schema) == 0 {
		schema = json.RawMessage(`{"type":"object"}`)
	}
	timeout := time.Duration(cs.GetTimeoutSeconds()) * time.Second
	if timeout == 0 {
		timeout = c.DefaultTimeout
	}
	return Tool{
		Spec: Spec{
			Name:        capname.Routed(n.Label, cs.GetName()),
			Description: fmt.Sprintf("[设备 %s（%s）] %s", n.Label, n.Kind, cs.GetDescription()),
			InputSchema: schema,
			Idempotent:  cs.GetIdempotent(),
			Risk:        cs.GetRisk(),
		},
		NodeID: n.NodeID, Capability: cs.GetName(), Timeout: timeout,
	}
}

// MCPSource 提供业务线登记的远程 MCP 工具（mcpcap.Connector）。patterns 已去掉 "mcp:" 前缀。
type MCPSource interface {
	Tools(ctx context.Context, businessLine string, patterns []string) ([]Tool, error)
}
