package auth

import (
	"fmt"
	"slices"
	"sync/atomic"
)

// 端侧可达路由的能力组标签常量。
const (
	RouteSessionsCreate     = "sessions.create"
	RouteSessionsRead       = "sessions.read"
	RouteSessionsInput      = "sessions.input"
	RouteSessionsRedo       = "sessions.redo"
	RouteSessionsStream     = "sessions.stream"
	RouteSessionsInterrupt  = "sessions.interrupt"
	RouteSessionsClose      = "sessions.close"
	RouteSessionsDelete     = "sessions.delete"
	RouteSessionsApprovals  = "sessions.approvals"
	RouteSessionsAnswers    = "sessions.answers"
	RouteSessionsBackground = "sessions.background"
	RouteSessionsSpeech     = "sessions.speech"
	RouteSchedules          = "schedules"
	RouteMemories           = "memories"
	RouteGrants             = "grants"
	RouteArtifacts          = "artifacts"
	RouteNodes              = "nodes"
	RouteQuota              = "quota"
	RouteUsage              = "usage"
)

var validClientRouteGroups = map[string]bool{
	RouteSessionsCreate:     true,
	RouteSessionsRead:       true,
	RouteSessionsInput:      true,
	RouteSessionsRedo:       true,
	RouteSessionsStream:     true,
	RouteSessionsInterrupt:  true,
	RouteSessionsClose:      true,
	RouteSessionsDelete:     true,
	RouteSessionsApprovals:  true,
	RouteSessionsAnswers:    true,
	RouteSessionsBackground: true,
	RouteSessionsSpeech:     true,
	RouteSchedules:          true,
	RouteMemories:           true,
	RouteGrants:             true,
	RouteArtifacts:          true,
	RouteNodes:              true,
	RouteQuota:              true,
	RouteUsage:              true,
}

// ClientRouteSettings 声明业务线端侧用户令牌可访问的路由能力组白名单。
// Allow 为 nil 表示未配置白名单（兼容旧行为）；非 nil（含空列表 []）启用默认拒绝。
type ClientRouteSettings struct {
	Allow []string `yaml:"allow,omitempty"`
}

// ValidClientRouteGroup 报告 group 是否为已知的端侧路由能力组。
func ValidClientRouteGroup(group string) bool {
	return validClientRouteGroups[group]
}

// Validate 校验端侧路由白名单配置；未知或空能力组名称一律拒绝，防止配置拼写错误静默失效。
func (s ClientRouteSettings) Validate() error {
	for _, group := range s.Allow {
		if !ValidClientRouteGroup(group) {
			return fmt.Errorf("client_routes.allow: unknown route group %q", group)
		}
	}
	return nil
}

type clientPolicy struct {
	sessionCreationServiceOnly bool
	hasWhitelist               bool
	allowed                    map[string]bool
}

// ClientAccessPolicy 抽象端侧用户令牌的建会话与路由白名单策略；
// 内置 *ClientAccess 与外部 spi/auth.TenantDirectory 适配器均实现此接口。
type ClientAccessPolicy interface {
	AllowsSessionCreation(p Principal) bool
	AllowsRoute(p Principal, group string) bool
}

// ClientAccess 控制端侧用户令牌的建会话限制与默认拒绝路由白名单；服务令牌与开发模式不受其收紧影响。
type ClientAccess struct {
	lines atomic.Pointer[map[string]clientPolicy]
}

// NewClientAccess 根据业务线配置构建端侧访问策略并严格校验各业务线配置。
func NewClientAccess(lines []BusinessLine) (*ClientAccess, error) {
	access := &ClientAccess{}
	if err := access.Reload(lines); err != nil {
		return nil, err
	}
	return access, nil
}

// Reload 原子替换各业务线的端侧访问策略；任一校验失败时保留旧快照（Fail-Closed）。
func (a *ClientAccess) Reload(lines []BusinessLine) error {
	next := make(map[string]clientPolicy, len(lines))
	seen := make(map[string]bool, len(lines))
	for _, line := range lines {
		if line.Name == "" || seen[line.Name] {
			return fmt.Errorf("auth: business line name %q missing or duplicated", line.Name)
		}
		seen[line.Name] = true
		if err := line.ClientRoutes.Validate(); err != nil {
			return fmt.Errorf("auth: business line %q: %w", line.Name, err)
		}
		allowed := make(map[string]bool, len(line.ClientRoutes.Allow))
		for _, g := range slices.Clone(line.ClientRoutes.Allow) {
			allowed[g] = true
		}
		next[line.Name] = clientPolicy{
			sessionCreationServiceOnly: line.SessionCreationServiceOnly,
			hasWhitelist:               line.ClientRoutes.Allow != nil,
			allowed:                    allowed,
		}
	}
	a.lines.Store(&next)
	return nil
}

func (a *ClientAccess) policy(businessLine string) (clientPolicy, bool) {
	m := a.lines.Load()
	if m == nil {
		return clientPolicy{}, false
	}
	pol, ok := (*m)[businessLine]
	return pol, ok
}

// AllowsSessionCreation 报告身份 p 是否被允许通过端侧/外部创建会话入口新建 Session。
func (a *ClientAccess) AllowsSessionCreation(p Principal) bool {
	if a == nil || p.Unrestricted || p.Service() {
		return true
	}
	pol, ok := a.policy(p.BusinessLine)
	if !ok {
		return false
	}
	if pol.sessionCreationServiceOnly {
		return false
	}
	if pol.hasWhitelist {
		return pol.allowed[RouteSessionsCreate]
	}
	return true
}

// AllowsRoute 报告身份 p 是否被允许访问能力组 group 对应的端侧路由/操作。
func (a *ClientAccess) AllowsRoute(p Principal, group string) bool {
	if a == nil || p.Unrestricted || p.Service() {
		return true
	}
	pol, ok := a.policy(p.BusinessLine)
	if !ok {
		return false
	}
	if !pol.hasWhitelist {
		return true
	}
	return pol.allowed[group]
}
