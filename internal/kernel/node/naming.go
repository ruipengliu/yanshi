package node

import "strings"

// 能力路由与平台保留节点命名约定（归属节点与能力扩展层，不进入 L0 纯核心）。
const (
	CapSeparator         = "__"
	AgentLabel           = "agent"
	SandboxLabel         = "sandbox"
	SandboxNodePrefix    = "sbx_"
	platformNodePrefix   = "@"
	DelegationNodePrefix = platformNodePrefix + "agent/"
	UserNodeID           = platformNodePrefix + "user"
)

func RoutedCap(label, name string) string      { return label + CapSeparator + name }
func IsReservedLabel(label string) bool        { return label == SandboxLabel || label == AgentLabel }
func SandboxNodeID(sessionID string) string    { return SandboxNodePrefix + sessionID }
func IsSandboxNode(id string) bool             { return strings.HasPrefix(id, SandboxNodePrefix) }
func DelegationNodeID(sessionID string) string { return DelegationNodePrefix + sessionID }
func IsDelegationNode(id string) bool          { return strings.HasPrefix(id, DelegationNodePrefix) }
func DelegationSession(id string) string       { return strings.TrimPrefix(id, DelegationNodePrefix) }
func IsReservedNode(id string) bool {
	return IsSandboxNode(id) || strings.HasPrefix(id, platformNodePrefix)
}
