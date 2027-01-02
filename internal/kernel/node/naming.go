package node

import "strings"

// 能力路由与平台保留节点命名约定（归属节点与能力扩展层，不进入 L0 纯核心）。
const (
	CapSeparator       = "__"
	AgentLabel         = "agent"
	platformNodePrefix = "@"
	UserNodeID         = platformNodePrefix + "user"
)

func RoutedCap(label, name string) string { return label + CapSeparator + name }
func IsReservedLabel(label string) bool   { return label == AgentLabel }
func IsReservedNode(id string) bool       { return strings.HasPrefix(id, platformNodePrefix) }
