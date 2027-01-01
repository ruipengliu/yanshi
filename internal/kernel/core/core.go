package core

import (
	"regexp"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// codedError 实现结构化安全错误码接口（SafeErrorCode），使外层 tracing.ErrorCode
// 无需让 core 反向依赖 internal/platform/tracing 即可识别全部核心哨兵错误。
type codedError struct {
	code string
	msg  string
}

func (e codedError) Error() string         { return e.msg }
func (e codedError) SafeErrorCode() string { return e.code }

func newError(code, msg string) error { return codedError{code: code, msg: msg} }

var (
	ErrConflict            = newError("conflict", "conflict")
	ErrInvalid             = newError("invalid_argument", "invalid argument")
	ErrNotFound            = newError("not_found", "not found")
	ErrTransition          = newError("effect_transition", "effect: invalid transition")
	ErrDenied              = newError("policy_denied", "disclosure denied")
	ErrWithdrawn           = newError("authority_withdrawn", "authority withdrawn")
	ErrSnapshotUnavailable = newError("snapshot_unavailable", "snapshot unavailable")
	ErrCheckUnavailable    = newError("policy_check_unavailable", "policy check unavailable")
)

// Decision 是纯状态转移函数产出的待提交事件批与唤醒意图（零 IO、无队列实现耦合）。
type Decision struct {
	Events          []*v1.Event
	Wake            bool
	PreserveEventID *v1.Event
}

// ExecutionEnvelope 构造属于系统控制面且绑定当前执行上下文的事件信封。
func ExecutionEnvelope(st *State, exec *Execution) *v1.EventEnvelope {
	e := &v1.EventEnvelope{
		BusinessLine: st.Created.GetBusinessLine(),
		EndUser:      st.Created.GetEndUser(),
		Provenance:   v1.Provenance_PROVENANCE_PLATFORM_SYSTEM,
	}
	if exec != nil {
		e.ExecId, e.ExecEpoch, e.BizVersion = exec.ExecID, exec.ExecEpoch, exec.BizVersion
	}
	return e
}

const (
	ArtifactURIScheme    = "artifact://"
	CapSeparator         = "__"
	AgentLabel           = "agent"
	SandboxLabel         = "sandbox"
	MCPToolPrefix        = "mcp_"
	ScheduleInputPrefix  = "schedule_"
	SandboxNodePrefix    = "sbx_"
	platformNodePrefix   = "@"
	DelegationNodePrefix = platformNodePrefix + "agent/"
	UserNodeID           = platformNodePrefix + "user"
)

var mcpToolName = regexp.MustCompile(`^` + MCPToolPrefix + `[a-z0-9][a-z0-9-]{0,23}` + CapSeparator + `[a-zA-Z0-9_-]+$`)

func ParseArtifactURI(uri string) (string, bool) {
	id, ok := strings.CutPrefix(uri, ArtifactURIScheme)
	return id, ok && id != ""
}

func RoutedCap(label, name string) string      { return label + CapSeparator + name }
func IsRoutedCap(name string) bool             { return strings.Contains(name, CapSeparator) }
func IsDelegationCap(name string) bool         { return strings.HasPrefix(name, AgentLabel+CapSeparator) }
func IsReservedLabel(label string) bool        { return label == SandboxLabel || label == AgentLabel }
func IsMCPCap(name string) bool                { return mcpToolName.MatchString(name) }
func IsScheduleInput(id string) bool           { return strings.HasPrefix(id, ScheduleInputPrefix) }
func SandboxNodeID(sessionID string) string    { return SandboxNodePrefix + sessionID }
func IsSandboxNode(id string) bool             { return strings.HasPrefix(id, SandboxNodePrefix) }
func DelegationNodeID(sessionID string) string { return DelegationNodePrefix + sessionID }
func IsDelegationNode(id string) bool          { return strings.HasPrefix(id, DelegationNodePrefix) }
func DelegationSession(id string) string       { return strings.TrimPrefix(id, DelegationNodePrefix) }
func IsReservedNode(id string) bool {
	return IsSandboxNode(id) || strings.HasPrefix(id, platformNodePrefix)
}
