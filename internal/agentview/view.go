// Package agentview 定义入口 A 使用的已固定定义视图及版本选择接口。
package agentview

import (
	"time"

	v1 "yanshi/gen/yanshi/v1"
)

// Definition 是已校验的固定版本。查询返回独立副本，供现行 Worker 和能力入口读取。
type Definition struct {
	Name, Version string
	Instructions  string
	Model         string
	Loop          *LoopRef
	Capabilities  []string
	MaxTurns      int
	Context       Context
	Memory        MemoryConfig
	Delegation    DelegationConfig
}

// Pinned 查询已经固定版本的执行参数与能力上界。
type Pinned interface {
	Pinned(*v1.AgentRef) (*Definition, error)
}

// Selector 将发布选择交给上层，内核写入选择结果并继续使用事件投影。
type Selector interface {
	Select(name, version, endUser string) (*v1.AgentRef, error)
	Replacement(*v1.AgentRef) (*v1.AgentRef, bool)
}

type Directory interface {
	Pinned
	Selector
}

// Label 是指标与用量中标识版本的字符串 name@version。
func Label(ref *v1.AgentRef) string { return ref.GetName() + "@" + ref.GetVersion() }

// LoopRef 指向 loops/*.yaml 中的一个外部循环登记。登记以 (业务线, 名称) 为键：按 Session 的业务线解析，
// 其他业务线的 Session 用这个 AgentDef 时 Run 以配置错误失败（ADR-0062 第 7 条）。
type LoopRef struct {
	Server string `yaml:"server"`
	// Models 是外部服务经内核模型端点可以使用的模型（"provider/model"，ADR-0063 第 3 条）；评测的模型覆盖替换它。
	// 为空时外部服务自带模型、按步计价（ADR-0062）；非空时它须只经端点调用模型，这是登记的要求。
	Models []string `yaml:"models"`
}

// DelegationConfig 限制委托。Timeout 属于被委托的 Agent（它多久应当做完）；MaxDepth 与 MaxFanout 属于委托方。
type DelegationConfig struct {
	// Timeout 是委托给本 Agent 的任务的时限，默认 1 小时；到期父调用得到超时错误，子 Run 被中断。
	Timeout time.Duration `yaml:"timeout"`
	// MaxDepth 是本 Agent 作为委托方时允许的委托链深度（含本层；顶层 Session 为第 1 层），默认 2：顶层可以委托，
	// 被委托的子 Session 不再委托。
	MaxDepth int `yaml:"max_depth"`
	// MaxFanout 是本 Agent 的一个 Session 同时未完成的委托数上限（含已转入后台、尚未了结的，ADR-0058），默认 4。
	MaxFanout int `yaml:"max_fanout"`
	// BackgroundAfter 属于被委托的 Agent：委托给它的任务派发后超过这么久仍未完成，父 Run 不再等待，委托转入后台，
	// 结果之后作为一条输入送达（ADR-0058）。默认 60 秒；负数表示不转后台（父 Run 一直等到 Timeout）。
	BackgroundAfter time.Duration `yaml:"background_after"`
}

type MemoryConfig struct {
	// Recall 是每个 Run 开始时召回的条数；0 表示不召回。
	Recall int `yaml:"recall"`
}

// Context 是上下文压缩策略的参数，单位均为（估算的）token。
type Context struct {
	// Window 是模型的上下文窗口。
	Window int `yaml:"window"`
	// CompactAt 是触发压缩的比例：估算请求大小超过 Window × CompactAt 时压缩。
	CompactAt float64 `yaml:"compact_at"`
	// KeepRecent 是压缩后保留原文的历史量。
	KeepRecent int `yaml:"keep_recent"`
	// MaxToolResult 是单条调用结果在上下文中的上限，超出部分截断（日志中保留全文）。
	MaxToolResult int `yaml:"max_tool_result"`
	// SummaryModel 是生成摘要的模型引用，留空表示与 Def.Model 相同；外部循环的 AgentDef 没有 Model，见 Def.validate。
	SummaryModel string `yaml:"summary_model"`
	// Scope 是模型上下文的范围：ScopeSession（默认）含整个 Session 的历史；ScopeRun 只含当前 Run 的事件，供每次输入
	// 彼此独立、靠外部状态衔接的 Agent（docs/design/m2-long-runs.md §2）。
	Scope string `yaml:"scope"`
}

const (
	ScopeSession = "session"
	ScopeRun     = "run"
)

// Threshold 是触发压缩的请求大小。
func (c Context) Threshold() int { return int(float64(c.Window) * c.CompactAt) }
