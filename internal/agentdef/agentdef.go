// Package agentdef 加载版本化的 AgentDef。
//
// AgentDef 是业务线声明 Agent 的方式：YAML 文件，每个文件一个 (name, version)。
// Session 创建时固定 AgentDef 版本，之后的 Run 都按该版本执行。
package agentdef

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/session"
)

type Def struct {
	Name    string `yaml:"name"`
	Version string `yaml:"version"`
	// Description 一两句话说明这个 Agent 擅长什么、不做什么；其他 Agent 委托给它时，它是工具说明
	// （docs/design/m5-multi-agent.md §3）。
	Description string `yaml:"description"`
	// Instructions 是系统指令。
	Instructions string `yaml:"instructions"`
	// Model 是 "provider/model" 形式的模型引用。
	Model string `yaml:"model"`
	// Loop 指定业务线登记的外部循环；未声明时使用内置循环。Model 仍供上下文压缩使用。
	Loop         *Loop    `yaml:"loop"`
	Capabilities []string `yaml:"capabilities"`
	// MaxTurns 限制一个 Run 内循环输出的次数，内置与外部循环共用。
	MaxTurns int `yaml:"max_turns"`
	// Context 控制上下文窗口与压缩（docs/design/m2-long-runs.md §4）。
	Context Context `yaml:"context"`
	// Memory 控制 Run 开始时的召回（docs/design/m4-memory-grant.md §3）。能否写入由能力白名单中
	// 是否包含 memory_save 决定。
	Memory MemoryConfig `yaml:"memory"`
	// Call 配置 Session 中的 Call（全双工语音通话，docs/design/m3-call.md）；Model 为空表示不支持通话。
	Call CallConfig `yaml:"call"`
	// Delegation 是委托的限制（docs/design/m5-multi-agent.md §4）。
	Delegation DelegationConfig `yaml:"delegation"`
	// Streams 是本 Agent 的 Session 接收的流（ADR-0039，docs/design/m5-inputs-triggers-loops.md §5）；为空表示不接收
	// Capture。只有整理采集的 Agent 声明：旁听转写的保留期短，写进长期保留的 Session 就失去了分级保留（ADR-0037）。
	Streams []Stream `yaml:"streams"`
}

// Loop 只决定每一步的回复与调用，动作仍由平台执行（ADR-0041）。
type Loop struct {
	Server string `yaml:"server"`
}

// Stream 是 AgentDef 对一个流的声明。
type Stream struct {
	// Name 是平台登记的流名（session.KnownStream），如 "transcript"。
	Name string `yaml:"name"`
	// ExchangeGap 是交谈间隔：相邻两段的说话时间相隔超过它，就是两段交谈（docs/design/captures.md §5），
	// 默认 5 分钟。一个 Session 中沿用第一次提交的读取位置中的值，改动从新的 Session 起生效。
	ExchangeGap time.Duration `yaml:"exchange_gap"`
	Trigger     *Trigger      `yaml:"trigger"`
}

// Trigger 是流静默之后开启 Run 的声明（ADR-0040）；按钟点的整理由业务线提交。
type Trigger struct {
	Quiet time.Duration `yaml:"quiet"`
	Input string        `yaml:"input"`
}

// DefaultExchangeGap 是交谈间隔的默认值。
const DefaultExchangeGap = 5 * time.Minute

// Stream 返回对流 name 的声明；d 为 nil 时没有声明。
func (d *Def) Stream(name string) (*Stream, bool) {
	if d == nil {
		return nil, false
	}
	for i := range d.Streams {
		if d.Streams[i].Name == name {
			return &d.Streams[i], true
		}
	}
	return nil, false
}

// NextTrigger 返回最早的未消费触发。截止时间取写入时间，设备时钟不影响调度；读取间隔一旦固定，静默期不能比它短。
func (d *Def) NextTrigger(st *session.State) (*Stream, time.Time) {
	if st.Closed != nil || st.Active() != nil {
		return nil, time.Time{}
	}
	var next *Stream
	var at time.Time
	for i := range d.Streams {
		s := &d.Streams[i]
		pos := st.Captures.Streams[s.Name]
		if s.Trigger == nil || pos.LastSeq <= pos.TriggeredSeq {
			continue
		}
		quiet := s.Trigger.Quiet
		if rd := st.Captures.Read[s.Name]; rd != nil {
			quiet = max(quiet, time.Duration(rd.GetExchangeGapMs())*time.Millisecond)
		}
		due := pos.LastAt.Add(quiet)
		if next == nil || due.Before(at) || (due.Equal(at) && s.Name < next.Name) {
			next, at = s, due
		}
	}
	return next, at
}

// DelegationConfig 限制委托。Timeout 属于被委托的 Agent（它多久应当做完）；MaxDepth 与 MaxFanout 属于委托方。
type DelegationConfig struct {
	// Timeout 是委托给本 Agent 的任务的时限，默认 1 小时；到期父调用得到超时错误，子 Run 被中断。
	Timeout time.Duration `yaml:"timeout"`
	// MaxDepth 是本 Agent 作为委托方时允许的委托链深度（含本层；顶层 Session 为第 1 层），默认 2：顶层可以委托，
	// 被委托的子 Session 不再委托。
	MaxDepth int `yaml:"max_depth"`
	// MaxFanout 是本 Agent 的一个 Run 同时未完成的委托数上限，默认 4。
	MaxFanout int `yaml:"max_fanout"`
}

// CallConfig 是通话中语音模型的配置。语音模型只负责对话；需要能力的工作经 run_task 交给本 AgentDef 的 Run 执行。
type CallConfig struct {
	// Model 是实时语音模型引用，如 "volc/1.2.6.1"。
	Model string `yaml:"model"`
	// Voice 是音色 ID，留空使用提供商的默认音色。
	Voice string `yaml:"voice"`
	// Instructions 是语音模型的系统指令（人设、说话风格）；run_task 的用法由工具说明给出。
	Instructions string `yaml:"instructions"`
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
	// SummaryModel 是生成摘要的模型引用，留空表示与 Def.Model 相同。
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

func (c *Context) validate() error {
	switch c.Scope {
	case "":
		c.Scope = ScopeSession
	case ScopeSession, ScopeRun:
	default:
		return fmt.Errorf("context: scope must be %s or %s, not %q", ScopeSession, ScopeRun, c.Scope)
	}
	if c.Window == 0 {
		c.Window = 64000
	}
	if c.CompactAt == 0 {
		c.CompactAt = 0.75
	}
	if c.KeepRecent == 0 {
		c.KeepRecent = c.Window / 8
	}
	if c.MaxToolResult == 0 {
		c.MaxToolResult = c.Window / 8
	}
	// 保留量与单条结果都必须明显小于阈值，否则压缩后仍可能立即超限、无法收敛。
	switch {
	case c.Window < 0 || c.CompactAt <= 0 || c.CompactAt > 0.95:
		return fmt.Errorf("context: window must be positive and compact_at in (0, 0.95]")
	case c.KeepRecent < 0 || c.KeepRecent > c.Threshold()/2:
		return fmt.Errorf("context: keep_recent must be at most half of window × compact_at")
	case c.MaxToolResult < 0 || c.MaxToolResult > c.Window/4:
		return fmt.Errorf("context: max_tool_result must be at most a quarter of window")
	}
	return nil
}

func (d *Def) Ref() *v1.AgentRef { return &v1.AgentRef{Name: d.Name, Version: d.Version} }

var nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)
var loopNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,23}$`)

func (d *Def) validate() error {
	if !nameRE.MatchString(d.Name) || d.Version == "" || d.Model == "" {
		return fmt.Errorf("agent %q@%q: name, version and model are required", d.Name, d.Version)
	}
	if d.Loop != nil && !loopNameRE.MatchString(d.Loop.Server) {
		return fmt.Errorf("agent %s@%s: loop requires a registered server name", d.Name, d.Version)
	}
	if d.MaxTurns <= 0 {
		d.MaxTurns = 16
	}
	if d.Delegation.Timeout <= 0 {
		d.Delegation.Timeout = time.Hour
	}
	if d.Delegation.MaxDepth <= 0 {
		d.Delegation.MaxDepth = 2
	}
	if d.Delegation.MaxFanout <= 0 {
		d.Delegation.MaxFanout = 4
	}
	if err := d.Context.validate(); err != nil {
		return fmt.Errorf("agent %s@%s: %w", d.Name, d.Version, err)
	}
	seen := map[string]bool{}
	for i := range d.Streams {
		st := &d.Streams[i]
		switch {
		case !session.KnownStream(st.Name):
			return fmt.Errorf("agent %s@%s: unknown stream %q", d.Name, d.Version, st.Name)
		case seen[st.Name]:
			return fmt.Errorf("agent %s@%s: stream %q declared twice", d.Name, d.Version, st.Name)
		case st.ExchangeGap < 0:
			return fmt.Errorf("agent %s@%s: stream %q: negative exchange_gap", d.Name, d.Version, st.Name)
		case st.ExchangeGap == 0:
			st.ExchangeGap = DefaultExchangeGap
		}
		seen[st.Name] = true
		if t := st.Trigger; t != nil {
			if t.Quiet < st.ExchangeGap || t.Quiet <= 0 || strings.TrimSpace(t.Input) == "" {
				return fmt.Errorf("agent %s@%s: stream %q: trigger requires input and quiet >= exchange_gap", d.Name, d.Version, st.Name)
			}
		}
	}
	return nil
}

type Registry struct {
	defs map[string]map[string]*Def
	// latest 记录每个 name 最后加载的版本（按文件名排序），是没有发布配置时的默认版本。
	latest map[string]string
	// releases 是发布配置（灰度与撤回），运行中可替换。
	releases atomic.Pointer[Releases]
}

func NewRegistry(defs ...*Def) (*Registry, error) {
	r := &Registry{defs: map[string]map[string]*Def{}, latest: map[string]string{}}
	for _, d := range defs {
		if err := r.add(d); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (r *Registry) add(d *Def) error {
	if err := d.validate(); err != nil {
		return err
	}
	if r.defs[d.Name] == nil {
		r.defs[d.Name] = map[string]*Def{}
	}
	if _, dup := r.defs[d.Name][d.Version]; dup {
		return fmt.Errorf("agent %s@%s defined twice", d.Name, d.Version)
	}
	r.defs[d.Name][d.Version] = d
	r.latest[d.Name] = d.Version
	return nil
}

// ReleasesFile 是发布配置在 AgentDef 目录中的文件名；LoadDir 跳过它。
const ReleasesFile = "releases.yaml"

// LoadDir 加载 dir 下所有 *.yaml 文件（发布配置除外）。
func LoadDir(dir string) (*Registry, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	r, _ := NewRegistry()
	for _, f := range files {
		if filepath.Base(f) == ReleasesFile {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		// 严格解析：未知的键（拼错的、已删除的字段，如旧的 captures: true）报错，而不是被静默忽略。
		d := &Def{}
		dec := yaml.NewDecoder(bytes.NewReader(b))
		dec.KnownFields(true)
		if err := dec.Decode(d); err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		if err := r.add(d); err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
	}
	return r, nil
}

func (r *Registry) Get(ref *v1.AgentRef) (*Def, error) {
	d, ok := r.defs[ref.GetName()][ref.GetVersion()]
	if !ok {
		return nil, fmt.Errorf("agent %s@%s not found", ref.GetName(), ref.GetVersion())
	}
	return d, nil
}

// Latest 返回 name 的默认版本。
func (r *Registry) Latest(name string) (*Def, error) {
	v, ok := r.latest[name]
	if !ok {
		return nil, fmt.Errorf("agent %q not found", name)
	}
	return r.defs[name][v], nil
}

// All 返回全部已加载的 AgentDef（按名称、版本排序）。
func (r *Registry) All() []*Def {
	var out []*Def
	for _, versions := range r.defs {
		for _, d := range versions {
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Version < out[j].Version
	})
	return out
}
