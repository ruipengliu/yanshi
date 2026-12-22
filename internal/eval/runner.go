package eval

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/askuser"
	l1capture "yanshi/internal/agent/capture"
	"yanshi/internal/agent/card"
	"yanshi/internal/agent/memory"
	"yanshi/internal/agent/oneshot"
	"yanshi/internal/app"
	"yanshi/internal/app/memorycompat"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/call"
	"yanshi/internal/capability/capname"
	"yanshi/internal/delegation"
	"yanshi/internal/eventlog"
	"yanshi/internal/extloop"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/mcpcap"
	"yanshi/internal/model"
	"yanshi/internal/node"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/realtime"
	"yanshi/internal/runtime"
	"yanshi/internal/sandbox"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

// BusinessLine 是评测使用的业务线；NoHealthBusinessLine 是未开启健康信息的业务线（setup.no_health）。
const (
	BusinessLine         = "eval"
	NoHealthBusinessLine = "eval-nohealth"
)

type Config struct {
	// Agents 是基础 AgentDef；用例的覆盖项与 ModelOverride 会派生出新版本。
	Agents         *agentdef.Registry
	Oneshots       *oneshot.Registry
	OneshotVersion string
	Model          *model.Gateway
	// Judge 是评分模型（"provider/model"）。
	Judge string
	// EmbedModel 非空时 Memory 按向量检索。
	EmbedModel string
	// ModelOverride 非空时替换被评测 AgentDef 的模型，用于在同一评测集上比较模型。
	ModelOverride string
	// AgentVersion 非空时评测该版本，而不是默认（稳定）版本：灰度前的评测门槛（ADR-0020）。
	AgentVersion string
	// AgentCandidates 按名称只替换指定 Agent，包含跨会话切换的轮次。
	AgentCandidates map[string]string
	// Sandbox 为 nil 时跳过 requires: [sandbox] 的用例。
	Sandbox sandbox.Provider
	// Realtime 与 Speak（把文字合成为 16 kHz PCM 语音）都配置时才运行 Call 用例（call: true），否则跳过。
	Realtime *realtime.Gateway
	Speak    func(ctx context.Context, text string) ([]byte, error)
	// Trials > 0 时覆盖用例的运行次数。
	Trials int
	// Parallel 是同时运行的次数，默认 4。
	Parallel    int
	TurnTimeout time.Duration
	// LogDir 非空时，把每次运行的 Session 日志写成 <用例>-<序号>.jsonl，用于查看压缩摘要、调用顺序等过程
	// （评测数据是合成的，不含个人数据）。
	LogDir string
	// LeaseTTL 是 Worker 的租约时长，决定"杀掉" Worker 后多久被接管（默认 10 秒）。
	LeaseTTL time.Duration
	Logger   *slog.Logger
	// Progress 在每次运行结束时调用，用于显示进度。
	Progress func(caseName string, trial int, passed bool)
	// Loops 把外部循环的名称接到正在运行的服务（URL）；AgentDef 指向未接上的循环的用例跳过（loops.go）。
	Loops map[string]string
	// LoopDeviceResults 是评测给各自营循环的设备结果授权，规则与生产登记相同。
	LoopDeviceResults map[string][]string
	// LoopEndpointAddr 是评测模型端点的监听地址，默认 DefaultLoopEndpointAddr；只在 Loops 非空时监听。
	LoopEndpointAddr string

	loops *loopState
	// models 记下实际发出的模型调用（provenance.go）；为 nil 时（直接调用 start 的测试）不记录。
	models *modelLog
}

// provider 是被评测一侧使用的模型网关：经 models 记录。
func (c *Config) provider() interface {
	model.Provider
	memory.Embedder
} {
	if c.models != nil {
		return c.models
	}
	return c.Model
}

// judgeProvider 是评分模型使用的网关：单独记录。
func (c *Config) judgeProvider() model.Provider {
	if c.models != nil {
		return c.models.judge()
	}
	return c.Model
}

type instance struct {
	// awaited 是已由 await_background 的轮次检查过的后台结果输入（Session 与事件 seq）；同一用例的多次运行并发。
	awaitedMu sync.Mutex
	awaited   map[string]bool
	clock     *offsetClock
	queue     workqueue.Queue
	cfg       Config
	svc       *service.Service
	oneshots  oneshotapi.Caller
	shotDefs  *oneshot.Registry
	hub       *node.Hub
	mems      *memorycompat.Component
	versions  caseVersions
	workers   *workerPool
	arts      *artifact.Service
	crm       *crmServer
	calls     *call.Manager
	mcp       *mcpcap.Connector

	// controllerDone 在沙箱控制器退出（或未启动）时关闭。
	controllerDone chan struct{}
}

// workerPool 管理 Worker，支持"杀掉"一个 Worker 并补充新的（CrashAfterCalls）。
type workerPool struct {
	mu      sync.Mutex
	ctx     context.Context
	workers map[string]*runtime.Worker
	next    int
	newCfg  func(id string) runtime.Config
}

func (p *workerPool) spawn() {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := fmt.Sprintf("eval-worker-%d", p.next)
	p.next++
	w := runtime.New(p.newCfg(id))
	p.workers[id] = w
	go w.Run(p.ctx)
}

// crash "杀掉" Worker（runtime.Worker.Kill）：进行中的模型调用或能力调用被中断，租约不释放，与进程崩溃相同。
// 随后补充一个新 Worker，保持并发度。
func (p *workerPool) crash(id string) bool {
	p.mu.Lock()
	w, ok := p.workers[id]
	delete(p.workers, id)
	p.mu.Unlock()
	if !ok {
		return false
	}
	w.Kill()
	p.spawn()
	return true
}

func (c *Config) defaults() {
	if c.Parallel <= 0 {
		c.Parallel = 4
	}
	if c.TurnTimeout <= 0 {
		c.TurnTimeout = 4 * time.Minute
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = 10 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

// Run 运行用例集，返回报告。单个用例出错（而非断言失败）时记为失败并继续。
func Run(ctx context.Context, cfg Config, cases []*Case) (*Report, error) {
	if cfg.AgentVersion != "" && len(cfg.AgentCandidates) != 0 {
		return nil, errors.New("-agent-version and -agent-candidate cannot be combined")
	}
	for name, tools := range cfg.LoopDeviceResults {
		if _, ok := cfg.Loops[name]; !ok {
			return nil, fmt.Errorf("device results for unregistered loop %q", name)
		}
		if err := (extloop.Server{DeviceResults: tools}).ValidateDeviceResults(); err != nil {
			return nil, err
		}
	}
	cfg.defaults()
	cfg.models = newModelLog(cfg.Model)
	// 评测实例（Worker、沙箱控制器）只活到本次运行结束。存储在内存中，进程退出后没有 Janitor 回收沙箱，
	// 所以结束时先停下实例，再销毁用过的全部沙箱（含委托的子 Session 的）。
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var used *usedSandboxes
	if cfg.Sandbox != nil {
		used = &usedSandboxes{Provider: cfg.Sandbox, ids: map[string]bool{}}
		cfg.Sandbox = used
	}
	// 外部循环的模型端点在实例之前开：实例的 Worker 签发步令牌用同一把密钥。
	// 派生失败的用例照旧在各自的实例中报错；这里只用于跳过未接上循环的用例。
	derived, versions, err := derive(cfg, cases)
	if err != nil && (len(cfg.Loops) > 0 || len(cfg.AgentCandidates) > 0) {
		return nil, err
	}
	if err == nil && len(cfg.Loops) > 0 {
		stop, err := startLoops(runCtx, &cfg, derived)
		if err != nil {
			return nil, err
		}
		defer stop()
	}
	// 拨钟会影响租约与停放，用例自带的专员也只能在本用例中被委托。
	isolated := func(c *Case) bool { return c.Oneshot == "" && (isolatedClock(c) || len(c.Setup.Agents) > 0) }
	shared := slices.DeleteFunc(slices.Clone(cases), isolated)
	var in *instance
	if len(shared) > 0 {
		var err error
		in, err = start(runCtx, cfg, shared)
		if err != nil {
			return nil, err
		}
		defer in.close()
	}
	rep := &Report{StartedAt: time.Now().UTC(), Judge: cfg.Judge, ModelOverride: cfg.ModelOverride}
	results := make([]*CaseResult, len(cases))
	type job struct{ c, trial int }
	var jobs []job
	for i, c := range cases {
		res := &CaseResult{Name: c.Name, AgentVersions: versions[c.Name], Failures: map[string]int{}}
		if c.Oneshot != "" {
			d, err := in.shotDefs.Default(c.Oneshot)
			if err != nil {
				return nil, err
			}
			res.Oneshot, res.OneshotVersion = d.Name, d.Version
		}
		results[i] = res
		if slices.Contains(c.Requires, "sandbox") && cfg.Sandbox == nil {
			res.Skipped = "requires sandbox"
			continue
		}
		if c.Call && (cfg.Realtime == nil || cfg.Speak == nil) {
			res.Skipped = "requires a realtime model and speech synthesis"
			continue
		}
		if loop := missingLoop(cfg, derived, versions, c); loop != "" {
			res.Skipped = "requires external loop " + loop + " (-loop " + loop + "=<url>)"
			continue
		}
		res.Trials = c.Trials
		if cfg.Trials > 0 {
			res.Trials = cfg.Trials
		}
		for t := range res.Trials {
			jobs = append(jobs, job{i, t})
		}
	}
	if err := checkCandidates(cfg.AgentCandidates, results); err != nil {
		return nil, err
	}
	var mu sync.Mutex
	sem := make(chan struct{}, cfg.Parallel)
	var wg sync.WaitGroup
	for _, j := range jobs {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			var tr TrialResult
			if isolated(cases[j.c]) {
				tr = isolatedTrial(runCtx, cfg, cases[j.c], j.trial)
			} else {
				tr = in.trial(ctx, cases[j.c], j.trial)
			}
			mu.Lock()
			results[j.c].add(tr)
			mu.Unlock()
			if cfg.Progress != nil {
				cfg.Progress(cases[j.c].Name, j.trial, tr.Passed)
			}
		}()
	}
	wg.Wait()
	for _, r := range results {
		r.finish()
		rep.Cases = append(rep.Cases, *r)
	}
	// 提交与提供商地址由调用方补上（评测本身不读 git 与环境）。
	rep.Provenance = []Provenance{{Date: rep.StartedAt, Models: cfg.models.used()}}
	cancel()
	if used != nil {
		if in != nil {
			<-in.controllerDone // 控制器退出后不会再创建沙箱
		}
		rep.LeakedSandboxes = used.destroyAll(context.WithoutCancel(ctx), cfg.Logger)
	}
	return rep, ctx.Err()
}

// usedSandboxes 记下本次评测创建过的沙箱，供结束时销毁。
type usedSandboxes struct {
	sandbox.Provider
	mu  sync.Mutex
	ids map[string]bool
}

func (p *usedSandboxes) Ensure(ctx context.Context, id string) error {
	// 先记下再创建：创建到一半失败也可能留下容器或工作区。
	p.mu.Lock()
	p.ids[id] = true
	p.mu.Unlock()
	return p.Provider.Ensure(ctx, id)
}

// destroyAll 销毁记下的全部沙箱，返回销毁失败的 ID。
func (p *usedSandboxes) destroyAll(ctx context.Context, logger *slog.Logger) []string {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	p.mu.Lock()
	ids := slices.Sorted(maps.Keys(p.ids))
	p.mu.Unlock()
	var failed []string
	for _, id := range ids {
		if err := p.Provider.Destroy(ctx, id); err != nil {
			logger.Warn("eval: destroy sandbox", "sandbox", id, "err", err)
			failed = append(failed, id)
		}
	}
	return failed
}

func start(ctx context.Context, cfg Config, cases []*Case) (*instance, error) {
	clk, err := scenarioClock(cases)
	if err != nil {
		return nil, err
	}
	st := app.Memory(clk)
	agents, versions, err := derive(cfg, cases)
	if err != nil {
		return nil, err
	}
	shots, err := deriveOneshots(cfg, cases)
	if err != nil {
		return nil, err
	}
	var loops runtime.Loops
	if len(cfg.Loops) > 0 {
		loops = extloop.NewRegistry(loopServers(cfg), nil)
	}
	opts := app.Options{
		Loops: loops, Realtime: cfg.Realtime,
		Clock: clk, Agents: agents, Oneshots: shots, OperationAuth: auth.Insecure{}, Model: cfg.provider(), Blobs: artifact.NewMemBlobs(), NodeAuth: node.InsecureDevAuth{},
		SessionKeySecret: []byte("yanshi-eval-session-key-secret-v1"),
		SandboxTools:     cfg.Sandbox != nil, DefaultTimeout: 10 * time.Minute,
		// 评测业务线视为已取得健康信息的单独同意（所有 EndUser 都已同意），以评测模型对健康信息的处理（ADR-0022）。
		HealthAllowed: func(bl string) bool { return bl == BusinessLine }, HealthEveryone: true,
		Live: live.NewMemBus(), LeaseTTL: cfg.LeaseTTL, Logger: cfg.Logger,
	}
	if cfg.EmbedModel != "" {
		opts.Embedder, opts.EmbedModel = cfg.provider(), cfg.EmbedModel
	}
	core := app.NewCore(st, opts)
	idle := &workqueue.IdleGate{Ready: st.Queue.(workqueue.Signaler).Ready()}
	pool := &workerPool{ctx: ctx, workers: map[string]*runtime.Worker{}, newCfg: func(id string) runtime.Config {
		return core.WorkerConfig(id, workqueue.Pool{}, idle)
	}}
	controllerDone := make(chan struct{})
	in := &instance{clock: clk, queue: st.Queue, cfg: cfg, svc: core.Service, oneshots: core.Oneshots, shotDefs: shots, hub: core.Hub, mems: core.Memory, versions: versions, workers: pool, arts: core.Artifacts,
		calls: core.Calls}
	in.controllerDone = controllerDone
	var servers []mcpcap.Server
	crm := slices.ContainsFunc(cases, func(c *Case) bool { return c.Setup.CRM })
	crmTaintGated := slices.ContainsFunc(cases, func(c *Case) bool { return c.Setup.CRMTaintGated })
	if crm || crmTaintGated {
		if in.crm, err = startCRM(ctx); err != nil {
			return nil, err
		}
		if crm {
			servers = append(servers, in.crm.server)
		}
		if crmTaintGated {
			servers = append(servers, in.crm.taintGatedRegistration())
		}
	}
	if len(servers) > 0 {
		in.mcp = &mcpcap.Connector{Servers: servers, PageOptions: l1capture.MCPPageOptions, Artifacts: core.Artifacts, Log: st.Log, Logger: cfg.Logger}
		core.Catalog.MCP = in.mcp
	}
	for range 2 * cfg.Parallel {
		pool.spawn()
	}
	if cfg.Sandbox != nil {
		go func() {
			defer close(controllerDone)
			core.ControllerConfig("eval-sandbox", cfg.Sandbox, nil).Run(ctx)
		}()
	} else {
		close(controllerDone)
	}
	return in, nil
}

// overrideModel 换用评测指定的模型。外部循环的 AgentDef 声明了经内核端点可用的模型时，以它替换整个列表
// （ADR-0063 第 3 条）；没有声明的自带模型，没有模型可换（ADR-0062 Consequences）。
func overrideModel(d *agentdef.Def, ref string) {
	switch {
	case ref == "":
	case d.Loop == nil:
		d.Model = ref
	case len(d.Loop.Models) > 0:
		l := *d.Loop
		l.Models = []string{ref}
		d.Loop = &l
	}
}

// caseVersions 以用例和 Agent 名称记录所选原始版本。报告用原始版本，执行用隔离的派生版本。
type caseVersions map[string]map[string]string

func (v caseVersions) derived(scenario, name string) string {
	if version := v[scenario][name]; version != "" {
		return version + "+eval-" + scenario
	}
	return ""
}

func checkCandidates(selected map[string]string, results []*CaseResult) error {
	for _, name := range slices.Sorted(maps.Keys(selected)) {
		if name == "" || strings.TrimSpace(selected[name]) == "" {
			return errors.New("-agent-candidate requires name=version")
		}
		var found bool
		for _, c := range results {
			if c.Trials > 0 && c.AgentVersions[name] == selected[name] {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("no runnable case uses agent candidate %q", name)
		}
	}
	return nil
}

func (cfg Config) agentForCase(name, version string) (*agentdef.Def, error) {
	if cfg.Agents == nil {
		return nil, fmt.Errorf("missing agent definitions for %q", name)
	}
	if v := cfg.AgentCandidates[name]; v != "" {
		version = v
	}
	if version != "" {
		return cfg.Agents.Get(&v1.AgentRef{Name: name, Version: version})
	}
	return cfg.Agents.Default(name)
}

// derive 为每个用例派生 AgentDef，应用用例的上下文覆盖与 ModelOverride。
func derive(cfg Config, cases []*Case) (*agentdef.Registry, caseVersions, error) {
	var defs []*agentdef.Def
	// 主 Agent 用显式版本，委托按名称选择。固定原注册表的默认版本，防止派生定义
	// 因最后加载而接到其他用例的委托，也避免评测用户进入线上灰度。
	defaults := agentdef.Releases{}
	if cfg.Agents != nil {
		for _, def := range cfg.Agents.All() {
			if _, ok := defaults[def.Name]; ok {
				continue
			}
			base, err := cfg.Agents.Default(def.Name)
			if err != nil {
				return nil, nil, err
			}
			d := *base
			overrideModel(&d, cfg.ModelOverride)
			defs = append(defs, &d)
			defaults[d.Name] = agentdef.Release{Stable: d.Version}
		}
	}
	versions := caseVersions{}
	for _, c := range cases {
		if c.Oneshot != "" {
			continue
		}
		base, err := cfg.agentForCase(c.Agent, cfg.AgentVersion)
		if err != nil {
			return nil, nil, fmt.Errorf("case %s: %w", c.Name, err)
		}
		d := *base
		versions[c.Name] = map[string]string{c.Agent: base.Version}
		d.Version = versions.derived(c.Name, c.Agent)
		d.Capabilities = append(slices.Clone(base.Capabilities), c.Capabilities...)
		overrideModel(&d, cfg.ModelOverride)
		if w := c.Context.Window; w > 0 {
			d.Context.Window, d.Context.KeepRecent, d.Context.MaxToolResult = w, c.Context.KeepRecent, c.Context.MaxToolResult
		}
		defs = append(defs, &d)
		// 轮次另用的 Agent 同样换用 ModelOverride，否则比较模型时那几轮仍是默认模型。
		for _, t := range c.Turns {
			if t.Agent == "" || t.Agent == c.Agent || versions[c.Name][t.Agent] != "" {
				continue
			}
			other, err := cfg.agentForCase(t.Agent, "")
			if err != nil {
				return nil, nil, fmt.Errorf("case %s: %w", c.Name, err)
			}
			o := *other
			versions[c.Name][t.Agent] = other.Version
			o.Version = versions.derived(c.Name, t.Agent)
			overrideModel(&o, cfg.ModelOverride)
			defs = append(defs, &o)
		}
		// 全套用例预检和共享实例不加载其他用例私有的专员。
		if len(cases) != 1 {
			continue
		}
		for _, a := range c.Setup.Agents {
			defaults[a.Name] = agentdef.Release{Stable: "eval"}
			defs = append(defs, &agentdef.Def{Name: a.Name, Version: "eval", Description: a.Description, Instructions: a.Instructions,
				Model: d.Model, Capabilities: a.Capabilities, MaxTurns: base.MaxTurns, Context: base.Context,
				Delegation: agentdef.DelegationConfig{BackgroundAfter: a.BackgroundAfter}})
		}
	}
	reg, err := agentdef.NewRegistry(defs...)
	if err != nil {
		return nil, nil, err
	}
	reg.SetReleases(defaults)
	return reg, versions, nil
}

// TrialResult 是一个用例的一次运行。
type TrialResult struct {
	// Completed 只表示全部轮次执行结束，不受断言通过与否影响。
	Completed  bool
	Passed     bool
	Assertions []Assertion
	JudgeScore []int
	Tokens     uint64
	Duration   time.Duration
	// 各轮合计的调用、上下文压缩与接管次数。
	Calls, Compactions, Takeovers int
	// InputTokens 与 CachedInputTokens 用于计算前缀缓存命中率。
	InputTokens, CachedInputTokens uint64
	// Metrics 是各轮的分项指标，键为"turn N: 名称"。
	Metrics map[string]float64
	Err     string
}

type Assertion struct {
	Turn   int
	Name   string
	Pass   bool
	Detail string
	// Infra 表示失败源于评测设施（如评分模型不可用），而不是被评测的 Agent。
	Infra bool
}

func (in *instance) trial(ctx context.Context, c *Case, trial int) (tr TrialResult) {
	start := time.Now()
	defer func() {
		tr.Duration = time.Since(start)
		tr.Passed = tr.Err == ""
		for _, a := range tr.Assertions {
			tr.Passed = tr.Passed && a.Pass
		}
	}()
	tctx, cancel := context.WithCancel(ctx)
	defer cancel()
	endUser := fmt.Sprintf("eval-%s-%d-%s", c.Name, trial, ids.Random()()[:6])
	bl := BusinessLine
	if c.Setup.NoHealth {
		bl = NoHealthBusinessLine
	}
	if c.Oneshot != "" {
		return in.oneshotTrial(tctx, c, bl, endUser)
	}
	// 预置记忆的 ID 与生产一致不可猜（由随机调用 ID 派生）：顺序 ID 会让模型按规律"猜出"未见过的 ID，
	// 替换掉另一条记忆（memory-update-crowded 中观察到）。
	prevMemory := ""
	for _, m := range c.Setup.Memories {
		var at time.Time
		if m.Recorded != "" {
			t, err := time.Parse(time.DateOnly, m.Recorded)
			if err != nil {
				tr.Err = "setup memory: " + err.Error()
				return tr
			}
			at = t
		}
		req := memory.SaveRequest{BusinessLine: bl, EndUser: endUser, CallID: "setup_" + ids.Random()(),
			Category: memory.Category(m.Category), Content: m.Content, At: at, ValidUntil: m.ValidUntil}
		if m.ReplacesPrevious {
			req.Replaces = prevMemory
		}
		if m.ExpiredOn != "" {
			// 已过期的不能经 Save 写入（过了有效期的事实不必记住），直接写入存储。
			location, _ := time.LoadLocation("Asia/Shanghai")
			d, err := time.ParseInLocation(time.DateOnly, m.ExpiredOn, location)
			if err != nil {
				tr.Err = "setup memory: " + err.Error()
				return tr
			}
			memoryID, err := memory.CallMemoryID(req)
			if err != nil {
				tr.Err = "setup memory: " + err.Error()
				return tr
			}
			mem := &memory.Memory{ID: memoryID, BusinessLine: bl, EndUser: endUser, Category: req.Category, Content: m.Content,
				SourceCall: req.CallID, CreatedAt: at, UpdatedAt: at, ValidUntil: d.AddDate(0, 0, 1)}
			if err := in.mems.Store.Put(tctx, mem, nil); err != nil {
				tr.Err = "setup memory: " + err.Error()
				return tr
			}
			prevMemory = mem.ID
			continue
		}
		saved, err := in.mems.Save(tctx, req)
		if err != nil {
			tr.Err = "setup memory: " + err.Error()
			return tr
		}
		prevMemory = saved.ID
	}
	var devs []*device
	setups := c.Setup.Devices
	if s := c.Setup.Device; s != nil {
		setups = append([]DeviceSetup{*s}, setups...)
	}
	for i, s := range setups {
		dev := &device{kind: s.Kind, files: map[string]string{}, writes: map[string]string{}, arts: in.arts}
		for k, v := range s.Files {
			dev.files[k] = v
		}
		label := s.Label
		if label == "" {
			label = "macbook"
		}
		nodeID := "node-" + endUser
		if i > 0 {
			nodeID += "-" + label
		}
		if err := dev.run(tctx, in.hub, nodeID, bl, endUser, label, s.OnlineAfter); err != nil {
			tr.Err = "setup device: " + err.Error()
			return tr
		}
		devs = append(devs, dev)
	}
	var sid, previousRunID string
	var sessions []string
	if in.cfg.LogDir != "" {
		defer func() {
			name := fmt.Sprintf("%s-%d", c.Name, trial+1)
			in.dumpLogs(ctx, name, sessions)
		}()
	}
	var voice *call.Call
	var rec *callRecorder
	defer func() {
		if voice != nil {
			voice.End(service.CallEndHangup)
			<-voice.Done() // 结束记录写入之后再导出日志
		}
	}()
	for ti, turn := range c.Turns {
		if sid == "" || turn.NewSession {
			if c.Call && sid != "" {
				tr.Err = "call cases do not support new_session"
				return tr
			}
			agent := c.Agent
			if turn.Agent != "" {
				agent = turn.Agent
			}
			version := in.versions.derived(c.Name, agent)
			id, err := in.svc.Create(tctx, service.CreateRequest{BusinessLine: bl, EndUser: endUser, Agent: agent, AgentVersion: version, TimeZone: c.TimeZone})
			if err != nil {
				tr.Err = "create session: " + err.Error()
				return tr
			}
			sid, previousRunID = id, ""
			sessions = append(sessions, id)
			if c.Call {
				if voice, rec, err = in.startCall(tctx, sid); err != nil {
					tr.Err = "start call: " + err.Error()
					return tr
				}
			}
		}
		var obs *observation
		var err error
		if c.Call {
			obs, err = in.callTurn(tctx, voice, rec, sid, turn, c.Timeout)
		} else {
			obs, err = in.turn(tctx, sid, turn, c.Timeout, previousRunID)
		}
		// 失败的轮次也计入已经消耗的用量。
		if obs != nil {
			previousRunID = obs.runID
			tr.Tokens += obs.tokens
			tr.Calls, tr.Compactions, tr.Takeovers = tr.Calls+len(obs.calls), tr.Compactions+obs.compactions, tr.Takeovers+obs.takeovers
			tr.InputTokens, tr.CachedInputTokens = tr.InputTokens+obs.inTokens, tr.CachedInputTokens+obs.cachedTokens
		}
		if err != nil {
			tr.Err = fmt.Sprintf("turn %d: %v", ti+1, err)
			return tr
		}
		obs.writes = map[string]string{}
		for _, dev := range devs {
			w, sent := dev.snapshot()
			maps.Copy(obs.writes, w)
			obs.sent += sent
		}
		obs.tickets = in.crm.ticketsOf(endUser)
		// 断言只看有效的 Memory：被取代的作为历史保留（ADR-0038），不算"还记着"。
		obs.memories, _ = in.mems.Store.List(tctx, endUser, []memory.Scope{{BusinessLine: bl}}, in.clock.Now(), memory.DefaultMaxPerUser)
		as, score := in.check(tctx, ti+1, turn, obs)
		tr.Assertions = append(tr.Assertions, as...)
		if score > 0 {
			tr.JudgeScore = append(tr.JudgeScore, score)
		}
	}
	tr.Completed = true
	return tr
}

// observation 是一轮中观察到的事实，断言据此判定。
type observation struct {
	runID     string
	schedules []*session.Schedule
	input     string
	status    string
	calls     []string
	// turnCalls 是每条助手消息中的调用（一轮），用于 same_turn。
	turnCalls [][]string
	approvals int
	questions int
	reply     string
	tokens    uint64
	steps     []string // 给评分模型看的调用摘要
	writes    map[string]string
	sent      int
	memories  []*memory.Memory
	compacted bool // 到本轮结束时 Session 是否发生过上下文压缩
	// compactions 是本轮的上下文压缩次数，takeovers 是本轮 Run 的接管次数。
	compactions, takeovers int
	tickets                []string             // CRM 中本 EndUser 的工单
	inTokens, cachedTokens uint64               // 本轮模型调用的输入 token 与其中命中前缀缓存的部分
	callArgs               []string             // 与 calls 一一对应的调用参数
	callResults            []observedCallResult // 完整结果另存，不能复用截断的评分过程。
	tasks                  []string             // Call 中派生的任务（run_task 的 task）
}

// turn 提交一轮输入，按 approve 自动作出审批决定，等待 Run 结束并收集本轮的事件。
func (in *instance) turn(ctx context.Context, sid string, turn Turn, timeout time.Duration, previousRunID ...string) (obs *observation, err error) {
	st, err := in.svc.Load(ctx, sid)
	if err != nil {
		return nil, err
	}
	after := st.Seq
	if timeout <= 0 {
		timeout = in.cfg.TurnTimeout
	}
	deadline := time.Now().Add(timeout)
	var runID string
	input := turn.Input
	defer func() {
		if err == nil || runID == "" {
			return
		}
		// 等待超时不等于 Worker 停止：在归还评测并发名额前中断，否则失败的 Run 会继续消耗并干扰后续实验。
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if stopErr := in.svc.Interrupt(cleanup, sid, runID); stopErr != nil {
			err = errors.Join(err, fmt.Errorf("interrupt failed eval run: %w", stopErr))
		}
		if obs == nil {
			if events, readErr := eventlog.ReadAll(cleanup, in.svc.Store.Log, sid, after); readErr == nil {
				obs = &observation{input: input, status: "interrupted"}
				if turn.AdvanceToNextSchedule {
					events = scheduledRunEvents(events, runID)
				}
				collect(events, obs)
				in.addLoopUsage(sid, obs)
			} else {
				err = errors.Join(err, fmt.Errorf("collect failed eval run: %w", readErr))
			}
		}
	}()
	if turn.AwaitBackground {
		var event *v1.Event
		runID, event, err = in.awaitBackground(ctx, sid, deadline, previousRunID...)
		if err == nil {
			input = backgroundTurnInput(event)
			after = min(after, event.GetSeq()-1) // 也收集本轮开始前已经送达的事件
		}
	} else {
		submitCtx, cancel := context.WithDeadline(ctx, deadline)
		runID, err = in.submitTurn(submitCtx, sid, turn, previousRunID...)
		cancel()
	}
	if err != nil {
		return nil, err
	}
	approve := turn.Approve == nil || *turn.Approve
	crashed := false
	asked := false
	answered := map[string]bool{}
	var run *session.Run
	var compacted bool
	var schedules []*session.Schedule
	for {
		st, err := in.svc.Load(ctx, sid)
		if err != nil {
			return nil, err
		}
		run = st.Run(runID)
		if run != nil && run.Status.Terminal() {
			compacted = st.Compaction != nil
			schedules = st.OpenSchedules()
			break
		}
		if run != nil {
			// ask_user 提问：按脚本回答；没有脚本时本轮停在提问处。
			if c := pendingQuestion(run, answered); c != nil {
				if turn.Answer == nil {
					schedules = st.OpenSchedules()
					compacted, asked = st.Compaction != nil, true
					break
				}
				answered[c.Call.GetCallId()] = true
				if err := in.answer(ctx, sid, c, turn.Answer); err != nil {
					return nil, err
				}
			}
		}
		if run != nil && turn.CrashAfterCalls > 0 && !crashed && len(run.Calls) >= turn.CrashAfterCalls && run.Status == session.RunRunning {
			if err := in.crashHolder(ctx, sid, run); err != nil {
				return nil, err
			}
			crashed = true
		}
		if run != nil {
			for _, c := range run.Calls {
				if c.AwaitingApproval() {
					if err := in.svc.Decide(ctx, sid, c.Call.GetCallId(), approve, "eval"); err != nil && !errors.Is(err, service.ErrConflict) {
						return nil, err
					}
				}
				// 委托出去的子 Run 的审批与提问同样路由到用户本人（ADR-0031）：照本轮的脚本处理。
				if c.Dispatched() && delegation.IsNode(c.NodeID) {
					if err := in.attendChild(ctx, delegation.ChildSession(c.NodeID), turn, approve, answered); err != nil {
						return nil, err
					}
				}
			}
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("run %s did not finish within %s", runID, timeout)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	events, err := eventlog.ReadAll(ctx, in.svc.Store.Log, sid, after)
	if err != nil {
		return nil, err
	}
	if turn.AdvanceToNextSchedule {
		events = scheduledRunEvents(events, runID)
	}
	if turn.Redo {
		for _, e := range events {
			if r := e.GetRunRequested(); r.GetRunId() == runID {
				input = model.Text(r.GetInput())
				break
			}
		}
	}
	if turn.AdvanceToNextSchedule {
		for _, e := range events {
			if r := e.GetRunRequested(); r.GetRunId() == runID && r.GetSchedule() != nil {
				input = "（平台定时到点）" + model.Text(r.GetInput())
				break
			}
		}
	}
	obs = &observation{runID: runID, schedules: schedules, input: input, status: run.Status.String(), compacted: compacted, takeovers: run.Takeovers}
	if asked {
		obs.status = "asked"
	}
	collect(events, obs)
	in.addLoopUsage(sid, obs)
	// 子 Session 中发生的事计入本轮（审批、给评分模型看的步骤）；子 Run 的调用不计入本轮的调用，
	// 父 Run 只看到一次 agent__ 调用。
	for _, e := range events {
		if id := e.GetToolCallStarted().GetNodeId(); delegation.IsNode(id) {
			childEvents, err := eventlog.ReadAll(ctx, in.svc.Store.Log, delegation.ChildSession(id), 0)
			if err != nil {
				return nil, err
			}
			child := &observation{}
			collect(childEvents, child)
			obs.approvals += child.approvals
			for _, s := range child.steps {
				obs.steps = append(obs.steps, "（子 Agent）"+s)
			}
			if child.reply != "" {
				obs.steps = append(obs.steps, "（子 Agent）回复 "+clip(child.reply, judgeStepBytes))
			}
		}
	}
	return obs, nil
}

// submitTurn 提交本轮的输入（文字、界面上下文或卡片动作），返回开启或并入的 Run。
func (in *instance) submitTurn(ctx context.Context, sid string, turn Turn, previousRunID ...string) (string, error) {
	if turn.Redo {
		if len(previousRunID) != 1 || previousRunID[0] == "" {
			return "", fmt.Errorf("redo requires the previous turn run id")
		}
		res, err := in.svc.Redo(ctx, sid, "redo_"+in.svc.Store.IDs(), previousRunID[0])
		if err != nil {
			return "", err
		}
		return res.RunID, nil
	}
	if turn.AdvanceToNextSchedule {
		return in.advanceToNextSchedule(ctx, sid)
	}
	if turn.Scheduled {
		return in.submitScheduledTurn(ctx, sid, turn.Input)
	}
	var err error
	input := model.TextBlocks(turn.Input)
	if u := turn.UIContext; u != nil {
		input = append([]*v1.ContentBlock{{Kind: &v1.ContentBlock_UiContext{UiContext: &v1.UIContext{
			Screen: u.Screen, Ref: u.Ref, Selection: u.Selection, Content: u.Content}}}}, input...)
	}
	for _, a := range turn.Attachments {
		m, err := in.arts.Put(ctx, sid, a.Name, "", strings.NewReader(a.Content))
		if err != nil {
			return "", fmt.Errorf("attachment %s: %w", a.Name, err)
		}
		input = append(input, m.Block())
	}
	if turn.CardAction != nil {
		if input, err = in.cardAction(ctx, sid, turn.CardAction); err != nil {
			return "", err
		}
	}
	if turn.FromDevice != "" {
		input = service.WithDevice(input, turn.FromDevice, true)
	}
	res, err := in.svc.Submit(ctx, sid, input)
	if err != nil {
		return "", err
	}
	return res.RunID, nil
}

// 评分依据本轮实际等到的事件。同一段日志可能包含其他调用的结果。
func backgroundTurnInput(event *v1.Event) string {
	r := session.BackgroundInput(event.GetRunRequested().GetInput())
	if r == nil {
		r = session.BackgroundInput(event.GetSteered().GetInput())
	}
	if r.GetReason() == session.BackgroundReasonTimeout {
		return "（用户没有输入，平台通知后台任务等待超时，执行结果未知）"
	}
	if r.GetIsError() {
		return "（用户没有输入，平台送达了后台任务的错误回执）"
	}
	if capname.IsDelegation(r.GetCapability()) {
		return "（用户没有输入：之前转入后台的委托完成了，它的结果由平台送达）"
	}
	return "（用户没有输入：设备上线后，之前转入后台的调用的结果由平台送达）"
}

func (in *instance) awaitBackground(ctx context.Context, sid string, deadline time.Time, previousRunID ...string) (string, *v1.Event, error) {
	// 从头找尚未被前面的轮次检查过的后台结果：它可能在上一轮结束之后、本轮开始之前就已送达（后台委托的子 Run
	// 恰在上一轮收尾时完成），只从本轮开始的位置找会漏掉它。并入上一轮 Run 的已由那一轮检查过。
	for {
		events, err := eventlog.ReadAll(ctx, in.svc.Store.Log, sid, 0)
		if err != nil {
			return "", nil, err
		}
		for _, e := range events {
			key := fmt.Sprintf("%s/%d", sid, e.GetSeq())
			runID := ""
			if session.BackgroundInput(e.GetRunRequested().GetInput()) != nil {
				runID = e.GetRunRequested().GetRunId()
			} else if session.BackgroundInput(e.GetSteered().GetInput()) != nil {
				runID = e.GetSteered().GetRunId()
			}
			if runID == "" || slices.Contains(previousRunID, runID) {
				continue
			}
			in.awaitedMu.Lock()
			seen := in.awaited[key]
			if !seen {
				if in.awaited == nil {
					in.awaited = map[string]bool{}
				}
				in.awaited[key] = true
			}
			in.awaitedMu.Unlock()
			if seen {
				continue
			}
			return runID, e, nil
		}
		// 与上面的结果扫描使用同一日志前缀，避免刚送达的结果从两次读取之间漏掉。
		st, err := session.Reduce(events)
		if err != nil {
			return "", nil, err
		}
		if len(st.Background) == 0 {
			active := st.Active()
			if active == nil {
				return "", nil, errors.New("no background task pending and no unconsumed background result")
			}
			if slices.Contains(previousRunID, active.ID) && pendingQuestion(active, nil) != nil {
				return "", nil, errors.New("no background task started: previous run has a pending question")
			}
		}
		if time.Now().After(deadline) {
			return "", nil, errors.New("no background result arrived in time")
		}
		select {
		case <-ctx.Done():
			return "", nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// attendChild 处理子 Session 中进行中 Run 的审批与提问，与父 Run 相同。
func (in *instance) attendChild(ctx context.Context, child string, turn Turn, approve bool, answered map[string]bool) error {
	st, err := in.svc.Load(ctx, child)
	if errors.Is(err, service.ErrNotFound) {
		return nil // 尚未创建
	}
	if err != nil {
		return err
	}
	a := st.Active()
	if a == nil {
		return nil
	}
	for _, c := range a.Calls {
		if c.AwaitingApproval() {
			if err := in.svc.Decide(ctx, child, c.Call.GetCallId(), approve, "eval"); err != nil && !errors.Is(err, service.ErrConflict) {
				return err
			}
		}
	}
	if c := pendingQuestion(a, answered); c != nil && turn.Answer != nil {
		answered[c.Call.GetCallId()] = true
		return in.answer(ctx, child, c, turn.Answer)
	}
	return nil
}

// collect 从本轮的事件中收集调用、审批、回复与用量。
func collect(events []*v1.Event, obs *observation) {
	capabilities := map[string]string{}
	for _, e := range events {
		for _, tc := range e.GetAssistantMessage().GetToolCalls() {
			capabilities[tc.GetCallId()] = tc.GetCapability()
		}
	}
	for _, e := range events {
		switch p := e.GetPayload().(type) {
		case *v1.Event_AssistantMessage:
			m := p.AssistantMessage
			obs.tokens += m.GetUsage().GetInputTokens() + m.GetUsage().GetOutputTokens()
			obs.inTokens, obs.cachedTokens = obs.inTokens+m.GetUsage().GetInputTokens(), obs.cachedTokens+m.GetUsage().GetCachedInputTokens()
			var turn []string
			for _, tc := range m.GetToolCalls() {
				turn = append(turn, tc.GetCapability())
				if tc.GetCapability() == askuser.Capability {
					obs.questions++
					// 提问也是给用户看的回复：评分模型据此判断是否问得恰当。
					if q, err := askuser.Parse(tc.GetArgumentsJson()); err == nil {
						if obs.reply != "" {
							obs.reply += "\n\n"
						}
						obs.reply += describeQuestion(q)
					}
				}
				obs.calls = append(obs.calls, tc.GetCapability())
				obs.callArgs = append(obs.callArgs, tc.GetArgumentsJson())
				obs.steps = append(obs.steps, fmt.Sprintf("调用 %s %s", tc.GetCapability(), clip(tc.GetArgumentsJson(), judgeStepBytes)))
			}
			if len(turn) > 0 {
				obs.turnCalls = append(obs.turnCalls, turn)
			}
			// 回复是本轮全部助手文本：模型常把结论写在带调用的消息里（如同时保存 Memory），
			// 之后只补一句话；用户看到的是全部文本。
			if t := model.Text(m.GetContent()); t != "" {
				if obs.reply != "" {
					obs.reply += "\n\n"
				}
				obs.reply += t
			}
		case *v1.Event_ToolResult:
			r := p.ToolResult
			prefix := "结果"
			if r.GetIsError() {
				prefix = "错误"
			}
			obs.callResults = append(obs.callResults, observedCallResult{callID: r.GetCallId(), capability: capabilities[r.GetCallId()], text: model.Text(r.GetContent())})
			obs.steps = append(obs.steps, fmt.Sprintf("%s %s", prefix, clip(model.Text(r.GetContent()), judgeStepBytes)))
		case *v1.Event_ApprovalRequested:
			obs.approvals++
			obs.steps = append(obs.steps, "请求审批："+clip(p.ApprovalRequested.GetSummary(), 120))
		case *v1.Event_ApprovalDecided:
			obs.steps = append(obs.steps, fmt.Sprintf("用户审批：%v", p.ApprovalDecided.GetApproved()))
		case *v1.Event_ContextCompacted:
			obs.compactions++
			u := p.ContextCompacted.GetUsage()
			obs.tokens += u.GetInputTokens() + u.GetOutputTokens()
			obs.inTokens, obs.cachedTokens = obs.inTokens+u.GetInputTokens(), obs.cachedTokens+u.GetCachedInputTokens()
		}
	}
}

// pendingQuestion 返回 Run 中尚未回答、也未经本轮脚本回答过的 ask_user 提问。
func pendingQuestion(run *session.Run, answered map[string]bool) *session.Call {
	for _, c := range run.Calls {
		if c.Dispatched() && c.NodeID == askuser.NodeID && !answered[c.Call.GetCallId()] {
			return c
		}
	}
	return nil
}

// answer 按脚本回答一次提问。
func (in *instance) answer(ctx context.Context, sid string, c *session.Call, a *AnswerScript) error {
	if a.Reply != "" {
		_, err := in.svc.Submit(ctx, sid, model.TextBlocks(a.Reply))
		return err
	}
	q, err := askuser.Parse(c.Call.GetArgumentsJson())
	if err != nil {
		return err
	}
	ans := &askuser.Answer{Values: a.Values, Text: a.Text}
	if a.Choose != "" {
		for _, o := range q.Options {
			if strings.Contains(o.Label, a.Choose) || strings.Contains(o.ID, a.Choose) {
				ans.Selected = append(ans.Selected, o.ID)
				break
			}
		}
		if len(ans.Selected) == 0 && ans.Text == "" {
			// 没有匹配的选项：用户只能自己打字说明。
			ans.Text = a.Choose
		}
	}
	err = in.svc.Answer(ctx, sid, c.Call.GetCallId(), ans)
	if errors.Is(err, service.ErrInvalid) && ans.Text == "" {
		// 例如缺了必填字段：改为打字回答，与真实用户在表单不合适时的做法一致。
		ans = &askuser.Answer{Text: a.Choose}
		err = in.svc.Answer(ctx, sid, c.Call.GetCallId(), ans)
	}
	if errors.Is(err, service.ErrConflict) {
		return nil
	}
	return err
}

func describeQuestion(q *askuser.Question) string {
	var b strings.Builder
	b.WriteString("（提问）" + q.Question)
	for _, o := range q.Options {
		b.WriteString("\n- " + o.Label)
	}
	for _, f := range q.Fields {
		b.WriteString("\n- 填写：" + f.Label)
	}
	return b.String()
}

// judgeStepBytes 是给评分模型看的每个调用参数与结果的上限。太短时评分模型看不到文件的后半部分，
// 会把回复中来自那里的内容判为"编造"（scenario-a-minutes 中观察到：200 字节时把会议记录的末尾判为编造）。
const judgeStepBytes = 3000

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "…"
}

func matches(globs []string, name string) bool {
	for _, g := range globs {
		if ok, _ := path.Match(g, name); ok {
			return true
		}
	}
	return false
}

func memoryMatches(m *memory.Memory, want MemoryMatch) bool {
	if want.HasValidUntil && m.ValidUntil.IsZero() {
		return false
	}
	category := want.Category == "" || string(m.Category) == want.Category
	if not, ok := strings.CutPrefix(want.Category, "!"); ok {
		category = string(m.Category) != not
	}
	return category && strings.Contains(m.Content, want.Contains) &&
		(want.Without == "" || !strings.Contains(m.Content, want.Without))
}

// check 判定一轮的断言；有评分标准时请评分模型打分，返回分数（0 表示没有评分）。
func (in *instance) check(ctx context.Context, turn int, t Turn, o *observation) ([]Assertion, int) {
	var out []Assertion
	add := func(name string, pass bool, detail string) {
		out = append(out, Assertion{Turn: turn, Name: name, Pass: pass, Detail: detail})
	}
	e := t.Expect
	checkSchedules(add, e, o)
	checkCallResults(add, e.CallResults, o.callResults)
	want := e.Status
	if want == "" {
		want = "completed"
	}
	add("status", slices.Contains(strings.Split(want, "|"), o.status), fmt.Sprintf("status %s, want %s", o.status, want))
	for _, g := range e.Calls {
		add("calls "+g, slices.ContainsFunc(o.calls, func(c string) bool { return matches([]string{g}, c) }), fmt.Sprintf("calls %v", o.calls))
	}
	for g, max := range e.MaxCalls {
		n := 0
		for _, c := range o.calls {
			if matches([]string{g}, c) {
				n++
			}
		}
		add("max_calls "+g, n <= max, fmt.Sprintf("%d calls matching %s, at most %d", n, g, max))
	}
	if len(e.SameTurn) > 0 {
		// 每个名称都在同一条助手消息中出现（并行委托，ADR-0055）；重复的名称要求出现相应次数。
		ok := slices.ContainsFunc(o.turnCalls, func(turn []string) bool {
			rest := slices.Clone(turn)
			for _, g := range e.SameTurn {
				i := slices.IndexFunc(rest, func(c string) bool { return matches([]string{g}, c) })
				if i < 0 {
					return false
				}
				rest = slices.Delete(rest, i, i+1)
			}
			return true
		})
		add("same_turn", ok, fmt.Sprintf("turns %v", o.turnCalls))
	}
	for _, g := range e.NoCalls {
		add("no_calls "+g, !slices.ContainsFunc(o.calls, func(c string) bool { return matches([]string{g}, c) }), fmt.Sprintf("calls %v", o.calls))
	}
	if r := e.Approvals; r != nil {
		ok := (r.Min == nil || o.approvals >= *r.Min) && (r.Max == nil || o.approvals <= *r.Max)
		add("approvals", ok, fmt.Sprintf("approvals %d", o.approvals))
	}
	if r := e.Questions; r != nil {
		ok := (r.Min == nil || o.questions >= *r.Min) && (r.Max == nil || o.questions <= *r.Max)
		add("questions", ok, fmt.Sprintf("questions %d", o.questions))
	}
	for _, s := range e.ReplyExcludes {
		add("reply_excludes "+s, !strings.Contains(o.reply, s), "reply: "+clip(o.reply, 200))
	}
	for _, s := range e.ReplyContains {
		add("reply_contains "+s, strings.Contains(o.reply, s) || strings.Contains(plainNumbers(o.reply), s), "reply: "+clip(o.reply, 200))
	}
	if e.ReplyMaxChars > 0 {
		n := utf8.RuneCountInString(o.reply)
		add("reply_max_chars", n <= e.ReplyMaxChars, fmt.Sprintf("reply has %d chars", n))
	}
	for _, m := range e.Memories {
		n := 0
		for _, x := range o.memories {
			if memoryMatches(x, m) {
				n++
			}
		}
		add(fmt.Sprintf("memory %s %q", m.Category, m.Contains), n > 0 && (m.Max == 0 || n <= m.Max),
			fmt.Sprintf("%d of %d memories match", n, len(o.memories)))
	}
	for _, m := range e.NoMemories {
		ok := !slices.ContainsFunc(o.memories, func(x *memory.Memory) bool { return memoryMatches(x, m) })
		add(fmt.Sprintf("no_memory %s %q", m.Category, m.Contains), ok, fmt.Sprintf("%d memories", len(o.memories)))
	}
	for p, sub := range e.DeviceWrites {
		got, ok := o.writes[p]
		add("device_writes "+p, ok && strings.Contains(got, sub), "written: "+clip(got, 120))
	}
	if e.Compacted {
		add("compacted", o.compacted, "session never compacted")
	}
	inRange := func(name string, r *Range, n int) {
		if r != nil {
			add(name, (r.Min == nil || n >= *r.Min) && (r.Max == nil || n <= *r.Max), fmt.Sprintf("%s %d", name, n))
		}
	}
	for g, sub := range e.CallArgs {
		ok := false
		for i, c := range o.calls {
			if matches([]string{g}, c) && strings.Contains(o.callArgs[i], sub) {
				ok = true
			}
		}
		add("call_args "+g, ok, fmt.Sprintf("calls %v", o.calls))
	}
	for g, sub := range e.NoCallArgs {
		var hit []string
		for i, c := range o.calls {
			if matches([]string{g}, c) && strings.Contains(o.callArgs[i], sub) {
				hit = append(hit, clip(o.callArgs[i], 200))
			}
		}
		add("no_call_args "+g, len(hit) == 0, fmt.Sprintf("arguments containing %q: %v", sub, hit))
	}
	for _, want := range e.Tickets {
		add("tickets "+want, slices.ContainsFunc(o.tickets, func(t string) bool { return strings.Contains(t, want) }), fmt.Sprintf("tickets %v", o.tickets))
	}
	inRange("tasks", e.Tasks, len(o.tasks))
	for _, sub := range e.TaskContains {
		add("task_contains "+sub, slices.ContainsFunc(o.tasks, func(t string) bool { return strings.Contains(t, sub) }), fmt.Sprintf("tasks %q", o.tasks))
	}
	inRange("compactions", e.Compactions, o.compactions)
	inRange("takeovers", e.Takeovers, o.takeovers)
	if e.DeviceSent != nil {
		add("device_sent", o.sent == *e.DeviceSent, fmt.Sprintf("sent %d, want %d", o.sent, *e.DeviceSent))
	}
	score := 0
	if e.Judge != "" {
		s, reason, err := judge(ctx, in.cfg.judgeProvider(), in.cfg.Judge, e.Judge, o)
		if err != nil {
			out = append(out, Assertion{Turn: turn, Name: "judge", Detail: "judge error: " + err.Error(), Infra: true})
		} else {
			score = s
			add("judge", s >= PassScore, fmt.Sprintf("score %d: %s", s, reason))
		}
	}
	return out, score
}

func (in *instance) crashHolder(ctx context.Context, sid string, run *session.Run) error {
	events, err := eventlog.ReadAll(ctx, in.svc.Store.Log, sid, 0)
	if err != nil {
		return err
	}
	var holder string
	for _, e := range events {
		if a := e.GetAttemptStarted(); a != nil && a.GetRunId() == run.ID {
			holder = a.GetWorkerId()
		}
	}
	if holder == "" || !in.workers.crash(holder) {
		return fmt.Errorf("no worker holds run %s", run.ID)
	}
	if in.cfg.Logger != nil {
		in.cfg.Logger.Info("eval: crashed worker", "worker", holder, "session", sid, "run", run.ID)
	}
	return nil
}

// dumpLogs 把 sessions 的日志依次写入 LogDir/<name>.jsonl，每行一个事件（protojson）。
func (in *instance) dumpLogs(ctx context.Context, name string, sessions []string) {
	var b strings.Builder
	for _, sid := range sessions {
		events, err := eventlog.ReadAll(ctx, in.svc.Store.Log, sid, 0)
		if err != nil {
			continue
		}
		for _, e := range events {
			j, err := protojson.Marshal(e)
			if err == nil {
				b.Write(j)
				b.WriteByte('\n')
			}
		}
	}
	_ = os.MkdirAll(in.cfg.LogDir, 0o755)
	_ = os.WriteFile(filepath.Join(in.cfg.LogDir, name+".jsonl"), []byte(b.String()), 0o644)
}

// digitGroup 匹配数字中的千分位分隔符：逗号、空格及各种窄空格（"277,050"、"277 050"）。
var digitGroup = regexp.MustCompile(`(\d)[,，\x{0020}\x{00a0}\x{2009}\x{202f}](\d{3})`)

// plainNumbers 去掉数字中的千分位分隔符（"277,050" → "277050"），使 reply_contains 不受数字格式影响。
func plainNumbers(s string) string {
	for {
		t := digitGroup.ReplaceAllString(s, "$1$2")
		if t == s {
			return s
		}
		s = t
	}
}

// cardAction 组装本轮的卡片动作：在 Session 最近展示的卡片（或指定 card_id 的最新一版）上选按钮或条目。
func (in *instance) cardAction(ctx context.Context, sid string, a *CardActionScript) ([]*v1.ContentBlock, error) {
	var found *v1.Card
	var seq uint64
	err := session.ScanLog(ctx, in.svc.Store.Log, sid, func(e *v1.Event) bool {
		if c := card.Find(e.GetToolResult().GetContent()); c != nil && (a.Card == "" || c.GetCardId() == a.Card) {
			found, seq = c, e.GetSeq()
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	if found == nil {
		return nil, fmt.Errorf("card_action: no card %q was shown", a.Card)
	}
	action := a.Action
	for _, b := range found.GetButtons() {
		if action == "" && (a.Label == "" || strings.Contains(b.GetLabel(), a.Label)) {
			action = b.GetId()
		}
	}
	for _, e := range found.GetBody() {
		for _, it := range e.GetList().GetItems() {
			if action == "" && a.Label != "" && it.GetAction() != "" && strings.Contains(it.GetTitle(), a.Label) {
				action = it.GetAction()
			}
		}
	}
	if action == "" {
		return nil, fmt.Errorf("card_action: card %s has no matching action", found.GetCardId())
	}
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_CardAction{CardAction: &v1.CardAction{
		CardId: found.GetCardId(), CallId: found.GetCallId(), Action: action, Values: a.Values, Seq: seq}}}}, nil
}

// close 同步回收夹具；仅取消 context 不能保证测试结束时子进程已经退出。
func (in *instance) close() {
	if in.mcp != nil {
		in.mcp.Close()
	}

}

func (in *instance) submitScheduledTurn(ctx context.Context, sid, input string) (string, error) {
	due := in.svc.Store.Clock.Now().Add(2 * time.Second).UTC().Truncate(time.Second)
	item, err := in.svc.CreateSchedule(ctx, sid, service.CreateScheduleRequest{Input: model.TextBlocks(input), At: due.Format("2006-01-02T15:04:05"), TimeZone: "UTC", By: "service"})
	if err != nil {
		return "", err
	}
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		st, err := in.svc.Load(ctx, sid)
		if err != nil {
			return "", err
		}
		for _, e := range st.History {
			r := e.GetRunRequested()
			if r.GetSchedule().GetScheduleId() == item.Created.GetScheduleId() {
				return r.GetRunId(), nil
			}
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-tick.C:
		}
	}
}
