// Package target 定义领域中立的 L0 执行目标（Execution Target）注册表。
// L0 只维护路由端点与不可绕过的硬安全上界（模型、能力、修订上限、调用预算、委托深度/扇出）；
// Prompt、上下文窗口、压缩阈值、记忆 Schema 与产品灰度分流一律留在 L1/L2 自管。
package target

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

var (
	ErrNotFound = errors.New("target: not found")
	ErrInvalid  = errors.New("target: invalid configuration")
)

var validName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

// Ref 标识一个在 Session 创建时锁定的执行目标及版本。
type Ref struct {
	ID      string `yaml:"id" json:"id"`
	Version string `yaml:"version" json:"version"`
}

// Label 返回用于指标与用量记录的稳定标签 id@version。
func Label(ref Ref) string {
	if ref.ID == "" {
		return ""
	}
	return ref.ID + "@" + ref.Version
}

// DeciderEndpoint 描述 v2 决策服务（入口 A/B/C）的网络端点与重试/防抖约束。
type DeciderEndpoint struct {
	URL               string            `yaml:"url"`
	NegotiatePath     string            `yaml:"negotiate_path,omitempty"`
	DecidePath        string            `yaml:"decide_path,omitempty"`
	Headers           map[string]string `yaml:"headers,omitempty"`
	Timeout           time.Duration     `yaml:"timeout,omitempty"`
	MaxBarrierRetries int               `yaml:"max_barrier_retries,omitempty"`
	Debounce          time.Duration     `yaml:"debounce,omitempty"`
	GuaranteeTier     string            `yaml:"guarantee_tier,omitempty"`
	Streaming         bool              `yaml:"streaming,omitempty"`
}

// CallEndpoint 描述可选的跨进程实时通话编排端点（PrepareCall）。
type CallEndpoint struct {
	PrepareURL string            `yaml:"prepare_url"`
	Headers    map[string]string `yaml:"headers,omitempty"`
	Timeout    time.Duration     `yaml:"timeout,omitempty"`
}

// DelegationBounds 是委托调用的硬安全与资源上界。
type DelegationBounds struct {
	Timeout         time.Duration `yaml:"timeout,omitempty"`
	MaxDepth        int           `yaml:"max_depth,omitempty"`
	MaxFanout       int           `yaml:"max_fanout,omitempty"`
	BackgroundAfter time.Duration `yaml:"background_after,omitempty"`
}

// Target 描述一个已登记执行目标在 L0 侧的路由与硬安全上界。
type Target struct {
	BusinessLine           string           `yaml:"business_line"`
	ID                     string           `yaml:"id"`
	Version                string           `yaml:"version"`
	Default                bool             `yaml:"default,omitempty"`
	Retired                bool             `yaml:"retired,omitempty"`
	Decider                DeciderEndpoint  `yaml:"decider"`
	Call                   *CallEndpoint    `yaml:"call,omitempty"`
	AllowedModels          []string         `yaml:"allowed_models,omitempty"`
	AllowedRealtimeModels  []string         `yaml:"allowed_realtime_models,omitempty"`
	Capabilities           []string         `yaml:"capabilities,omitempty"`
	MaxRevisions           uint64           `yaml:"max_revisions,omitempty"`
	CallBudgetLimit        *int64           `yaml:"call_budget_limit,omitempty"`
	Delegation             DelegationBounds `yaml:"delegation,omitempty"`
	RequiredMandatoryKinds []string         `yaml:"required_mandatory_kinds,omitempty"`
}

const (
	DefaultMaxRevisions     uint64 = 64
	DefaultDeciderTimeout          = 60 * time.Second
	DefaultCallTimeout             = 10 * time.Second
	DefaultDelegationDepth         = 2
	DefaultDelegationFanout        = 4
	DefaultDelegationTTL           = time.Hour
	DefaultBackgroundAfter         = 60 * time.Second
)

// Clone 返回独立副本，避免调用方修改注册表内共享切片与映射。
func (t *Target) Clone() *Target {
	if t == nil {
		return nil
	}
	cp := *t
	cp.Decider.Headers = maps.Clone(t.Decider.Headers)
	if t.Call != nil {
		c := *t.Call
		c.Headers = maps.Clone(t.Call.Headers)
		cp.Call = &c
	}
	cp.AllowedModels = slices.Clone(t.AllowedModels)
	cp.AllowedRealtimeModels = slices.Clone(t.AllowedRealtimeModels)
	cp.Capabilities = slices.Clone(t.Capabilities)
	cp.RequiredMandatoryKinds = slices.Clone(t.RequiredMandatoryKinds)
	if t.CallBudgetLimit != nil {
		v := *t.CallBudgetLimit
		cp.CallBudgetLimit = &v
	}
	return &cp
}

// NormalizeAndValidate 填充默认值并严格校验端点 URL 与安全上界。
func (t *Target) NormalizeAndValidate() error {
	if t == nil {
		return fmt.Errorf("%w: nil target", ErrInvalid)
	}
	if !validName.MatchString(t.BusinessLine) {
		return fmt.Errorf("%w: invalid business_line %q", ErrInvalid, t.BusinessLine)
	}
	if !validName.MatchString(t.ID) {
		return fmt.Errorf("%w: invalid target id %q", ErrInvalid, t.ID)
	}
	if !validName.MatchString(t.Version) {
		return fmt.Errorf("%w: invalid target version %q", ErrInvalid, t.Version)
	}
	if t.Decider.URL != "" {
		if err := validateHTTPURL(t.Decider.URL); err != nil {
			return fmt.Errorf("%w: decider.url: %w", ErrInvalid, err)
		}
	}
	if t.Decider.Timeout < 0 || t.Decider.Debounce < 0 || t.Decider.MaxBarrierRetries < 0 {
		return fmt.Errorf("%w: negative decider timing or retry bound", ErrInvalid)
	}
	if t.Decider.Timeout == 0 {
		t.Decider.Timeout = DefaultDeciderTimeout
	}
	if t.Call != nil {
		if t.Call.PrepareURL == "" {
			return fmt.Errorf("%w: call.prepare_url is required when call is configured", ErrInvalid)
		}
		if err := validateHTTPURL(t.Call.PrepareURL); err != nil {
			return fmt.Errorf("%w: call.prepare_url: %w", ErrInvalid, err)
		}
		if t.Call.Timeout < 0 {
			return fmt.Errorf("%w: negative call.timeout", ErrInvalid)
		}
		if t.Call.Timeout == 0 {
			t.Call.Timeout = DefaultCallTimeout
		}
		if len(t.AllowedRealtimeModels) == 0 {
			return fmt.Errorf("%w: call requires at least one allowed_realtime_models entry", ErrInvalid)
		}
	}
	if t.MaxRevisions == 0 {
		t.MaxRevisions = DefaultMaxRevisions
	}
	if t.CallBudgetLimit != nil && *t.CallBudgetLimit < 0 {
		return fmt.Errorf("%w: negative call_budget_limit", ErrInvalid)
	}
	if t.Delegation.MaxDepth < 0 || t.Delegation.MaxFanout < 0 || t.Delegation.Timeout < 0 {
		return fmt.Errorf("%w: negative delegation bound", ErrInvalid)
	}
	if t.Delegation.MaxDepth == 0 {
		t.Delegation.MaxDepth = DefaultDelegationDepth
	}
	if t.Delegation.MaxFanout == 0 {
		t.Delegation.MaxFanout = DefaultDelegationFanout
	}
	if t.Delegation.Timeout == 0 {
		t.Delegation.Timeout = DefaultDelegationTTL
	}
	if t.Delegation.BackgroundAfter == 0 {
		t.Delegation.BackgroundAfter = DefaultBackgroundAfter
	}
	for _, list := range [][]string{t.AllowedModels, t.AllowedRealtimeModels, t.Capabilities, t.RequiredMandatoryKinds} {
		for _, item := range list {
			if strings.TrimSpace(item) == "" {
				return fmt.Errorf("%w: empty item in allowlist", ErrInvalid)
			}
		}
	}
	return nil
}

func validateHTTPURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("must be an http(s) URL without credentials, query, or fragment")
	}
	return nil
}

// Registry 是 L0 只读执行目标注册表。
type Registry interface {
	Resolve(businessLine, id, version string) (*Target, error)
	DefaultVersion(businessLine, id string) (string, error)
	Allows(businessLine, id string) bool
	List(businessLine string) []*Target
}

type targetKey struct {
	businessLine, id, version string
}

type defaultKey struct {
	businessLine, id string
}

// MemRegistry 是并发安全的内存执行目标注册表。
type MemRegistry struct {
	mu       sync.RWMutex
	targets  map[targetKey]*Target
	defaults map[defaultKey]string
}

func NewRegistry(entries ...*Target) (*MemRegistry, error) {
	r := &MemRegistry{
		targets:  make(map[targetKey]*Target, len(entries)),
		defaults: make(map[defaultKey]string),
	}
	for _, entry := range entries {
		if err := r.Register(entry); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (r *MemRegistry) Register(entry *Target) error {
	cp := entry.Clone()
	if err := cp.NormalizeAndValidate(); err != nil {
		return err
	}
	k := targetKey{cp.BusinessLine, cp.ID, cp.Version}
	dk := defaultKey{cp.BusinessLine, cp.ID}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.targets[k]; exists {
		return fmt.Errorf("%w: duplicate target %s/%s@%s", ErrInvalid, cp.BusinessLine, cp.ID, cp.Version)
	}
	r.targets[k] = cp
	if !cp.Retired {
		prev, has := r.defaults[dk]
		prevTarget := r.targets[targetKey{cp.BusinessLine, cp.ID, prev}]
		if cp.Default || !has || prevTarget == nil || prevTarget.Retired {
			r.defaults[dk] = cp.Version
		}
	} else if _, has := r.defaults[dk]; !has {
		r.defaults[dk] = cp.Version
	}
	return nil
}

// Reload 原子替换为 next 中的活跃目标，同时把已移除的历史版本保留为 Retired=true，
// 确保在途会话仍可解析其锁定的旧版本，而 DefaultVersion/Allows/List 仅暴露新配置。
func (r *MemRegistry) Reload(next *MemRegistry) error {
	if r == nil || next == nil {
		return fmt.Errorf("%w: nil registry", ErrInvalid)
	}
	next.mu.RLock()
	targets := make(map[targetKey]*Target, len(next.targets))
	for k, t := range next.targets {
		targets[k] = t.Clone()
	}
	defaults := maps.Clone(next.defaults)
	if defaults == nil {
		defaults = make(map[defaultKey]string)
	}
	next.mu.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()
	for k, prev := range r.targets {
		if _, exists := targets[k]; exists {
			continue
		}
		retired := prev.Clone()
		retired.Retired = true
		retired.Default = false
		targets[k] = retired
	}
	r.targets = targets
	r.defaults = defaults
	return nil
}

func (r *MemRegistry) Resolve(businessLine, id, version string) (*Target, error) {
	if r == nil || businessLine == "" || id == "" {
		return nil, ErrNotFound
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if version == "" {
		version = r.defaults[defaultKey{businessLine, id}]
	}
	t, ok := r.targets[targetKey{businessLine, id, version}]
	if !ok {
		return nil, fmt.Errorf("%w: %s/%s@%s", ErrNotFound, businessLine, id, version)
	}
	return t.Clone(), nil
}

func (r *MemRegistry) DefaultVersion(businessLine, id string) (string, error) {
	if r == nil || businessLine == "" || id == "" {
		return "", ErrNotFound
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.defaults[defaultKey{businessLine, id}]
	if !ok || v == "" {
		return "", fmt.Errorf("%w: %s/%s", ErrNotFound, businessLine, id)
	}
	if t := r.targets[targetKey{businessLine, id, v}]; t == nil || t.Retired {
		return "", fmt.Errorf("%w: %s/%s", ErrNotFound, businessLine, id)
	}
	return v, nil
}

func (r *MemRegistry) Allows(businessLine, id string) bool {
	_, err := r.DefaultVersion(businessLine, id)
	return err == nil
}

func (r *MemRegistry) List(businessLine string) []*Target {
	return r.list(businessLine, false)
}

// ListAll 包含已退役版本，供合并注册表时保留在途会话锁定的目标。
func (r *MemRegistry) ListAll(businessLine string) []*Target {
	return r.list(businessLine, true)
}

func (r *MemRegistry) list(businessLine string, includeRetired bool) []*Target {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*Target
	for k, t := range r.targets {
		if (!includeRetired && t.Retired) || (businessLine != "" && k.businessLine != businessLine) {
			continue
		}
		out = append(out, t.Clone())
	}
	slices.SortFunc(out, func(a, b *Target) int {
		if c := strings.Compare(a.BusinessLine, b.BusinessLine); c != 0 {
			return c
		}
		if c := strings.Compare(a.ID, b.ID); c != 0 {
			return c
		}
		return strings.Compare(a.Version, b.Version)
	})
	return out
}

// LoadDir 从目录中加载 *.yaml / *.yml 目标登记文件（单文件可含单个目标或 targets 列表）。
func LoadDir(dir string) (*MemRegistry, error) {
	reg, err := NewRegistry()
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(entry.Name()))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		items, err := parseYAML(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", entry.Name(), err)
		}
		for _, item := range items {
			if err := reg.Register(item); err != nil {
				return nil, fmt.Errorf("%s: %w", entry.Name(), err)
			}
		}
	}
	return reg, nil
}

// LoadEntries 从内存条目映射（文件名 → YAML 内容）加载目标注册表，供通用 ConfigSource 使用。
func LoadEntries(entries map[string][]byte) (*MemRegistry, error) {
	reg, err := NewRegistry()
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for name := range entries {
		ext := strings.ToLower(filepath.Ext(name))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		items, err := parseYAML(entries[name])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		for _, item := range items {
			if err := reg.Register(item); err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
		}
	}
	return reg, nil
}

func parseYAML(data []byte) ([]*Target, error) {
	var wrapper struct {
		Targets []*Target `yaml:"targets"`
	}
	dec := yaml.NewDecoder(strings.NewReader(string(data)))
	dec.KnownFields(true)
	if err := dec.Decode(&wrapper); err == nil && len(wrapper.Targets) > 0 {
		return wrapper.Targets, nil
	}
	var single Target
	dec = yaml.NewDecoder(strings.NewReader(string(data)))
	dec.KnownFields(true)
	if err := dec.Decode(&single); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return []*Target{&single}, nil
}
