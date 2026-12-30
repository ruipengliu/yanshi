// Package usage 计量模型调用与沙箱执行的用量，并施加业务线与 EndUser 两层配额。
//
// 用量独立于 Event 日志保存：Session 会被物理删除，而结算需要在删除之后仍可核对。
// 因此记录中不含 Session、Run 与任何内容，只有业务线、EndUser 与数量。
package usage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type Kind string

const (
	Model   Kind = "model"
	Sandbox Kind = "sandbox"
	// Call 是 Call 中实时语音模型的用量。
	Call Kind = "call"
	// Speech 是按住说话的语音识别与播报：识别的输入"token"是音频秒数，播报的输出"token"
	// 是字数，价格表按每百万秒、每百万字配置。
	Speech Kind = "speech"
	// Loop 是外部循环的一步：按步计价，计入配额与计费；Model 是登记的键 "<业务线>/<名称>"。
	Loop Kind = "loop"
)

// Anonymous 是注销后的 EndUser：其用量仍计入业务线合计，但不再留存个人标识。
const Anonymous = "~"

// Entry 是一条用量记录。金额单位是微元（10⁻⁶ 元）。
type Entry struct {
	ID string
	// IdempotencyKey 保留全局幂等键；不含 Session 或用户内容，匿名化后仍用于防止重复计量。
	IdempotencyKey string
	BusinessLine   string
	EndUser        string
	Kind           Kind
	// Model 是模型引用（provider/model）；沙箱执行为 "sandbox"。
	Model string
	// TargetID 是发起调用的 Target 版本（id@version），用于比较灰度版本的成本；沙箱执行为空。
	TargetID    string
	InputTokens uint64
	// CachedInputTokens 是 InputTokens 中命中前缀缓存的部分。
	CachedInputTokens uint64
	OutputTokens      uint64
	SandboxMillis     uint64
	Cost              int64
	At                time.Time
}

// DedupKey 保持全局幂等身份；ID 的槽位格式不另算一次费用。
func (e *Entry) DedupKey() string {
	if e.IdempotencyKey != "" {
		return e.IdempotencyKey
	}
	return e.ID
}

func (e *Entry) Validate() error {
	if e.ID == "" || e.BusinessLine == "" || e.EndUser == "" || e.EndUser == Anonymous || e.Kind == "" || e.Cost < 0 {
		return fmt.Errorf("usage: invalid entry %q", e.ID)
	}
	return nil
}

type GroupBy string

const (
	ByDay     GroupBy = "day"
	ByEndUser GroupBy = "end_user"
	ByModel   GroupBy = "model"
	ByTarget  GroupBy = "target"
)

// Query 汇总 [From, To) 内的用量；EndUser 为空表示整个业务线。按日汇总时日期取 Location 中的日期，
// Location 须是 IANA 时区（存储按名称换算）。
type Query struct {
	BusinessLine string
	EndUser      string
	From, To     time.Time
	GroupBy      GroupBy
	Location     *time.Location
}

type Row struct {
	Key               string `json:"key"`
	Calls             int64  `json:"calls"`
	Cost              int64  `json:"cost_micros"`
	InputTokens       uint64 `json:"input_tokens"`
	CachedInputTokens uint64 `json:"cached_input_tokens"`
	OutputTokens      uint64 `json:"output_tokens"`
	SandboxMillis     uint64 `json:"sandbox_millis"`
}

// Store 保存用量。实现须通过 usagetest 一致性套件。
type Store interface {
	// Record 写入一条用量；ID 已存在时不变（幂等）。
	Record(ctx context.Context, e *Entry) error
	// Spent 返回 [from, to) 内的金额；from、to 须与整点对齐。endUser 为空表示整个业务线。
	Spent(ctx context.Context, businessLine, endUser string, from, to time.Time) (int64, error)
	// Report 按 Query 汇总，结果按 Key 排序。
	Report(ctx context.Context, q Query) ([]Row, error)
	// DeleteEndUser 把 EndUser 的用量匿名化为 Anonymous；业务线合计不变。
	DeleteEndUser(ctx context.Context, businessLine, endUser string) error
	// AnonymizeEntry 接受对象 ID 或历史幂等键；只匿名化原 EndUser 的行，不存在或已匿名时无操作。
	// endUser 取写入时 Scope，匿名化后行留原分片，不能按 Anonymous 重新定位。
	AnonymizeEntry(ctx context.Context, endUser, id string) error
	// Prune 删除 before（向下取整到整点）之前的用量。
	Prune(ctx context.Context, before time.Time) error
}

// Price 是模型单价：元 / 百万 token，数值上等于微元 / token。
type Price struct {
	Input  float64 `yaml:"input"`
	Output float64 `yaml:"output"`
	// CachedInput 是命中前缀缓存的输入单价；未配置时按 Input 计（不假设折扣）。
	CachedInput *float64 `yaml:"cached_input"`
	// InputAudio、OutputAudio 是实时语音模型的音频 token 单价；未配置时按 Input、Output 计。
	InputAudio  *float64 `yaml:"input_audio"`
	OutputAudio *float64 `yaml:"output_audio"`
}

// PriceList 是部署配置中的价格表（pricing.yaml）。
type PriceList struct {
	Currency string           `yaml:"currency"`
	Models   map[string]Price `yaml:"models"`
	Sandbox  struct {
		// PerHour 是沙箱每小时执行时间的价格（元）。
		PerHour float64 `yaml:"per_hour"`
	} `yaml:"sandbox"`
	// Loops 是外部循环每一步的价格，键是登记的 "<业务线>/<名称>"。
	Loops map[string]LoopPrice `yaml:"loops"`
	// CustomModelBase 返回自定义供应商的价格回退键。第二个返回值为 false 时沿用原有规则。
	CustomModelBase func(string) (string, bool) `yaml:"-"`
}

// LoopPrice 是外部循环的单价。
type LoopPrice struct {
	// PerStep 是每一步的价格（元）。外部服务自己调用模型的费用由业务线承担，不在这里。
	PerStep float64 `yaml:"per_step"`
}

func LoadPriceList(path string) (*PriceList, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	p, err := ParsePriceList(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return p, nil
}

// ParsePriceList 从 YAML 字节解析并校验价格表，供通用 ConfigSource 与热更新使用。
func ParsePriceList(b []byte) (*PriceList, error) {
	p := &PriceList{}
	if err := yaml.Unmarshal(b, p); err != nil {
		return nil, err
	}
	valid := func(price float64) bool { return price >= 0 && !math.IsInf(price, 0) }
	optional := func(price *float64) bool { return price == nil || valid(*price) }
	for _, pr := range p.Models {
		if !valid(pr.Input) || !valid(pr.Output) || !optional(pr.CachedInput) || !optional(pr.InputAudio) || !optional(pr.OutputAudio) {
			return nil, errors.New("model prices must be finite and non-negative")
		}
	}
	if !valid(p.Sandbox.PerHour) {
		return nil, errors.New("sandbox price must be finite and non-negative")
	}
	for _, pr := range p.Loops {
		if !valid(pr.PerStep) || math.Round(pr.PerStep*1e6) >= 1<<63 {
			return nil, errors.New("loop prices must be finite, non-negative and representable in micro yuan")
		}
	}
	return p, nil
}

// Has 报告模型是否有价格；nil 价格表没有任何价格。
func (p *PriceList) Has(model string) bool {
	if p == nil {
		return false
	}
	_, ok := p.price(model)
	return ok
}

// price 查找模型单价。模型引用可以带思考强度后缀（"ark/doubao-seed-2-1-lite-260915:minimal"）：
// 没有为带后缀的引用单独定价时按不带后缀的模型计价——同一模型的单价不随思考强度变化，思考的 token 计入输出。
func (p *PriceList) price(model string) (Price, bool) {
	if pr, ok := p.Models[model]; ok {
		return pr, true
	}
	if p.CustomModelBase != nil {
		if base, custom := p.CustomModelBase(model); custom {
			pr, ok := p.Models[base]
			return pr, ok
		}
	}
	if i := strings.LastIndexByte(model, ':'); i > 0 {
		pr, ok := p.Models[model[:i]]
		return pr, ok
	}
	return Price{}, false
}

// ModelCost 返回一次模型调用的金额（微元）；没有价格时为 0。cached 是 input 中命中缓存的部分。
func (p *PriceList) ModelCost(model string, input, cached, output uint64) int64 {
	if p == nil {
		return 0
	}
	pr, _ := p.price(model)
	cached = min(cached, input)
	cachedPrice := pr.Input
	if pr.CachedInput != nil {
		cachedPrice = *pr.CachedInput
	}
	return int64(math.Round(float64(input-cached)*pr.Input + float64(cached)*cachedPrice + float64(output)*pr.Output))
}

// HasLoop 报告外部循环 "<业务线>/<名称>" 是否有价格。
func (p *PriceList) HasLoop(key string) bool {
	if p == nil {
		return false
	}
	_, ok := p.Loops[key]
	return ok
}

// LoopCost 返回外部循环一步的金额（微元）；没有价格时为 0。
func (p *PriceList) LoopCost(key string) int64 {
	if p == nil {
		return 0
	}
	return int64(math.Round(p.Loops[key].PerStep * 1e6))
}

// SandboxCost 返回沙箱执行 d 的金额（微元）。
// CallTokens 是实时语音模型一轮交互的用量。CachedInput 是输入中命中缓存的部分。
type CallTokens struct {
	InputText, InputAudio, CachedInput, OutputText, OutputAudio uint64
}

// CallCost 按文本与音频分别计价。厂商只给出命中缓存的总数：先从文本输入中扣除（缓存的主要是系统指令与上下文）。
func (p *PriceList) CallCost(model string, t CallTokens) int64 {
	if p == nil {
		return 0
	}
	pr, _ := p.price(model)
	or := func(x *float64, d float64) float64 {
		if x != nil {
			return *x
		}
		return d
	}
	cached := min(t.CachedInput, t.InputText+t.InputAudio)
	cachedText := min(cached, t.InputText)
	cachedAudio := cached - cachedText
	cost := float64(t.InputText-cachedText)*pr.Input + float64(t.InputAudio-cachedAudio)*or(pr.InputAudio, pr.Input) +
		float64(cached)*or(pr.CachedInput, pr.Input) + float64(t.OutputText)*pr.Output + float64(t.OutputAudio)*or(pr.OutputAudio, pr.Output)
	return int64(math.Round(cost))
}

func (p *PriceList) SandboxCost(d time.Duration) int64 {
	if p == nil || d <= 0 {
		return 0
	}
	return int64(math.Round(p.Sandbox.PerHour * 1e6 * d.Hours()))
}

// TierLimits 只替换 EndUser 日限额，不改变周期与历史用量。
type TierLimits struct {
	EndUserDaily float64 `yaml:"end_user_daily"`
}

var tierName = regexp.MustCompile(`^[a-z0-9_-]{1,32}$`)

// Limits 是业务线配置中的配额（元）；默认额度为零时该层不限制。
type Limits struct {
	Tiers        map[string]TierLimits `yaml:"tiers"`
	Monthly      float64               `yaml:"monthly"`
	EndUserDaily float64               `yaml:"end_user_daily"`
	// Timezone 决定日、月的边界，默认 Asia/Shanghai；偏移须为整小时（聚合按小时进行）。
	Timezone string `yaml:"timezone"`

	loc *time.Location
}

func (l Limits) Enabled() bool { return l.Monthly > 0 || l.EndUserDaily > 0 || len(l.Tiers) > 0 }

func positiveQuota(amount float64) bool {
	micros := math.Round(amount * 1e6)
	return micros > 0 && micros < 1<<63
}

// Prepare 校验并加载时区；业务线配置加载时调用。
func (l *Limits) Prepare() error {
	if l.Monthly != 0 && !positiveQuota(l.Monthly) || l.EndUserDaily != 0 && !positiveQuota(l.EndUserDaily) {
		return errors.New("quota: limits must be zero or positive and representable in micro yuan")
	}
	for name, tier := range l.Tiers {
		if !tierName.MatchString(name) {
			return fmt.Errorf("quota: invalid tier name %q", name)
		}
		if !positiveQuota(tier.EndUserDaily) {
			return fmt.Errorf("quota: tier %s end_user_daily must be positive and representable in micro yuan", name)
		}
	}
	tz := l.Timezone
	if tz == "" {
		tz = "Asia/Shanghai"
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return fmt.Errorf("quota: %w", err)
	}
	// 检查未来两年每个月初的偏移（覆盖夏令时切换），保证日、月边界与整点对齐。
	now := time.Now().In(loc)
	for i := range 24 {
		t := time.Date(now.Year(), now.Month()+time.Month(i), 1, 0, 0, 0, 0, loc)
		if _, off := t.Zone(); off%3600 != 0 {
			return fmt.Errorf("quota: timezone %s is not offset by whole hours", tz)
		}
	}
	l.loc = loc
	return nil
}

// Location 返回配额周期所在的时区。
func (l Limits) Location() *time.Location {
	if l.loc == nil {
		loc, _ := time.LoadLocation("Asia/Shanghai")
		return loc
	}
	return l.loc
}

// Yuan 把元换算为微元。
func Yuan(v float64) int64 { return int64(math.Round(v * 1e6)) }

// Period 是一层配额的当前周期。
type Period struct {
	Tier         string    `json:"tier,omitempty"`
	Scope        string    `json:"scope"` // "end_user" | "business_line"
	Limit        int64     `json:"limit_micros"`
	Spent        int64     `json:"spent_micros"`
	Start        time.Time `json:"start"`
	ResetAt      time.Time `json:"resets_at"`
	Exceeded     bool      `json:"exceeded"`
	BusinessLine string    `json:"business_line"`
	EndUser      string    `json:"end_user,omitempty"`
}

// Reason 是因该层配额挂起时 RunSuspended.reason 的取值。
func (p *Period) Reason() string { return p.Scope + "_quota" }

func dayOf(t time.Time, loc *time.Location) (time.Time, time.Time) {
	t = t.In(loc)
	start := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc)
	return start, start.AddDate(0, 0, 1)
}

func monthOf(t time.Time, loc *time.Location) (time.Time, time.Time) {
	t = t.In(loc)
	start := time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, loc)
	return start, start.AddDate(0, 1, 0)
}

// Quotas 按业务线配置检查配额。检查与扣减不原子：这是软上限。
type Quotas struct {
	Tiers  TierStore
	Store  Store
	Limits map[string]Limits
	// ExternalChecker 非 nil 时委托外部配额中台执行准入前检查（绕过本地 PriceList/Tier 表）。
	// 返回 ErrExceeded 表示配额耗尽（HTTP 429），其他错误按 Fail-Closed 拒绝。
	ExternalChecker func(ctx context.Context, businessLine, endUser string) error

	dynamicLimits atomic.Pointer[map[string]Limits]
}

// SetLimits 原子替换各业务线配额快照，供动态配置热更新使用。
func (q *Quotas) SetLimits(limits map[string]Limits) {
	if q == nil {
		return
	}
	cp := make(map[string]Limits, len(limits))
	for k, v := range limits {
		cp[k] = v
	}
	q.dynamicLimits.Store(&cp)
}

func (q *Quotas) limitFor(businessLine string) Limits {
	if q == nil {
		return Limits{}
	}
	if m := q.dynamicLimits.Load(); m != nil {
		return (*m)[businessLine]
	}
	return q.Limits[businessLine]
}

// Enabled 报告业务线是否配置了配额；nil 的 Quotas 不限制任何业务线。
func (q *Quotas) Enabled(businessLine string) bool {
	if q == nil {
		return false
	}
	return q.ExternalChecker != nil || q.limitFor(businessLine).Enabled()
}

// Location 返回业务线配额周期与用量报表所用的时区；未配置时为 Asia/Shanghai。
func (q *Quotas) Location(businessLine string) *time.Location {
	if q == nil {
		return Limits{}.Location()
	}
	return q.limitFor(businessLine).Location()
}

// Status 返回当前周期的各层配额（业务线、EndUser；endUser 为空时只有业务线）。
func (q *Quotas) Status(ctx context.Context, businessLine, endUser string, now time.Time) ([]*Period, error) {
	if q == nil || !q.limitFor(businessLine).Enabled() || q.Store == nil {
		return nil, nil
	}
	l := q.limitFor(businessLine)
	var out []*Period
	if l.Monthly > 0 {
		from, to := monthOf(now, l.Location())
		p := &Period{Scope: "business_line", Limit: Yuan(l.Monthly), Start: from, ResetAt: to, BusinessLine: businessLine}
		out = append(out, p)
	}
	tier, daily, err := q.EffectiveTier(ctx, businessLine, endUser)
	if err != nil {
		return nil, err
	}
	if daily > 0 && endUser != "" {
		from, to := dayOf(now, l.Location())
		p := &Period{Scope: "end_user", Tier: tier, Limit: Yuan(daily), Start: from, ResetAt: to, BusinessLine: businessLine, EndUser: endUser}
		out = append(out, p)
	}
	for _, p := range out {
		var err error
		if p.Spent, err = q.Store.Spent(ctx, businessLine, p.EndUser, p.Start, p.ResetAt); err != nil {
			return nil, err
		}
		p.Exceeded = p.Spent >= p.Limit
	}
	return out, nil
}

// Check 返回已超出的一层配额，没有时返回 nil。两层都超出时返回较晚重置的一层：
// 在它重置之前，另一层重置也无法恢复。
func (q *Quotas) Check(ctx context.Context, businessLine, endUser string, now time.Time) (*Period, error) {
	if q == nil {
		return nil, nil
	}
	if q.ExternalChecker != nil {
		if err := q.ExternalChecker(ctx, businessLine, endUser); err != nil {
			if errors.Is(err, ErrExceeded) {
				return &Period{
					Scope:        "external",
					BusinessLine: businessLine,
					EndUser:      endUser,
					Start:        now,
					ResetAt:      now,
					Exceeded:     true,
				}, nil
			}
			return nil, err
		}
	}
	ps, err := q.Status(ctx, businessLine, endUser, now)
	if err != nil {
		return nil, err
	}
	var worst *Period
	for _, p := range ps {
		if p.Exceeded && (worst == nil || p.ResetAt.After(worst.ResetAt)) {
			worst = p
		}
	}
	return worst, nil
}

// ErrExceeded 表示配额已用尽（HTTP 429）。
var ErrExceeded = tracing.NewError("quota_exceeded", "quota exceeded")

// ExceededError 携带超出的一层配额。
type ExceededError struct{ Period *Period }

func (e *ExceededError) Error() string {
	return fmt.Sprintf("%s quota exceeded until %s", e.Period.Scope, e.Period.ResetAt.UTC().Format(time.RFC3339))
}

func (e *ExceededError) Unwrap() error { return ErrExceeded }
