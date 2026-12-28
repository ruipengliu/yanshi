package model

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// 调用提供商的约束：每次调用有时限；可重试的失败（限流、服务端错误、连接中断）以带抖动的
// 指数退避重试；每个提供商一个准入器，限制并发与发起速率，排队时交互调用优先。
// 没有这些，上游卡住时 Worker 永远持有租约，Run 停在 running；配额触顶时所有 Worker 一齐重试，加剧拥塞。

// ErrTimeout 表示一次调用超过了时限。它不重试：同样的请求多半同样耗时，交给 Worker 的模型错误计数处理。
var ErrTimeout = tracing.NewError("model_timeout", "model call timed out")

// ErrStalled 表示流式响应在 StallTimeout 内没有任何数据：连接多半已断开而未被察觉。尚未输出任何内容时可以重试。
var ErrStalled = tracing.NewError("model_stalled", "model stream stalled")

// ErrCircuitOpen 表示提供商连续上游失败触发熔断，当前冷却窗口内快速失败。
var ErrCircuitOpen = tracing.NewError("model_circuit_open", "model circuit breaker open")

// Limits 是对一个提供商的调用约束。零值表示不限制、不重试、不熔断。
type Limits struct {
	// Timeout 是一次调用（不含排队与重试等待）的时限。
	Timeout time.Duration
	// Deadline 是整个调用的总时限：在速率与并发上限处的排队、每次尝试、重试前的等待都计入。
	// 到期返回 ErrTimeout；剩余时间不够等到下一次重试时（如 Retry-After 更长）立即放弃。0 表示不限。
	Deadline time.Duration
	// MaxConcurrency 是同时进行的调用上限。
	MaxConcurrency int
	// MinBackground 只在并发受限时生效：释放时先补足后台 Run 的份额，不抢占，也不是后台上限。
	// 必须非负，且在 MaxConcurrency > 0 时小于 MaxConcurrency。
	MinBackground int
	// RPS 是每秒发起调用的上限（令牌桶，突发量为一秒的量）。
	RPS float64
	// Retries 是可重试失败的重试次数；Backoff 是首次重试前的等待，之后翻倍，不超过 MaxBackoff。
	// 提供商给出 Retry-After 时取较大者，且不受 MaxBackoff 截断：提前重试只会再被限流一次，白白消耗一次调用。
	Retries             int
	Backoff, MaxBackoff time.Duration
	// BreakerThreshold 是连续上游失败（可重试错误或超时）触发熔断的阈值；0 表示禁用熔断器。
	BreakerThreshold int
	// BreakerCooldown 是熔断打开后拒绝请求的冷却时长；<= 0 时默认 30 秒。
	BreakerCooldown time.Duration
}

// Validate 拒绝无效的资源限制以及会把全部并发份额留给后台 Run 的配置。
func (l Limits) Validate() error {
	if l.MaxConcurrency < 0 || l.RPS < 0 || math.IsNaN(l.RPS) || math.IsInf(l.RPS, 0) {
		return errors.New("model concurrency and rps must be finite and non-negative")
	}
	if l.Timeout < 0 || l.Deadline < 0 || l.Retries < 0 || l.Backoff < 0 || l.MaxBackoff < 0 {
		return errors.New("model timeouts and retry settings must be non-negative")
	}
	if l.MinBackground < 0 {
		return errors.New("model min background must be non-negative")
	}
	if l.BreakerThreshold < 0 || l.BreakerCooldown < 0 {
		return errors.New("model breaker settings must be non-negative")
	}
	if l.MaxConcurrency > 0 && l.MinBackground >= l.MaxConcurrency {
		return errors.New("model min background must be less than model concurrency; for concurrency 1, set -model-min-background=0")
	}
	return nil
}

// Guard 以 Limits 包装一个提供商。
type Guard struct {
	Name     string
	Provider Provider
	Limits   Limits

	once    sync.Once
	gate    *admission
	rate    *tokenBucket
	breaker *circuitBreaker
	sleep   func(context.Context, time.Duration) error
}

var (
	_ Provider = (*Guard)(nil)
	_ Embedder = (*Guard)(nil)
)

func (g *Guard) init() {
	g.once.Do(func() {
		if g.Limits.MaxConcurrency > 0 {
			g.gate = &admission{limit: g.Limits.MaxConcurrency, minBackground: g.Limits.MinBackground}
		}
		if g.Limits.RPS > 0 {
			g.rate = &tokenBucket{rate: g.Limits.RPS, burst: max(g.Limits.RPS, 1), now: time.Now}
		}
		if g.Limits.BreakerThreshold > 0 {
			cooldown := g.Limits.BreakerCooldown
			if cooldown <= 0 {
				cooldown = 30 * time.Second
			}
			g.breaker = &circuitBreaker{
				threshold: g.Limits.BreakerThreshold,
				cooldown:  cooldown,
				now:       time.Now,
			}
		}
		if g.sleep == nil {
			g.sleep = sleepCtx
		}
	})
}

type backgroundKey struct{}

// WithBackground 标记后台模型调用：后台 Run 参与最低份额回填。
func WithBackground(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundKey{}, true)
}

func background(ctx context.Context) bool { b, _ := ctx.Value(backgroundKey{}).(bool); return b }

// IsBackground 报告 ctx 是否标记了后台调用：外部循环把它写进步令牌，经内核模型端点的调用沿用这一步的类别。
func IsBackground(ctx context.Context) bool { return background(ctx) }

type admissionClass int

const (
	interactive admissionClass = iota
	backgroundRun
	admissionClasses
)

func classOf(ctx context.Context) admissionClass {
	if background(ctx) {
		return backgroundRun
	}
	return interactive
}

func (c admissionClass) String() string {
	return [...]string{"interactive", "background"}[c]
}

func (g *Guard) Generate(ctx context.Context, req *Request, onDelta func(Delta)) (*Response, error) {
	return g.GenerateChecked(ctx, req, onDelta, nil)
}

func (g *Guard) GenerateChecked(ctx context.Context, req *Request, onDelta func(Delta), before BeforeAttempt) (*Response, error) {
	var resp *Response
	err := g.do(ctx, req.Model, func(ctx context.Context) (bool, error) {
		emitted := false
		var cb func(Delta)
		if onDelta != nil {
			cb = func(d Delta) { emitted = true; onDelta(d) }
		}
		var err error
		resp, err = GenerateChecked(ctx, g.Provider, req, cb, before)
		// 已经输出过增量时不重试：订阅者已经看到了这次的部分输出。
		return !emitted, err
	})
	return resp, err
}

func (g *Guard) Embed(ctx context.Context, modelID string, texts []string) ([][]float32, error) {
	e, ok := g.Provider.(Embedder)
	if !ok {
		return nil, fmt.Errorf("model provider %q does not support embeddings", g.Name)
	}
	var vecs [][]float32
	err := g.do(ctx, modelID, func(ctx context.Context) (bool, error) {
		var err error
		vecs, err = e.Embed(ctx, modelID, texts)
		return true, err
	})
	return vecs, err
}

// errDeadline 是总时限（Limits.Deadline）到期的原因。
var errDeadline = errors.New("model call deadline")

// Do 在 Guard 的并发、限速、熔断与重试策略下执行一次通用上游调用。g 为 nil 时直接执行。
func (g *Guard) Do(ctx context.Context, modelID string, call func(context.Context) (bool, error)) error {
	if g == nil {
		_, err := call(ctx)
		return err
	}
	return g.do(ctx, modelID, call)
}

// do 执行 call，按需排队、限时与重试。call 返回这次失败是否可以安全重试（例如尚未输出任何内容）。
func (g *Guard) do(ctx context.Context, modelID string, call func(context.Context) (bool, error)) error {
	if err := g.Limits.Validate(); err != nil {
		return err
	}
	g.init()
	parent := ctx
	if g.Limits.Deadline > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, g.Limits.Deadline, errDeadline)
		defer cancel()
	}
	err := g.retry(ctx, modelID, call)
	if err != nil && parent.Err() == nil && errors.Is(context.Cause(ctx), errDeadline) {
		metrics.ModelDeadlines.WithLabelValues(g.Name).Inc()
		return fmt.Errorf("model %s: %w: no result within %s including queueing and retries", modelID, ErrTimeout, g.Limits.Deadline)
	}
	return err
}

func (g *Guard) retry(ctx context.Context, modelID string, call func(context.Context) (bool, error)) error {
	parent := tracing.FromContext(ctx)
	attempt := 0
	if parent != nil {
		defer func() { parent.Set(tracing.Count(tracing.Retries, attempt)) }()
	}
	for ; ; attempt++ {
		safe, err := g.attempt(ctx, modelID, call)
		if err == nil || ctx.Err() != nil || !safe || attempt >= g.Limits.Retries || !Retryable(err) {
			return err
		}
		wait := g.backoff(attempt, err)
		if dl, ok := ctx.Deadline(); ok && time.Until(dl) < wait {
			return err // 等不到下一次重试：现在就交还这次的错误，而不是睡到总时限到期
		}
		metrics.ModelRetries.WithLabelValues(g.Name).Inc()
		if err := g.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func (g *Guard) attempt(ctx context.Context, modelID string, call func(context.Context) (bool, error)) (bool, error) {
	if g.breaker != nil {
		if !g.breaker.allow() {
			return false, fmt.Errorf("model %s: %w", modelID, ErrCircuitOpen)
		}
	}
	start := time.Now()
	class := classOf(ctx)
	span := tracing.FromContext(ctx).Child(tracing.ModelAdmission)
	// 先按类别交付并发名额，避免仍在并发门外排队的调用先消耗 RPS 令牌。
	if g.gate != nil {
		release, err := g.gate.acquire(ctx, class)
		if err != nil {
			if g.breaker != nil {
				g.breaker.releaseProbe()
			}
			span.End(TraceOutcome(err))
			return false, err
		}
		defer release()
	}
	if g.rate != nil {
		if err := g.rate.wait(ctx, g.sleep); err != nil {
			if g.breaker != nil {
				g.breaker.releaseProbe()
			}
			span.End(TraceOutcome(err))
			return false, err
		}
	}
	metrics.ModelAdmissionWait.WithLabelValues(g.Name, class.String()).Observe(metrics.Since(start))
	span.End(tracing.OK)
	actx := ctx
	if g.Limits.Timeout > 0 {
		var cancel context.CancelFunc
		actx, cancel = context.WithTimeout(ctx, g.Limits.Timeout)
		defer cancel()
	}
	safe, err := call(actx)
	// 本地授权失败可能也带着超时或 503。没有访问上游，不能重试、计入熔断或占住探测名额。
	var denied *attemptDenied
	if err != nil && errors.As(err, &denied) {
		if g.breaker != nil {
			g.breaker.releaseProbe()
		}
		return false, err
	}
	if err != nil && ctx.Err() == nil && errors.Is(actx.Err(), context.DeadlineExceeded) {
		err = fmt.Errorf("model %s: %w after %s", modelID, ErrTimeout, g.Limits.Timeout)
	}
	if g.breaker != nil {
		g.breaker.record(ctx.Err() == nil && isUpstreamFailure(err), err == nil || ctx.Err() != nil)
	}
	return safe, err
}

func isUpstreamFailure(err error) bool {
	return err != nil && (Retryable(err) || errors.Is(err, ErrTimeout))
}

type circuitBreaker struct {
	mu        sync.Mutex
	threshold int
	cooldown  time.Duration
	now       func() time.Time
	failures  int
	openUntil time.Time
	probing   bool
}

func (cb *circuitBreaker) allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.openUntil.IsZero() {
		return true
	}
	if cb.now().Before(cb.openUntil) || cb.probing {
		return false
	}
	cb.probing = true
	return true
}

func (cb *circuitBreaker) releaseProbe() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.probing = false
}

func (cb *circuitBreaker) record(upstreamFail, resetProbe bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if upstreamFail {
		cb.failures++
		if cb.probing || cb.failures >= cb.threshold {
			cb.openUntil = cb.now().Add(cb.cooldown)
			cb.probing = false
		}
		return
	}
	if resetProbe || !cb.probing {
		cb.failures = 0
		cb.openUntil = time.Time{}
		cb.probing = false
	}
}

// TraceOutcome 只按现有的错误类别记录结果。
func TraceOutcome(err error) tracing.Outcome {
	switch {
	case err == nil:
		return tracing.OK
	case errors.Is(err, ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		return tracing.Timeout
	case errors.Is(err, context.Canceled):
		return tracing.Canceled
	default:
		return tracing.Error
	}
}

// backoff 是第 attempt 次失败后的等待：指数退避加抖动（避免同时失败的调用一齐重试）；提供商给出的 Retry-After
// 更长时以它为准。
func (g *Guard) backoff(attempt int, err error) time.Duration {
	base := g.Limits.Backoff
	if base <= 0 {
		base = time.Second
	}
	ceiling := g.Limits.MaxBackoff
	if ceiling <= 0 {
		ceiling = 30 * time.Second
	}
	d := min(base<<attempt, ceiling)
	d = d/2 + jitterDuration(d/2+1) // 抖动：[d/2, d]
	var pe *ProviderError
	if errors.As(err, &pe) && pe.RetryAfter > d {
		d = pe.RetryAfter
	}
	return d
}

// jitterDuration 返回 [0, limit) 内的随机退避时长；limit 非正或随机源异常时退回 0（不额外抖动）。
func jitterDuration(limit time.Duration) time.Duration {
	if limit <= 0 {
		return 0
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(limit)))
	if err != nil {
		return 0
	}
	return time.Duration(n.Int64())
}

// Retryable 报告失败是否是暂时的：限流、服务端错误、连接中断、流停滞。上下文超长、参数错误、鉴权失败、
// 超时与取消不重试。
func Retryable(err error) bool {
	var denied *attemptDenied
	switch {
	case err == nil, errors.As(err, &denied), errors.Is(err, ErrContextOverflow), errors.Is(err, ErrTimeout),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return false
	case errors.Is(err, ErrStalled), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, syscall.ECONNRESET),
		errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, syscall.EPIPE):
		return true
	}
	var pe *ProviderError
	if errors.As(err, &pe) {
		// Status 为 0 是流中途报告的错误：此时尚无输出（否则不会重试），按暂时性错误处理。
		return pe.Status == 0 || slices.Contains([]int{408, 409, 425, 429, 500, 502, 503, 504, 529}, pe.Status)
	}
	var ne net.Error
	return errors.As(err, &ne)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// admission 在释放时回填后台 Run 的最低份额，其余名额按两类优先级、类内先来先得交付。
type admission struct {
	mu            sync.Mutex
	limit         int
	minBackground int
	inflight      int
	active        [admissionClasses]int
	waiting       [admissionClasses][]chan struct{}
}

func (a *admission) acquire(ctx context.Context, class admissionClass) (func(), error) {
	a.mu.Lock()
	if err := ctx.Err(); err != nil {
		a.mu.Unlock()
		return nil, err
	}
	if a.inflight < a.limit && a.queued() == 0 {
		a.inflight++
		a.active[class]++
		a.mu.Unlock()
		return sync.OnceFunc(func() { a.release(class) }), nil
	}
	ch := make(chan struct{})
	a.waiting[class] = append(a.waiting[class], ch)
	a.mu.Unlock()
	select {
	case <-ch:
	case <-ctx.Done():
	}
	// 两个分支都复查取消：已经交付的名额也不能留给放弃等待的调用。
	if err := ctx.Err(); err != nil {
		a.mu.Lock()
		i := slices.Index(a.waiting[class], ch)
		if i >= 0 {
			a.waiting[class] = slices.Delete(a.waiting[class], i, i+1)
		} else {
			a.releaseLocked(class)
		}
		a.mu.Unlock()
		return nil, err
	}
	return sync.OnceFunc(func() { a.release(class) }), nil
}

// queued 在持锁时读取，防止快速路径越过已有等待者。
func (a *admission) queued() int {
	n := 0
	for _, q := range a.waiting {
		n += len(q)
	}
	return n
}

func (a *admission) release(class admissionClass) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.releaseLocked(class)
}

func (a *admission) releaseLocked(class admissionClass) {
	// 先扣除离开的调用，再判断是否需要回填；后台 Run 自己离开也会产生份额缺口。
	a.inflight--
	a.active[class]--
	if a.active[backgroundRun] < a.minBackground && len(a.waiting[backgroundRun]) > 0 {
		a.grant(backgroundRun)
		return
	}
	for q := range a.waiting {
		if len(a.waiting[q]) > 0 {
			a.grant(admissionClass(q))
			return
		}
	}
}

func (a *admission) grant(class admissionClass) {
	ch := a.waiting[class][0]
	a.waiting[class][0] = nil
	a.waiting[class] = a.waiting[class][1:]
	a.inflight++
	a.active[class]++
	close(ch)
}

// tokenBucket 限制发起调用的速率。
type tokenBucket struct {
	mu          sync.Mutex
	rate, burst float64
	tokens      float64
	last        time.Time
	now         func() time.Time
}

func (b *tokenBucket) wait(ctx context.Context, sleep func(context.Context, time.Duration) error) error {
	for {
		b.mu.Lock()
		now := b.now()
		if b.last.IsZero() {
			b.tokens = b.burst
		} else {
			b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
		}
		b.last = now
		if b.tokens >= 1 {
			b.tokens--
			b.mu.Unlock()
			return nil
		}
		need := time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
		b.mu.Unlock()
		if err := sleep(ctx, need); err != nil {
			return err
		}
	}
}
