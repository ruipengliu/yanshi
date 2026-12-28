// Package modelgw 统一受管模型调用的准入、计量与流取消。
package modelgw

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// streamAuthorityLease 仅在可信推送监听下短周期复用流式增量授权，避免逐 token 查库与重放快照。
const streamAuthorityLease = 2 * time.Second

var (
	ErrDenied        = tracing.NewError("model_denied", "model is outside the grant")
	ErrExpired       = tracing.NewError("model_expired", "model grant expired")
	ErrDeleted       = tracing.NewError("session_deleted", "session deleted")
	ErrDeletionCheck = tracing.NewError("deletion_check_failed", "deletion check failed")
	ErrQuotaCheck    = tracing.NewError("quota_check_failed", "quota check failed")
	ErrSlots         = tracing.NewError("model_slots_busy", "model endpoint admission failed")
	ErrNotConfigured = tracing.NewError("model_not_configured", "model provider is not configured")
)

// Admission 由 L0 入口根据已核验的身份和配置构造。流标识只用于控制与计量。
type Admission struct {
	Scope         usage.Scope
	TargetID      string
	AllowedModels []string
	Background    bool
	ExpiresAt     time.Time
	StepKey       string
	Stream        Stream
	OnUsage       func(string, *v2.Usage)
	// Reauthorize 在每次外发和交付之前复核原授权，包括排队后的重试与流式增量。
	Reauthorize func(context.Context) error
	// WatchDelta 非 nil 时为流式增量订阅权威与会话事件变更信号；监听不可信或收到失效信号时退回逐帧复核。
	WatchDelta func(context.Context) policy.AuthorityWatch

	checked         bool
	authorizedReply bool
}

// Stream 绑定取消的归属与代次。缺省代次的 HTTP 调用随请求断开取消。
type Stream = modelstream.Key

type Gateway struct {
	Model     model.Provider
	Speech    SpeechProvider
	ASRModel  string
	TTSModel  string
	Realtime  *realtime.Gateway
	Moderator moderation.Moderator
	Meter     *usage.Meter
	Quotas    *usage.Quotas
	Deletions lifecycle.Deletions
	Clock     clock.Clock
	IDs       ids.Generator
	RemoteMax int
	Streams   modelstream.Store
	// StreamLease 为持久流租约时长，缺省 30 秒。
	StreamLease time.Duration

	Slots     model.Slots
	mu        sync.Mutex
	active    map[Stream]*activeStream
	owned     map[Stream]*streamLease
	ownerOnce sync.Once
	owner     string
}

type activeStream struct {
	kind      modelstream.Kind
	cancel    context.CancelFunc
	cancelled bool
}

// stop 仅证明本地转发已经停止。模型提供商没有可归因的终止回执。
func (a *activeStream) stop() {
	if !a.cancelled {
		a.cancelled = true
		a.cancel()
		metrics.StreamTerminationUnknown.WithLabelValues(string(a.kind)).Inc()
	}
}

const DefaultRemoteMax = 8

// Now 返回计量时钟的当前时间，未配置时使用系统时钟。
func (g *Gateway) Now() time.Time {
	if g.Clock == nil {
		return time.Now()
	}
	return g.Clock.Now()
}

func (g *Gateway) id() string {
	if g.IDs == nil {
		return ids.Random()()
	}
	return g.IDs()
}

func (a Admission) CheckModel(ref string) error {
	if ref == "" || !slices.Contains(a.AllowedModels, ref) {
		return ErrDenied
	}
	return nil
}

func (g *Gateway) CheckDeletion(ctx context.Context, scope usage.Scope) error {
	if g.Deletions == nil {
		return nil
	}
	if scope.SessionID != "" {
		gone, err := lifecycle.Deleted(ctx, g.Deletions, scope.SessionID)
		if err != nil {
			return errors.Join(ErrDeletionCheck, err)
		}
		if gone {
			return ErrDeleted
		}
	}
	gone, err := lifecycle.EndUserDeleted(ctx, g.Deletions, scope.BusinessLine, scope.EndUser)
	if err != nil {
		return errors.Join(ErrDeletionCheck, err)
	}
	if gone {
		return ErrDeleted
	}
	return nil
}

func (g *Gateway) recheck(ctx context.Context, a Admission) error {
	if err := g.CheckDeletion(ctx, a.Scope); err != nil {
		return err
	}
	if a.Reauthorize != nil {
		if err := a.Reauthorize(ctx); err != nil {
			return err
		}
	}
	if !a.ExpiresAt.IsZero() && !g.Now().Before(a.ExpiresAt) {
		return ErrExpired
	}
	return ctx.Err()
}

// Preflight 保留 HTTP 在读取请求正文前检查删除屏障的顺序。
func (g *Gateway) Preflight(ctx context.Context, a Admission) (Admission, error) {
	err := g.CheckDeletion(ctx, a.Scope)
	a.checked = err == nil
	return a, err
}

// CheckQuota 也供 Worker 决定挂起与重新停放，沿用每步的配额读取。
func (g *Gateway) CheckQuota(ctx context.Context, s usage.Scope, where string) (*usage.Period, error) {
	p, err := g.Quotas.Check(ctx, s.BusinessLine, s.EndUser, g.Now())
	if p != nil && where != "" {
		metrics.QuotaRejections.WithLabelValues(p.Scope, where).Inc()
	}
	return p, err
}

func (g *Gateway) quota(ctx context.Context, a Admission, where string) error {
	p, err := g.CheckQuota(ctx, a.Scope, where)
	if err != nil {
		return errors.Join(ErrQuotaCheck, err)
	}
	if p != nil {
		return &usage.ExceededError{Period: p}
	}
	return nil
}

func (g *Gateway) start(ctx context.Context, a Admission, ref, where string) (context.Context, func(), error) {
	if err := a.CheckModel(ref); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	var closeGrant context.CancelFunc = func() {}
	if !a.ExpiresAt.IsZero() {
		remaining := a.ExpiresAt.Sub(g.Now())
		if remaining <= 0 {
			return nil, nil, ErrExpired
		}
		ctx, closeGrant = context.WithTimeout(ctx, remaining)
	}
	if !a.checked {
		if err := g.CheckDeletion(ctx, a.Scope); err != nil {
			closeGrant()
			return nil, nil, err
		}
	}
	if err := g.quota(ctx, a, where); err != nil {
		closeGrant()
		return nil, nil, err
	}
	if a.Background {
		ctx = model.WithBackground(ctx)
	}
	finish := closeGrant
	if a.StepKey == "" {
		return ctx, finish, nil
	}
	limit := g.RemoteMax
	if limit <= 0 {
		limit = DefaultRemoteMax
	}
	const wait = 2 * time.Second
	release, err := g.Slots.AcquireAll(ctx, []model.SlotReq{
		{Key: "loop:total", Limit: limit, Wait: wait},
		{Key: "loop:step:" + a.Scope.SessionID + "/" + a.StepKey, Limit: 2, Wait: wait},
	})
	if err != nil {
		finish()
		return nil, nil, errors.Join(ErrSlots, err)
	}
	return ctx, func() { release(); finish() }, nil
}

func (g *Gateway) register(ctx context.Context, stream Stream, kind modelstream.Kind) (context.Context, func(), error) {
	if stream.Key == "" || stream.Generation == 0 {
		return ctx, func() {}, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.active[stream]; ok {
		return nil, nil, model.ErrBusy
	}
	ctx, cancel := context.WithCancel(ctx)
	if g.active == nil {
		g.active = make(map[Stream]*activeStream)
	}
	active := &activeStream{kind: kind, cancel: cancel}
	g.active[stream] = active
	return ctx, func() {
		g.mu.Lock()
		if ctx.Err() != nil {
			active.stop()
		}
		delete(g.active, stream)
		g.mu.Unlock()
		cancel()
	}, nil
}

// CancelScoped 先持久化取消，通知与本机停止都在提交后发生。
func (g *Gateway) CancelScoped(ctx context.Context, stream Stream) error {
	if g.Streams != nil && stream.SessionID != "" {
		_, err := modelstream.Cancel(ctx, g.Streams, stream, g.id(), "requested")
		if err != nil {
			return err
		}
		g.mu.Lock()
		if lease := g.owned[stream]; lease != nil {
			lease.cancel()
		}
		g.mu.Unlock()
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if a := g.active[stream]; a != nil {
		a.stop()
		return nil
	}
	return modelstream.ErrMissing
}

// Cancel 供 L0 进程内按受信的流标识取消。
func (g *Gateway) Cancel(streamKey string, generation uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	found := false
	for stream, active := range g.active {
		if stream.Key == streamKey && stream.Generation == generation {
			active.stop()
			found = true
		}
	}
	return found
}

func (g *Gateway) Generate(ctx context.Context, a Admission, req *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	if req == nil {
		return nil, ErrDenied
	}
	if g.Model == nil {
		return nil, ErrNotConfigured
	}
	ref := req.Model
	callCtx, finish, err := g.start(ctx, a, ref, "loop_endpoint")
	if err != nil {
		return nil, err
	}
	defer finish()
	call, err := g.openCall(callCtx, a, modelstream.Model)
	if err != nil {
		return nil, err
	}
	defer call.close()
	// 增量回调按 Provider 契约同步执行。拒绝后只取消上游，保留租约上下文结清已有调用。
	providerCtx, stop := context.WithCancel(call.ctx)
	defer stop()
	var delta func(model.Delta)
	var deliveryErr error
	var deltaWatch policy.AuthorityWatch
	var watching bool
	var leaseUntil time.Time
	if onDelta != nil {
		if a.WatchDelta != nil {
			deltaWatch = a.WatchDelta(call.ctx)
			if deltaWatch.Stop != nil {
				defer deltaWatch.Stop()
			}
			watching = deltaWatch.Trusted && deltaWatch.Poll != nil
		}
		delta = func(d model.Delta) {
			if deliveryErr != nil {
				return
			}
			if err := call.err(); err != nil {
				deliveryErr = err
				stop()
				return
			}
			now := g.Now()
			if !a.ExpiresAt.IsZero() && !now.Before(a.ExpiresAt) {
				deliveryErr = ErrExpired
				stop()
				return
			}
			if watching && now.Before(leaseUntil) && !deltaWatch.Poll() {
				onDelta(d)
				return
			}
			start := g.Now()
			if deliveryErr = call.authorize(providerCtx, a); deliveryErr != nil {
				stop()
				return
			}
			if watching {
				if deltaWatch.Poll() {
					// 监听断链或收到变更通知：放弃租约并回退到逐帧完整复核。
					if deltaWatch.Stop != nil {
						deltaWatch.Stop()
					}
					watching = false
				} else {
					leaseUntil = start.Add(streamAuthorityLease)
				}
			}
			onDelta(d)
		}
	}
	resp, callErr := model.GenerateChecked(providerCtx, g.Model, req, delta, func(attempt context.Context) error {
		start := g.Now()
		if err := call.startProvider(attempt, a); err != nil {
			return err
		}
		if watching {
			if deltaWatch.Poll() {
				if deltaWatch.Stop != nil {
					deltaWatch.Stop()
				}
				watching = false
			} else {
				leaseUntil = start.Add(streamAuthorityLease)
			}
		}
		return nil
	})
	if !call.started {
		return nil, callErr
	}
	var evidence modelstream.Evidence
	if resp != nil && callErr == nil {
		evidence = modelstream.ProviderCompleted
	}
	var receipt *usage.Entry
	if resp != nil && call.lease != nil && resp.Usage != nil && g.Meter != nil && g.Meter.Store != nil {
		u := resp.Usage
		receipt = call.receipt(a, usage.Model, ref, u.GetInputTokens(), u.GetCachedInputTokens(), u.GetOutputTokens())
	}
	if err := call.complete(evidence, receipt); err != nil {
		return nil, err
	}
	if deliveryErr != nil {
		callErr = deliveryErr
	} else if callErr == nil {
		callErr = call.err()
	}
	if resp == nil {
		if callErr == nil {
			callErr = callCtx.Err()
		}
		return nil, callErr
	}
	if call.lease == nil {
		g.meterModel(callCtx, a, ref, resp.Usage)
	} else {
		// 持久控制的用量随终态回执结清，这里只记指标。
		observeModel(a, ref, resp.Usage)
	}
	// 步令牌端点沿用基线：提供商已报错时直接返回该错误（含模型超时），不再用可能已到期的上下文读库；
	// 计量期间步令牌到期时同样按调用超时处理。两种情况都丢弃正文。
	if a.StepKey != "" {
		if callErr != nil {
			return nil, callErr
		}
		if callCtx.Err() == context.DeadlineExceeded {
			return nil, context.DeadlineExceeded
		}
	}
	// 有截止时间时，即使下游取消也复核墓碑，复查仍受同一个截止时间约束。
	checkCtx := callCtx
	if deadline, ok := callCtx.Deadline(); ok {
		var cancel context.CancelFunc
		checkCtx, cancel = context.WithDeadline(context.WithoutCancel(callCtx), deadline)
		defer cancel()
	}
	err = g.recheck(checkCtx, a)
	switch {
	case err == nil && callCtx.Err() != nil:
		err = callCtx.Err()
	case err == nil:
		err = callErr
	}
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (g *Gateway) meterModel(ctx context.Context, a Admission, ref string, u *v2.Usage) {
	// 已消耗的用量独立结算，模型和身份期限只约束内容交付。
	meterCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	g.Meter.Model(meterCtx, a.Scope, "use_"+g.id(), a.TargetID, ref, u, g.Now())
	observeModel(a, ref, u)
}

func observeModel(a Admission, ref string, u *v2.Usage) {
	ObserveTokens(u)
	if a.OnUsage != nil {
		a.OnUsage(ref, u)
	}
}

func ObserveTokens(u *v2.Usage) {
	metrics.ModelTokens.WithLabelValues("input").Add(float64(u.GetInputTokens()))
	metrics.ModelTokens.WithLabelValues("output").Add(float64(u.GetOutputTokens()))
	metrics.ModelTokens.WithLabelValues("cached_input").Add(float64(u.GetCachedInputTokens()))
}
