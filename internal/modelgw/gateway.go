// Package modelgw 统一受管模型调用的准入、计量与流取消。
package modelgw

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/clock"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/modelgw/modelstream"
	"yanshi/internal/moderation"
	"yanshi/internal/realtime"
	"yanshi/internal/usage"
)

var (
	ErrDenied        = errors.New("model is outside the grant")
	ErrExpired       = errors.New("model grant expired")
	ErrDeleted       = errors.New("model subject deleted")
	ErrDeletionCheck = errors.New("model deletion check failed")
	ErrQuotaCheck    = errors.New("model quota check failed")
	ErrSlots         = errors.New("model endpoint admission failed")
	ErrNotConfigured = errors.New("model provider is not configured")
)

// Admission 由 L0 入口根据已核验的身份和配置构造。流标识只用于控制与计量。
type Admission struct {
	Scope         usage.Scope
	Agent         string
	AllowedModels []string
	Background    bool
	ExpiresAt     time.Time
	StepKey       string
	Stream        Stream
	OnUsage       func(string, *v1.Usage)

	checked         bool
	oneshot         string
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
	if !a.ExpiresAt.IsZero() && a.oneshot == "" {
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
	// 单次调用在初次生成前取得整组名额，Schema 修复沿用这次准入。
	if a.oneshot == "" {
		if err := g.quota(ctx, a, where); err != nil {
			closeGrant()
			return nil, nil, err
		}
	}
	if a.oneshot != "" {
		ctx = model.WithOneshot(ctx)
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
	callCtx, finish, err := g.start(ctx, a, req.Model, "loop_endpoint")
	if err != nil {
		return nil, err
	}
	defer finish()
	call, err := g.openCall(callCtx, a, modelstream.Model)
	if err != nil {
		return nil, err
	}
	defer call.close()
	if err := call.startProvider(); err != nil {
		return nil, err
	}
	var delta func(model.Delta)
	if onDelta != nil {
		delta = func(d model.Delta) {
			if call.err() == nil {
				onDelta(d)
			}
		}
	}
	resp, callErr := g.Model.Generate(call.ctx, req, delta)
	var evidence modelstream.Evidence
	if resp != nil && callErr == nil {
		evidence = modelstream.ProviderCompleted
	}
	var receipt *usage.Entry
	if resp != nil && call.lease != nil && resp.Usage != nil && g.Meter != nil && g.Meter.Store != nil {
		u := resp.Usage
		receipt = call.receipt(a, usage.Model, req.Model, u.GetInputTokens(), u.GetCachedInputTokens(), u.GetOutputTokens())
	}
	if err := call.complete(evidence, receipt); err != nil {
		return nil, err
	}
	if resp != nil {
		if call.lease == nil {
			g.meterModel(call.ctx, a, req.Model, resp.Usage)
		} else {
			observeModel(a, req.Model, resp.Usage)
		}
	}
	if callErr == nil {
		callErr = call.err()
	}
	if callErr != nil || resp == nil {
		return resp, callErr
	}
	if err := g.CheckDeletion(context.WithoutCancel(callCtx), a.Scope); err != nil {
		if a.oneshot != "" {
			// 评测仍需包含已消耗的用量。
			return &model.Response{Usage: resp.Usage}, err
		}
		return nil, err
	}
	return resp, nil
}

func (g *Gateway) meterModel(ctx context.Context, a Admission, ref string, u *v1.Usage) {
	deadline := time.Now().Add(10 * time.Second)
	if a.oneshot != "" {
		deadline = a.ExpiresAt
	}
	meterCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()
	if a.oneshot != "" {
		g.Meter.Oneshot(meterCtx, a.Scope, "use_"+g.id(), a.oneshot, ref, u, g.Now())
	} else {
		g.Meter.Model(meterCtx, a.Scope, "use_"+g.id(), a.Agent, ref, u, g.Now())
	}
	observeModel(a, ref, u)
}

func observeModel(a Admission, ref string, u *v1.Usage) {
	ObserveTokens(u)
	if a.OnUsage != nil {
		a.OnUsage(ref, u)
	}
}

func ObserveTokens(u *v1.Usage) {
	metrics.ModelTokens.WithLabelValues("input").Add(float64(u.GetInputTokens()))
	metrics.ModelTokens.WithLabelValues("output").Add(float64(u.GetOutputTokens()))
	metrics.ModelTokens.WithLabelValues("cached_input").Add(float64(u.GetCachedInputTokens()))
}
