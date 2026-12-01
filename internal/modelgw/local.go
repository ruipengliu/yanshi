package modelgw

import (
	"context"
	"slices"
	"sync"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/modelgw/modelstream"
	"yanshi/internal/usage"
)

// LocalRun 是 L0 持有的计量接收器。L1 只得到绑定本步骤的 Provider。
type LocalRun struct {
	gateway      *Gateway
	a            Admission
	ids          ids.Generator
	used         *v1.Usage
	ref          string
	mu           sync.Mutex
	closed       bool
	limit, calls int
	busy         bool
}

type localProvider struct {
	run      *LocalRun
	step     context.Context
	valid    func() bool
	provider model.Provider
}

// BindRun 由 Worker 在原有配额检查之后调用。valid 只读取已取得的租约，墓碑由原有提交与计量复查。
func (g *Gateway) BindRun(step context.Context, a Admission, valid func() bool, ids ids.Generator) (*LocalRun, model.Provider) {
	return g.bindRun(step, a, valid, ids, 1)
}

// BindCompaction 允许受信的 Worker 在前缀生成没有正文时再试一次文本摘要。
func (g *Gateway) BindCompaction(step context.Context, a Admission, valid func() bool, ids ids.Generator) (*LocalRun, model.Provider) {
	return g.bindRun(step, a, valid, ids, 2)
}

func (g *Gateway) bindRun(step context.Context, a Admission, valid func() bool, ids ids.Generator, limit int) (*LocalRun, model.Provider) {
	a.AllowedModels = slices.Clone(a.AllowedModels)
	run := &LocalRun{gateway: g, a: a, ids: ids, limit: limit}
	return run, localProvider{run: run, step: step, valid: valid, provider: g.Model}
}

func (p localProvider) Generate(ctx context.Context, req *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	r := p.run
	if req == nil {
		return nil, ErrDenied
	}
	ref := req.Model
	if err := r.a.CheckModel(ref); err != nil {
		return nil, err
	}
	if p.provider == nil {
		return nil, ErrNotConfigured
	}
	if err := p.claim(); err != nil {
		return nil, err
	}
	defer func() {
		r.mu.Lock()
		r.busy = false
		r.mu.Unlock()
	}()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(p.step, cancel)
	defer stop()
	if r.a.Background {
		ctx = model.WithBackground(ctx)
	}
	ctx, finish, err := r.gateway.register(ctx, r.a.Stream, modelstream.Model)
	if err != nil {
		return nil, err
	}
	defer finish()
	var delta func(model.Delta)
	if onDelta != nil {
		delta = func(d model.Delta) {
			if p.step.Err() == nil && p.valid() && ctx.Err() == nil {
				onDelta(d)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resp, err := p.provider.Generate(ctx, req, delta)
	if p.step.Err() != nil || !p.valid() {
		return nil, ErrExpired
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && resp != nil {
		r.mu.Lock()
		if !r.closed {
			r.used = proto.CloneOf(resp.Usage)
			r.ref = ref
		}
		r.mu.Unlock()
	}
	return resp, err
}

func (p localProvider) claim() error {
	r := p.run
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || p.step.Err() != nil || p.valid == nil || !p.valid() {
		return ErrExpired
	}
	if r.busy || r.calls >= r.limit {
		return ErrDenied
	}
	r.busy = true
	r.calls++
	return nil
}

// Finish 沿用旧 Run 只记录被采用的模型回复的口径。压缩前缀回退时只采用最后一次的摘要。
func (r *LocalRun) Finish(ctx context.Context, accepted bool) {
	r.mu.Lock()
	record := !r.closed && accepted && r.ref != ""
	r.closed = true
	ref, used := r.ref, r.used
	r.mu.Unlock()
	if record {
		r.gateway.RecordRun(ctx, r.a.Scope, r.ids, r.a.Agent, ref, used)
	}
}

// RecordRun 也支持 Worker 显式注入的旧式整步替身。
func (g *Gateway) RecordRun(ctx context.Context, scope usage.Scope, ids ids.Generator, agent, ref string, u *v1.Usage) {
	g.Meter.Model(ctx, scope, "use_"+ids(), agent, ref, u, g.Now())
}

// BeginOneshot 取得整次单次调用的配额与并发名额，多次生成共用。
func (g *Gateway) BeginOneshot(ctx context.Context, a Admission, name string, limits []model.SlotReq) (Admission, func(), error) {
	if err := g.quota(ctx, a, "oneshot"); err != nil {
		return Admission{}, nil, err
	}
	release, err := g.Slots.AcquireAll(ctx, limits)
	if err != nil {
		return Admission{}, nil, err
	}
	a.oneshot = name
	return a, release, nil
}
