package modelgw

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

var ErrStreamControl = errors.New("model stream control unavailable")

const (
	defaultStreamLease = 30 * time.Second
	controlTimeout     = 5 * time.Second
)

type streamCall struct {
	g         *Gateway
	kind      modelstream.Kind
	ctx       context.Context
	cleanup   func()
	stopWatch func()
	lease     *streamLease
	done      bool
	started   bool
}

type streamLease struct {
	row    modelstream.Record
	ttl    time.Duration
	cancel context.CancelFunc
	until  atomic.Pointer[time.Time]
	lost   atomic.Bool
	ended  atomic.Bool
}

// openCall 在请求校验、审核与并发准入之后登记。入口 A 使用已有 Worker 租约。
func (g *Gateway) openCall(ctx context.Context, a Admission, kind modelstream.Kind) (*streamCall, error) {
	key := a.Stream
	if g.Streams == nil || key.SessionID == "" {
		ctx, cleanup, err := g.register(ctx, key, kind)
		return &streamCall{g: g, kind: kind, ctx: ctx, cleanup: cleanup}, err
	}
	if key.Generation == 0 && kind != modelstream.Call {
		// 缺省代次仍由 HTTP 断开取消，但清扫方也能发现这次调用。
		key.Key = "model_" + g.id()
	}
	if key.Key == "" || key.SessionID != a.Scope.SessionID {
		return nil, ErrDenied
	}
	ttl := g.StreamLease
	if ttl < 3*time.Nanosecond {
		ttl = defaultStreamLease
	}
	// 以发起准入的时刻为起点，数据库往返耗时也从本地有效期扣除。
	until := g.Now().Add(ttl)
	admit, stop := context.WithTimeout(ctx, controlTimeout)
	defer stop()
	row, err := modelstream.Admit(admit, g.Streams, key, kind, g.ownerID(), ttl)
	switch {
	case errors.Is(err, modelstream.ErrDeleted):
		return nil, ErrDeleted
	case errors.Is(err, modelstream.ErrExists):
		return nil, model.ErrBusy
	case err != nil:
		return nil, errors.Join(ErrStreamControl, err)
	}

	ctx, cancel := context.WithCancel(ctx)
	lease := &streamLease{row: row, ttl: ttl, cancel: cancel}
	lease.until.Store(&until)
	call := &streamCall{g: g, kind: kind, ctx: ctx, lease: lease}
	call.cleanup = func() {
		cancel()
		g.mu.Lock()
		delete(g.owned, key)
		g.mu.Unlock()
	}

	// 撤回不应随 HTTP 请求断开而跳过。剩余写入都只更新已存在的记录。
	post, stopPost := context.WithTimeout(context.WithoutCancel(ctx), controlTimeout)
	defer stopPost()
	gone, err := lifecycle.Recheck(post, g.Deletions, key.SessionID, func(ctx context.Context) error {
		return g.Streams.DeleteSession(ctx, key.SessionID)
	})
	if gone || err != nil {
		call.close()
		if gone {
			return nil, errors.Join(ErrDeleted, err)
		}
		return nil, errors.Join(ErrDeletionCheck, err)
	}

	g.mu.Lock()
	if g.owned == nil {
		g.owned = make(map[Stream]*streamLease)
	}
	g.owned[key] = lease
	g.mu.Unlock()
	wake, unsubscribe := g.Streams.Subscribe(admit, key.SessionID)
	// 覆盖取消先于进程登记、或者 LISTEN 尚未生效时的窗口。
	if !g.checkLease(ctx, lease) {
		unsubscribe()
		call.close()
		return nil, call.err()
	}
	watch, stopWatch := context.WithCancel(ctx)
	done := make(chan struct{})
	call.stopWatch = func() { stopWatch(); <-done }
	go func() {
		defer close(done)
		g.watchLease(watch, lease, wake, unsubscribe)
	}()
	return call, nil
}

func (g *Gateway) ownerID() string {
	g.ownerOnce.Do(func() { g.owner = ids.Random()() })
	return g.owner
}

func (l *streamLease) remaining(g *Gateway) time.Duration {
	return l.until.Load().Sub(g.Now())
}

func (l *streamLease) valid(g *Gateway) bool {
	return !l.lost.Load() && l.remaining(g) > 0
}

func (l *streamLease) fence() {
	l.lost.Store(true)
	l.cancel()
}

func (g *Gateway) checkLease(ctx context.Context, l *streamLease) bool {
	check, stop := context.WithTimeout(ctx, min(l.ttl/3, controlTimeout))
	defer stop()
	row, err := g.Streams.Get(check, l.row.Key)
	if ctx.Err() != nil {
		return false
	}
	if err != nil || row.Status != modelstream.Active || row.OwnerEpoch != l.row.OwnerEpoch || row.Owner != l.row.Owner || !l.valid(g) {
		l.fence()
		return false
	}
	if row.Cancel.ID != "" {
		l.cancel()
		return false
	}
	return ctx.Err() == nil
}

func (g *Gateway) watchLease(ctx context.Context, l *streamLease, wake <-chan struct{}, unsubscribe func()) {
	defer unsubscribe()
	ticker := time.NewTicker(l.ttl / 3)
	defer ticker.Stop()
	deadline := time.NewTimer(l.remaining(g))
	defer deadline.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-deadline.C:
			if remaining := l.remaining(g); remaining > 0 {
				deadline.Reset(remaining)
				continue
			}
			l.fence()
			return
		case <-wake:
			if !g.checkLease(ctx, l) {
				return
			}
		case <-ticker.C:
			until := g.Now().Add(l.ttl)
			renew, stop := context.WithTimeout(ctx, min(l.ttl/3, controlTimeout))
			row, err := modelstream.Renew(renew, g.Streams, l.row, l.ttl)
			stop()
			if ctx.Err() != nil {
				return
			}
			if err != nil || !l.valid(g) {
				l.fence()
				return
			}
			if row.Cancel.ID != "" {
				l.cancel()
				return
			}
			l.until.Store(&until)
			deadline.Reset(l.remaining(g))
		}
	}
}

func (c *streamCall) err() error {
	if c.lease != nil && !c.lease.valid(c.g) {
		return context.Canceled
	}
	return c.ctx.Err()
}

// 租约可能在权威检查期间失效。调用与交付都要在等待结束后再次检查。
func (c *streamCall) authorize(ctx context.Context, a Admission) error {
	if err := c.err(); err != nil {
		return err
	}
	if err := c.g.recheck(ctx, a); err != nil {
		return err
	}
	return c.err()
}

func (c *streamCall) startProvider(ctx context.Context, a Admission) error {
	if err := c.authorize(ctx, a); err != nil {
		return err
	}
	c.started = true
	return nil
}

func (c *streamCall) close() {
	defer c.cleanup()
	if !c.done {
		var evidence modelstream.Evidence
		if !c.started {
			evidence = modelstream.NotStarted
		}
		_ = c.complete(evidence, nil)
	}
}

// complete 以租约代次提交终态和已知用量。只有该提交成功，结果才可回给调用方。
func (c *streamCall) complete(evidence modelstream.Evidence, entry *usage.Entry) error {
	c.done = true
	if c.lease == nil {
		return nil
	}
	if c.stopWatch != nil {
		c.stopWatch()
	}
	if !c.lease.valid(c.g) {
		c.lease.fence()
		return context.Canceled
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.ctx), controlTimeout)
	defer cancel()
	row, err := modelstream.Finish(ctx, c.g.Streams, c.lease.row, evidence, entry)
	if err != nil {
		c.lease.fence()
		if errors.Is(err, modelstream.ErrFenced) {
			return context.Canceled
		}
		return errors.Join(ErrStreamControl, err)
	}
	c.lease.ended.Store(true)
	if row.Status == modelstream.Unknown && (row.Cancel.ID != "" || c.ctx.Err() != nil) {
		metrics.StreamTerminationUnknown.WithLabelValues(string(c.kind)).Inc()
	}
	// 计量失败时保留回执给清扫方；返回错误会让调用者重复推理。
	_ = c.g.settleStream(ctx, row)
	if row.Cancel.ID != "" {
		c.lease.cancel()
	}
	return nil
}

func (g *Gateway) settleStream(ctx context.Context, row modelstream.Record) error {
	if row.Usage == nil {
		return nil
	}
	if g.Meter == nil || g.Meter.Store == nil {
		return ErrStreamControl
	}
	if err := g.Meter.RecordManaged(ctx, row.SessionID, *row.Usage); err != nil {
		return err
	}
	settled, err := modelstream.MarkSettled(ctx, g.Streams, row)
	if settled && err == nil {
		metrics.UsageCost.WithLabelValues(row.Usage.BusinessLine, string(row.Usage.Kind)).Add(float64(row.Usage.Cost))
	}
	return err
}

// ReapStreams 封代并结清到期调用，也重试已经收到回执、尚未写入用量账本的调用。
func (g *Gateway) ReapStreams(ctx context.Context) error {
	if g.Streams == nil {
		return nil
	}
	rows, result := g.Streams.Due(ctx, 100)
	// 先处理所有分片的到期租约，待结清回执所在的用量库可能暂时不可用。
	for _, row := range rows {
		if row.Status != modelstream.Active {
			continue
		}
		expired, err := modelstream.Expire(ctx, g.Streams, row, "janitor/"+g.ownerID(), g.id())
		if err == nil && expired {
			metrics.StreamTerminationUnknown.WithLabelValues(string(row.Kind)).Inc()
		}
		result = errors.Join(result, err)
	}
	for _, row := range rows {
		if row.Usage != nil {
			result = errors.Join(result, g.settleStream(ctx, row))
		}
	}
	if pruner, ok := g.Streams.(modelstream.Pruner); ok {
		now := g.Now()
		_, err := pruner.PruneSettled(ctx, now.Add(-time.Hour), now.Add(-7*24*time.Hour), 500)
		result = errors.Join(result, err)
	}
	return result
}

func (c *streamCall) receipt(a Admission, kind usage.Kind, ref string, input, cached, output uint64) *usage.Entry {
	return &usage.Entry{ID: "managed_" + c.g.id(), BusinessLine: a.Scope.BusinessLine, EndUser: a.Scope.EndUser,
		Kind: kind, TargetID: a.TargetID, Model: ref, InputTokens: input, CachedInputTokens: cached, OutputTokens: output,
		Cost: c.g.Meter.Prices.ModelCost(ref, input, cached, output), At: c.g.Now()}
}
