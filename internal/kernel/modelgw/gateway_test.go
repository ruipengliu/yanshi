package modelgw_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type generate func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error)

func (f generate) Generate(ctx context.Context, r *model.Request, delta func(model.Delta)) (*model.Response, error) {
	return f(ctx, r, delta)
}

func TestGenerateDoesNotRetryAfterDelta(t *testing.T) {
	calls, deltas := 0, 0
	g := &modelgw.Gateway{Model: &model.Guard{
		Limits: model.Limits{Retries: 2, Backoff: time.Nanosecond},
		Provider: generate(func(_ context.Context, _ *model.Request, delta func(model.Delta)) (*model.Response, error) {
			calls++
			delta(model.Delta{Text: "增量"})
			return nil, io.ErrUnexpectedEOF
		}),
	}}
	_, err := g.Generate(t.Context(), modelgw.Admission{AllowedModels: []string{"p/m"}}, &model.Request{Model: "p/m"}, func(model.Delta) { deltas++ })
	if !errors.Is(err, io.ErrUnexpectedEOF) || calls != 1 || deltas != 1 {
		t.Fatalf("调用 %d 次，增量 %d 段，错误 %v", calls, deltas, err)
	}
}

func TestLocalRunAdmissionAndMetering(t *testing.T) {
	now := time.Now()
	clk := clock.NewFake(now)
	used := usage.NewMem()
	calls := 0
	g := &modelgw.Gateway{
		Clock: clk,
		Meter: &usage.Meter{Store: used, Prices: &usage.PriceList{}},
		Model: generate(func(_ context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
			calls++
			return &model.Response{Usage: &v2.Usage{InputTokens: uint64(calls)}}, nil
		}),
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	deadline := now.Add(time.Minute)
	a := modelgw.Admission{Scope: usage.Scope{BusinessLine: "biz", SessionID: "s", EndUser: "u"},
		AllowedModels: []string{"p/m"}, Stream: modelgw.Stream{Key: "run", SessionID: "s", Epoch: 1}}
	run, provider := g.BindCompaction(ctx, a, func() bool { return clk.Now().Before(deadline) }, ids.Sequential("usage"))
	req := &model.Request{Model: "p/other"}
	if _, err := provider.Generate(t.Context(), req, nil); !errors.Is(err, modelgw.ErrDenied) {
		t.Fatalf("越权模型返回 %v", err)
	}
	req.Model = "p/m"
	if _, err := g.Generate(t.Context(), modelgw.Admission{}, req, nil); !errors.Is(err, modelgw.ErrDenied) {
		t.Fatalf("空白名单返回 %v", err)
	}
	for range 2 {
		if _, err := provider.Generate(t.Context(), req, nil); err != nil {
			t.Fatal(err)
		}
	}
	clk.Advance(time.Minute)
	if _, err := provider.Generate(t.Context(), req, nil); !errors.Is(err, modelgw.ErrExpired) {
		t.Fatalf("过期租约返回 %v", err)
	}
	cancel()
	run.Finish(t.Context(), true)
	run.Finish(t.Context(), true)
	if _, err := provider.Generate(t.Context(), req, nil); !errors.Is(err, modelgw.ErrExpired) {
		t.Fatalf("已关闭句柄返回 %v", err)
	}
	rows, err := used.Report(t.Context(), usage.Query{BusinessLine: "biz", GroupBy: usage.ByModel, From: now.Add(-time.Hour), To: now.Add(time.Hour)})
	if err != nil || calls != 2 || len(rows) != 1 || rows[0].Calls != 1 || rows[0].InputTokens != 2 {
		t.Fatalf("两次压缩尝试只计最终摘要：调用 %d 次，用量 %v，错误 %v", calls, rows, err)
	}
}

func TestCancelTargetsGeneration(t *testing.T) {
	unknown := func() float64 {
		t.Helper()
		m := &dto.Metric{}
		if err := metrics.StreamTerminationUnknown.WithLabelValues("model").Write(m); err != nil {
			t.Fatal(err)
		}
		return m.GetCounter().GetValue()
	}
	initial := unknown()
	started := make(chan struct{})
	g := &modelgw.Gateway{Model: generate(func(ctx context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	errs := make(chan error, 1)
	a := modelgw.Admission{AllowedModels: []string{"p/m"}, Stream: modelgw.Stream{Key: "run", SessionID: "s", Epoch: 1, Generation: 3}}
	go func() {
		_, err := g.Generate(ctx, a, &model.Request{Model: "p/m"}, nil)
		errs <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if g.Cancel("run", 2) || !g.Cancel("run", 3) {
		t.Fatal("取消代次不匹配")
	}
	if err := <-errs; !errors.Is(err, context.Canceled) {
		t.Fatalf("取消返回 %v", err)
	}
	if g.Cancel("run", 3) {
		t.Fatal("调用结束后仍登记了取消句柄")
	}
	if got := unknown(); got != initial+1 {
		t.Fatalf("模型远端终止未知计数 = %v，预期 %v", got, initial+1)
	}
}
