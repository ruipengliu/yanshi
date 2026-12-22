package modelgw_test

import (
	"context"
	"errors"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/auth"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/model/operation"
	"yanshi/internal/moderation"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/usage"
)

func TestNamedOperationRejectsModifiedTemplate(t *testing.T) {
	f := newOperationFixture(t)
	if err := f.run(t.Context(), f.principal(t, "", time.Minute), func(_ context.Context, a operation.Admitter) {
		h, err := a.Begin(a.Selection())
		if err != nil {
			t.Fatal(err)
		}
		resp, err := h.Generate(&model.Request{Model: a.Selection().Model, System: "模板\n未授权的修复"})
		if !errors.Is(err, operation.ErrDenied) || resp != nil || f.calls != 0 {
			t.Fatalf("篡改模板返回 %v, %v，模型调用 %d 次", resp, err, f.calls)
		}
		if _, err := h.Generate(&model.Request{Model: a.Selection().Model, System: "模板"}); err != nil {
			t.Fatal(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
}

func TestNamedOperationKeepsSlotsUntilProviderExits(t *testing.T) {
	f := newOperationFixture(t)
	f.issuer.TTL = 300 * time.Millisecond
	expired, stop := make(chan struct{}), make(chan struct{})
	defer close(stop)
	g := f.issuer.Gateway
	g.Model = generate(func(ctx context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
		<-ctx.Done()
		close(expired)
		<-stop
		return &model.Response{Content: model.TextBlocks("private"), Usage: &v1.Usage{InputTokens: 1}}, ctx.Err()
	})
	p := auth.WithPrincipal(t.Context(), f.principal(t, "", time.Minute))
	done := make(chan error, 1)
	go func() {
		_, err := f.issuer.Run(p, f.req, func(_ context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
			h, err := a.Begin(a.Selection())
			if err != nil {
				return nil, err
			}
			resp, err := h.Generate(&model.Request{Model: a.Selection().Model})
			if resp == nil || resp.Text != "" || resp.Usage.GetInputTokens() != 1 {
				t.Errorf("到期结果 %v", resp)
			}
			return nil, err
		})
		done <- err
	}()
	select {
	case <-expired:
	case <-time.After(2 * time.Second):
		t.Fatal("生成未进入取消路径")
	}
	keys := []string{"total", "business_line:biz", "name:biz:brief"}
	for _, key := range keys {
		release, err := g.Slots.Acquire(t.Context(), key, 1, 30*time.Millisecond)
		if release != nil {
			release()
		}
		if !errors.Is(err, model.ErrBusy) {
			t.Fatalf("仍在生成时释放了 %s：%v", key, err)
		}
	}
	stop <- struct{}{}
	if err := <-done; err != context.DeadlineExceeded {
		t.Fatalf("过期结果 %v", err)
	}
	for _, key := range keys {
		release, err := g.Slots.Acquire(t.Context(), key, 1, 0)
		if err != nil {
			t.Fatalf("生成退出后仍占用 %s：%v", key, err)
		}
		release()
	}
}

type blockedAnonymizationStore struct {
	usage.Store
	entered chan context.Context
	unblock chan struct{}
	writes  int
}

func (s *blockedAnonymizationStore) Record(ctx context.Context, entry *usage.Entry) error {
	s.writes++
	if err := s.Store.Record(ctx, entry); err != nil {
		return err
	}
	return errors.New("计量写入已落盘，回执丢失")
}

func (s *blockedAnonymizationStore) AnonymizeEntry(ctx context.Context, endUser, id string) error {
	s.entered <- ctx
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.unblock:
		return s.Store.AnonymizeEntry(ctx, endUser, id)
	}
}

func TestNamedOperationDeadlineReleasesSlotsDuringUsageAnonymization(t *testing.T) {
	f := newOperationFixture(t)
	f.issuer.TTL = 400 * time.Millisecond
	g := f.issuer.Gateway
	store := &blockedAnonymizationStore{Store: f.store, entered: make(chan context.Context, 1), unblock: make(chan struct{}, 1)}
	defer close(store.unblock)
	g.Meter.Store = store
	g.Meter.Prices = &usage.PriceList{Models: map[string]usage.Price{"p/brief": {Input: 2}}}
	g.Model = generate(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
		f.calls++
		return &model.Response{Content: model.TextBlocks("模型正文"), Usage: &v1.Usage{InputTokens: 1}}, nil
	})
	p := f.principal(t, "", time.Minute)
	result := make(chan error, 1)
	started := make(chan context.Context, 1)
	go func() {
		_, err := f.issuer.Run(auth.WithPrincipal(t.Context(), p), f.req, func(ctx context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
			h, err := a.Begin(a.Selection())
			if err != nil {
				return nil, err
			}
			started <- ctx
			resp, err := h.Generate(&model.Request{Model: a.Selection().Model})
			if resp == nil || resp.Text != "" || resp.Usage.GetInputTokens() != 1 {
				t.Errorf("到期响应交付了正文或丢失了用量：%v", resp)
			}
			return nil, err
		})
		result <- err
	}()
	select {
	case ctx := <-store.entered:
		callCtx := <-started
		<-callCtx.Done()
		// 匿名化不随调用到期而取消（与基线一致，避免已落盘的个人标识残留）；名额释放不依赖它结束。
		if err := ctx.Err(); err != nil {
			t.Fatalf("匿名化随调用到期被取消：%v", err)
		}
	case err := <-result:
		t.Fatalf("调用在进入匿名化前结束：%v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("未进入匿名化")
	}
	for _, key := range []string{"total", "business_line:biz", "name:biz:brief"} {
		release, err := g.Slots.Acquire(t.Context(), key, 1, time.Second)
		if err != nil {
			t.Fatalf("匿名化等待时名额 %s 未释放：%v", key, err)
		}
		release()
	}
	store.unblock <- struct{}{}
	if err := <-result; err != context.DeadlineExceeded {
		t.Fatalf("调用到期返回 %v", err)
	}
	rows, err := f.store.Report(t.Context(), usage.Query{BusinessLine: "biz", GroupBy: usage.ByEndUser,
		From: f.clock.Now().Add(-time.Minute), To: f.clock.Now().Add(time.Minute)})
	if err != nil || store.writes != 1 || f.calls != 1 || len(rows) != 1 || rows[0].Key != usage.Anonymous || rows[0].Calls != 1 || rows[0].Cost != 2 {
		t.Fatalf("匿名计量应仅落账一次：%v, %v，模型调用 %d 次，写入 %d 次", rows, err, f.calls, store.writes)
	}
}

type meteringDeadlineStore struct {
	usage.Store
	deadline time.Time
}

func (s *meteringDeadlineStore) Record(ctx context.Context, entry *usage.Entry) error {
	s.deadline, _ = ctx.Deadline()
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.Store.Record(ctx, entry)
}

func TestNamedOperationMetersAfterIdentityExpires(t *testing.T) {
	f := newOperationFixture(t)
	store := &meteringDeadlineStore{Store: f.store}
	g := f.issuer.Gateway
	g.Meter.Store = store
	var expiry time.Time
	g.Model = generate(func(ctx context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
		expiry, _ = ctx.Deadline()
		<-ctx.Done()
		return &model.Response{Content: model.TextBlocks("private"), Usage: &v1.Usage{InputTokens: 3}}, ctx.Err()
	})
	ctx := auth.WithPrincipal(t.Context(), f.principal(t, "", time.Second))
	out, err := f.issuer.Run(ctx, f.req, func(_ context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
		h, err := a.Begin(a.Selection())
		if err != nil {
			return nil, err
		}
		resp, err := h.Generate(&model.Request{Model: a.Selection().Model})
		if resp == nil || resp.Text != "" || resp.Usage.GetInputTokens() != 3 {
			t.Fatalf("身份到期结果 %v", resp)
		}
		return &oneshotapi.Result{Usage: resp.Usage}, err
	})
	if err != operation.ErrIdentityExpired || out == nil || out.Output != nil || !store.deadline.After(expiry) ||
		store.deadline.After(time.Now().Add(10*time.Second)) {
		t.Fatalf("身份到期 %v, %v，生成截止 %v，计量截止 %v", out, err, expiry, store.deadline)
	}
	rows, err := f.store.Report(ctx, usage.Query{BusinessLine: "biz", EndUser: "u", GroupBy: usage.ByModel,
		From: f.clock.Now().Add(-time.Minute), To: f.clock.Now().Add(time.Minute)})
	if err != nil || len(rows) != 1 || rows[0].Key != "p/brief" || rows[0].InputTokens != 3 {
		t.Fatalf("到期用量 %v, %v", rows, err)
	}
}

func TestNamedOperationMetricsReportFinalOutcomeOnce(t *testing.T) {
	const version = "1"
	labels := [][3]string{{"", "", "not_found"}, {"brief", version, "invalid"}, {"brief", version, "rejected"}, {"brief", version, "error"},
		{"brief", version, "ok"}, {"unknown-metric-name", version, "not_found"}}
	read := func(label [3]string) float64 {
		t.Helper()
		m := &dto.Metric{}
		if err := metrics.OneshotCalls.WithLabelValues(label[:]...).Write(m); err != nil {
			t.Fatal(err)
		}
		return m.GetCounter().GetValue()
	}
	for j, label := range labels[:4] {
		f := newOperationFixture(t)
		f.issuer.Gateway.Moderator = moderation.Mock{Terms: []string{"blocked"}}
		called := false
		process := func(_ context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
			called = true
			_, err := a.Begin(a.Selection())
			return nil, err
		}
		switch j {
		case 0:
			f.req.Name = "unknown-metric-name"
		case 1:
			f.req.Input = ""
		case 2:
			f.req.Input = "blocked"
		}
		counts := make([]float64, len(labels))
		for i := range labels {
			counts[i] = read(labels[i])
		}
		ctx := auth.WithPrincipal(t.Context(), f.principal(t, "", time.Minute))
		_, err := f.issuer.Run(ctx, f.req, process)
		if err == nil || called != (j >= 2) {
			t.Fatalf("%v 返回 %v，调用处理器 %v", label, err, called)
		}
		for i, target := range labels {
			want := counts[i]
			if i == j {
				want++
			}
			if got := read(target); got != want {
				t.Fatalf("%v 的 %v 指标 = %v，预期 %v", label, target, got, want)
			}
		}
	}
}
