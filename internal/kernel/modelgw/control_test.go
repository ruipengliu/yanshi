package modelgw_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func managedAdmission() modelgw.Admission {
	return modelgw.Admission{
		Scope:         usage.Scope{SessionID: "session", BusinessLine: "biz", EndUser: "user"},
		AllowedModels: []string{"p/m"},
		Stream:        modelgw.Stream{Key: "run", SessionID: "session", ExecID: "exec", Epoch: 1, Generation: 1},
	}
}

func TestReapFencesLiveButStalledOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	clk := clock.NewFake(time.Now())
	store := modelstream.NewMem(clk)
	used := usage.NewMem()
	started, resume := make(chan struct{}), make(chan struct{})
	var resumed sync.Once
	defer resumed.Do(func() { close(resume) })
	old := &modelgw.Gateway{Clock: clk, Streams: store, Meter: &usage.Meter{Store: used},
		Model: generate(func(_ context.Context, _ *model.Request, delta func(model.Delta)) (*model.Response, error) {
			delta(model.Delta{Text: "最初"})
			close(started)
			<-resume
			delta(model.Delta{Text: "迟到"})
			return &model.Response{Usage: &v2.Usage{InputTokens: 10}}, nil
		})}
	sweeper := &modelgw.Gateway{Clock: clk, Streams: store, Meter: old.Meter}
	admission, req := managedAdmission(), &model.Request{Model: "p/m"}
	deltas := make(chan string, 2)
	done := make(chan error, 1)
	go func() {
		_, err := old.Generate(ctx, admission, req, func(d model.Delta) { deltas <- d.Text })
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	clk.Advance(time.Minute)
	if err := sweeper.ReapStreams(ctx); err != nil {
		t.Fatal(err)
	}
	final, err := store.Get(ctx, admission.Stream)
	if err != nil || final.Status != modelstream.Unknown || final.OwnerEpoch != 2 ||
		final.Evidence != "" || final.Cancel.Reason != "owner_expired" {
		t.Fatalf("崩溃结清 %+v，错误 %v", final, err)
	}
	resumed.Do(func() { close(resume) })
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("失去所有权的模型返回 %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if len(deltas) != 1 || <-deltas != "最初" {
		t.Fatal("旧 owner 转发了迟到增量")
	}
	if _, err := old.Generate(ctx, admission, req, nil); !errors.Is(err, model.ErrBusy) {
		t.Fatalf("原代次重新准入 %v", err)
	}
	rows, err := used.Report(ctx, usage.Query{BusinessLine: "biz", GroupBy: usage.ByModel, From: clk.Now().Add(-time.Hour), To: clk.Now().Add(time.Hour)})
	if err != nil || len(rows) != 0 {
		t.Fatalf("失去所有权后仍计量 %v，错误 %v", rows, err)
	}
}

type lostUsageReply struct{ usage.Store }

func (s lostUsageReply) Record(ctx context.Context, e *usage.Entry) error {
	if err := s.Store.Record(ctx, e); err != nil {
		return err
	}
	return errors.New("lost usage acknowledgement")
}

func TestReapRetriesTerminalUsageWithoutRebilling(t *testing.T) {
	clk := clock.NewFake(time.Now())
	store := modelstream.NewMem(clk)
	used := usage.NewMem()
	owner := &modelgw.Gateway{Clock: clk, Streams: store, Meter: &usage.Meter{Store: lostUsageReply{used}},
		Model: generate(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
			return &model.Response{Usage: &v2.Usage{InputTokens: 7}}, nil
		})}
	a := managedAdmission()
	if _, err := owner.Generate(t.Context(), a, &model.Request{Model: "p/m"}, nil); err != nil {
		t.Fatal(err)
	}
	row, err := store.Get(t.Context(), a.Stream)
	if err != nil || row.Status != modelstream.Ended || row.Usage == nil {
		t.Fatalf("用量回执未保留 %+v，错误 %v", row, err)
	}
	sweeper := &modelgw.Gateway{Clock: clk, Streams: store, Meter: &usage.Meter{Store: used}}
	for range 2 {
		if err := sweeper.ReapStreams(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := used.Report(t.Context(), usage.Query{BusinessLine: "biz", GroupBy: usage.ByModel, From: clk.Now().Add(-time.Hour), To: clk.Now().Add(time.Hour)})
	if err != nil || len(rows) != 1 || rows[0].Calls != 1 || rows[0].InputTokens != 7 {
		t.Fatalf("账本 %v，错误 %v", rows, err)
	}
	row, err = store.Get(t.Context(), a.Stream)
	if err != nil || row.Usage != nil {
		t.Fatalf("回执未确认 %+v，错误 %v", row, err)
	}
}

type deleteOnAdmission struct {
	modelstream.Store
	mark func(context.Context)
}

func (s deleteOnAdmission) Update(ctx context.Context, key modelstream.Key, change modelstream.Change) (modelstream.Record, error) {
	row, err := s.Store.Update(ctx, key, change)
	if err == nil && row.Status == modelstream.Active {
		s.mark(ctx)
	}
	return row, err
}

func TestManagedAdmissionRechecksDeletion(t *testing.T) {
	clk := clock.NewFake(time.Now())
	s := modelstream.NewMem(clk)
	d := lifecycle.NewMemDeletions()
	a := managedAdmission()
	g := &modelgw.Gateway{Clock: clk, Deletions: d, Streams: deleteOnAdmission{s, func(ctx context.Context) {
		if _, err := d.Mark(ctx, &lifecycle.Tombstone{SessionID: a.Stream.SessionID, RequestedAt: clk.Now()}); err != nil {
			t.Error(err)
		}
	}}, Model: generate(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
		t.Error("已删除调用到达提供商")
		return nil, nil
	})}
	if _, err := g.Generate(t.Context(), a, &model.Request{Model: "p/m"}, nil); !errors.Is(err, modelgw.ErrDeleted) {
		t.Fatalf("删除后准入返回 %v", err)
	}
	if has, err := s.HasSession(t.Context(), a.Stream.SessionID); err != nil || has {
		t.Fatalf("删除后有残留 %v，错误 %v", has, err)
	}
}
