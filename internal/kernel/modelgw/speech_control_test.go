package modelgw_test

import (
	"context"
	"errors"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type controlSpeech struct {
	recognize func(context.Context) (string, time.Duration, error)
}

func (p controlSpeech) Recognize(ctx context.Context, _ []byte) (string, time.Duration, error) {
	return p.recognize(ctx)
}

func (controlSpeech) Synthesize(context.Context, string) ([]byte, int, error) {
	return []byte{1, 2}, 24000, nil
}

func TestManagedCallsWithoutUsageStore(t *testing.T) {
	clk := clock.NewFake(time.Now())
	store := modelstream.NewMem(clk)
	g := &modelgw.Gateway{Clock: clk, Streams: store, Meter: &usage.Meter{}, ASRModel: "p/m", TTSModel: "p/m", Moderator: moderation.Mock{},
		Model: generate(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
			return &model.Response{Usage: &v2.Usage{InputTokens: 5}}, nil
		}),
		Speech: controlSpeech{recognize: func(context.Context) (string, time.Duration, error) {
			return "转写", time.Second, nil
		}},
	}
	a := managedAdmission()
	for i, tc := range []struct {
		kind modelstream.Kind
		call func() error
	}{
		{modelstream.Model, func() error {
			_, err := g.Generate(t.Context(), a, &model.Request{Model: "p/m"}, nil)
			return err
		}},
		{modelstream.Speech, func() error {
			_, err := g.Transcribe(t.Context(), a, []byte{1})
			return err
		}},
		{modelstream.Speech, func() error {
			_, _, err := g.Synthesize(t.Context(), a, "播报")
			return err
		}},
	} {
		a.Stream.Generation = uint64(i) + 1
		if err := tc.call(); err != nil {
			t.Fatal(err)
		}
		row, err := store.Get(t.Context(), a.Stream)
		if err != nil || row.Kind != tc.kind || row.Status != modelstream.Ended || row.Evidence != modelstream.ProviderCompleted || row.Usage != nil {
			t.Fatalf("正常结束的终态 %+v，错误 %v", row, err)
		}
	}
	if rows, err := store.Due(t.Context(), 1); err != nil || len(rows) != 0 {
		t.Fatalf("未装配用量账本时出现待结清回执 %+v，错误 %v", rows, err)
	}
}

func TestSpeechUnknownTerminationUsesSpeechMetric(t *testing.T) {
	clk := clock.NewFake(time.Now())
	store := modelstream.NewMem(clk)
	started, done := make(chan struct{}), make(chan error, 1)
	g := &modelgw.Gateway{Clock: clk, Streams: store, ASRModel: "p/m",
		Speech: controlSpeech{recognize: func(ctx context.Context) (string, time.Duration, error) {
			close(started)
			<-ctx.Done()
			return "", 0, ctx.Err()
		}},
	}
	counter := func(kind modelstream.Kind) float64 {
		var metric dto.Metric
		if err := metrics.StreamTerminationUnknown.WithLabelValues(string(kind)).Write(&metric); err != nil {
			t.Fatal(err)
		}
		return metric.GetCounter().GetValue()
	}
	a := managedAdmission()
	modelBefore, speechBefore := counter(modelstream.Model), counter(modelstream.Speech)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go func() {
		_, err := g.Transcribe(ctx, a, []byte{1})
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := g.CancelScoped(ctx, a.Stream); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("取消识别返回 %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	row, err := store.Get(ctx, a.Stream)
	if err != nil || row.Kind != modelstream.Speech || row.Status != modelstream.Unknown || row.Cancel.ID == "" {
		t.Fatalf("取消后未知终态 %+v，错误 %v", row, err)
	}
	if modelAfter, speechAfter := counter(modelstream.Model), counter(modelstream.Speech); modelAfter != modelBefore || speechAfter != speechBefore+1 {
		t.Fatalf("取消识别的计数 model %v → %v，speech %v → %v", modelBefore, modelAfter, speechBefore, speechAfter)
	}
}
