package runtime

import (
	"context"
	"errors"
	"math"

	"yanshi/internal/live"
	"yanshi/internal/model"
)

var errGenerationExhausted = errors.New("generation sequence exhausted")

func (w *Worker) nextGeneration() (live.Delta, error) {
	if w.generationSeq == math.MaxUint32 {
		return live.Delta{}, errGenerationExhausted
	}
	w.generationSeq++
	return live.Delta{SessionID: w.st.SessionID, RunID: w.runID, StreamID: w.runID, Attempt: w.attempt,
		AfterSeq: w.st.Seq, Generation: uint64(w.attempt)<<32 | uint64(w.generationSeq)}, nil
}

func (w *Worker) cancelGeneration(d live.Delta, reason string) {
	d = d.Cancel(reason)
	w.cfg.Live.Publish(d)
	// 模型 API 只给出本地取消。即使随后有普通 done，也没有提供商终止证据。
	w.cfg.ModelGateway.Cancel(d.StreamID, d.Generation)
	w.cfg.Logger.Debug("model stream cancelled", "run", d.RunID, "generation", d.Generation, "cancel_id", d.CancelID, "reason", reason)
}

// watchGeneration 在取消时封闭写口，并在返回 Step 前收齐取消回调。
func watchGeneration(ctx context.Context, onCancel func()) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		onCancel()
	})
	return func() {
		if !stop() {
			<-done
		} else if ctx.Err() != nil {
			onCancel()
		}
	}
}

type summaryProvider func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error)

func (f summaryProvider) Generate(ctx context.Context, r *model.Request, delta func(model.Delta)) (*model.Response, error) {
	return f(ctx, r, delta)
}
