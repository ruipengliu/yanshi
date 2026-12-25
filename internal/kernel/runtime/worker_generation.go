package runtime

import (
	"context"
	"errors"
	"math"

	"github.com/ruipengliu/yanshi/internal/kernel/live"
)

var errGenerationExhausted = errors.New("generation sequence exhausted")

func (w *Worker) nextGeneration() (live.Delta, error) {
	if w.generationSeq == math.MaxUint32 || w.execEpoch > math.MaxUint32 {
		return live.Delta{}, errGenerationExhausted
	}
	w.generationSeq++
	return live.Delta{
		SessionID:  w.st.SessionID,
		RunID:      w.execID,
		StreamID:   w.execID,
		Attempt:    uint32(w.execEpoch),
		AfterSeq:   w.st.Seq,
		Generation: w.execEpoch<<32 | uint64(w.generationSeq),
	}, nil
}

func (w *Worker) cancelGeneration(d live.Delta, reason string) {
	d = d.Cancel(reason)
	w.cfg.Live.Publish(d)
	w.cfg.ModelGateway.Cancel(d.StreamID, d.Generation)
	w.cfg.Logger.Debug("model stream cancelled", "exec", d.RunID, "generation", d.Generation, "cancel_id", d.CancelID, "reason", reason)
}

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
