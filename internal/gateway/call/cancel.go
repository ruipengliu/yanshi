package call

import (
	"fmt"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

const remoteCancelWait = 5 * time.Second

type remoteCancel struct {
	id    string
	sent  time.Time
	timer *time.Timer
}

// sealLocked 关闭目标代次。持有 outputMu 和 mu，以同一顺序裁决音频写出、迟到打断和审核结果。
func (c *Call) sealLocked(generation uint64, id, reason string) *v2.StreamCancelled {
	r := c.resp
	if r == nil || r.generation == 0 || r.cancelled || generation != 0 && generation != r.generation {
		return nil
	}
	r.cancelled = true
	if id == "" {
		id = fmt.Sprintf("%s/%d", c.meterID, r.generation)
	}
	c.sealEvidenceLocked(r, reason, id)
	return &v2.StreamCancelled{StreamId: c.meterID, Generation: r.generation, CancelId: id, Reason: reason}
}

func (c *Call) writeCancellation(cancelled *v2.StreamCancelled, started time.Time) error {
	if cancelled == nil {
		return nil
	}
	metrics.StreamCancelGateway.WithLabelValues("call").Observe(metrics.Since(started))
	var err error
	if c.outCancel != nil {
		cancelledCopy := cancelled
		err = c.enqueueOutLocked(func() error { return c.outCancel(cancelledCopy) })
	} else if c.sentGeneration == cancelled.GetGeneration() {
		err = c.sendLocked(&v2.CallEvent{Kind: &v2.CallEvent_Speech{Speech: &v2.CallSpeech{}}})
	}
	if c.sentGeneration == cancelled.GetGeneration() {
		c.sentGeneration = 0
	}
	c.m.log().Debug("call stream cancelled", "stream", c.meterID, "generation", cancelled.GetGeneration(),
		"cancel_id", cancelled.GetCancelId(), "reason", cancelled.GetReason())
	return err
}

func (c *Call) cancelOutput(generation uint64, id, reason string, requestRemote bool, started time.Time, target *response) bool {
	c.outputMu.Lock()
	c.mu.Lock()
	if c.ended || target != nil && target != c.resp {
		c.mu.Unlock()
		c.outputMu.Unlock()
		return false
	}
	r := c.resp
	cancelled := c.sealLocked(generation, id, reason)
	if (reason == "speech_started" || reason == "interrupted") && (cancelled != nil || generation == 0) {
		// 宿主清队时也可能丢掉已结束生成的旧轮次。
		for _, previous := range c.evidence {
			if previous != r && previous.done {
				c.sealEvidenceLocked(previous, reason, "")
			}
		}
	}
	pending := requestRemote && generation == 0 && r != nil && r.id == "" && !r.cancelled
	if pending {
		r.cancelled = true
	}
	tool := &c.toolGeneration
	pendingTool := requestRemote && tool.generation != 0 && !tool.cancelled &&
		(generation == 0 || generation == tool.generation)
	if pendingTool {
		tool.cancelled = true
	}
	c.mu.Unlock()
	outErr := c.writeCancellation(cancelled, started)
	var remoteErr error
	if requestRemote && (pending || pendingTool || cancelled != nil && !r.done) {
		if cancelled != nil && !r.done {
			p := &remoteCancel{id: cancelled.GetCancelId(), sent: time.Now()}
			c.remoteCancels[r.id] = p
			p.timer = time.AfterFunc(remoteCancelWait, func() {
				c.outputMu.Lock()
				defer c.outputMu.Unlock()
				c.finishRemote(r.id, p, false)
			})
		} else {
			// 缺少回复 ID 时无法关联远端事件。
			metrics.StreamTerminationUnknown.WithLabelValues("call").Inc()
		}
		remoteErr = c.rt.CancelResponse()
	}
	c.outputMu.Unlock()
	if outErr != nil {
		c.End(service.CallEndDisconnected)
	} else if remoteErr != nil && reason != "moderation" {
		c.End(service.CallEndProvider)
	}
	return cancelled != nil
}

// 清掉首帧前已取消的 Say，避免下一轮回复认领它的停止态。
func (c *Call) clearCancelledSay() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r := c.resp; r != nil && r.id == "" && r.cancelled {
		c.resp = nil
	}
}

func (c *Call) remoteTerminated(responseID string) {
	c.outputMu.Lock()
	defer c.outputMu.Unlock()
	c.clearCancelledSay()
	if p := c.remoteCancels[responseID]; p != nil {
		c.finishRemote(responseID, p, true)
	}
}

// 只有适配器发出的带回复 ID 的取消证据才能结算远端耗时。
func (c *Call) finishRemote(responseID string, p *remoteCancel, proved bool) {
	if c.remoteCancels[responseID] != p {
		return
	}
	delete(c.remoteCancels, responseID)
	p.timer.Stop()
	if proved {
		metrics.StreamCancelRemote.WithLabelValues("call").Observe(metrics.Since(p.sent))
	} else {
		metrics.StreamTerminationUnknown.WithLabelValues("call").Inc()
	}
	c.m.log().Debug("call remote cancellation settled", "stream", c.meterID, "cancel_id", p.id, "proved", proved)
}
