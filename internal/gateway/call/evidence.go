package call

import (
	"context"
	"errors"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	defaultEvidenceWindow = 300 * time.Millisecond
	defaultPlaybackGrace  = time.Second
	maxEvidenceWindows    = 64
	maxEvidenceChunks     = 1024
	maxEvidenceGaps       = 128
	maxResponseTextBytes  = 64 << 10
)

// playbackWindow 持有代次内累积证据。分片边界只用于交叉检查缺口，保留最近的有界区间。
type playbackWindow struct {
	sent, ackSeq     uint64
	chunkEnds        []uint64
	received, played *uint64
	missing          []*v2.StreamSequenceRange
	firstSent        time.Time
	deadline         time.Time
	reason, cancelID string
	ready, stopSeen  bool
	settling         bool
}

func (w *playbackWindow) sentAudio(a *v2.CallOutputAudio) {
	w.sent = a.GetEndSample()
	if len(w.chunkEnds) < maxEvidenceChunks {
		w.chunkEnds = append(w.chunkEnds, w.sent)
		return
	}
	w.chunkEnds[(a.GetChunkSeq()-1)%maxEvidenceChunks] = w.sent
}

func (w *playbackWindow) chunkStart(seq, sentChunks uint64) (uint64, bool) {
	if seq == 1 {
		return 0, true
	}
	before := seq - 1
	if before > sentChunks || sentChunks-before >= maxEvidenceChunks {
		return 0, false
	}
	return w.chunkEnds[(before-1)%maxEvidenceChunks], true
}

func (w *playbackWindow) accept(ack *v2.PlaybackAck, features *v2.StreamFeatures, sentChunks uint64) bool {
	if ack.GetAckSeq() <= w.ackSeq || len(ack.GetMissingChunks()) > maxEvidenceGaps {
		return false
	}
	received, played := w.received, w.played
	if newReceived := ack.ReceivedThrough; newReceived != nil {
		if !features.GetReceivedAck() || *newReceived > w.sent || *newReceived < value(received) {
			return false
		}
		received = newReceived
	}
	if newPlayed := ack.PlayedThrough; newPlayed != nil {
		if !features.GetRenderedSampleAck() || *newPlayed > w.sent || *newPlayed < value(played) {
			return false
		}
		// 仅协商播放回报时，消费声明也证明了对应连续前缀已到达。
		if !features.GetReceivedAck() {
			received = newPlayed
		}
		if received == nil || *newPlayed > *received {
			return false
		}
		played = newPlayed
	}
	var last uint64
	for _, gap := range ack.GetMissingChunks() {
		lo, hi := gap.GetFromSeq(), gap.GetThroughSeq()
		start, known := w.chunkStart(lo, sentChunks)
		if lo <= last || hi < lo || hi > sentChunks || !known || start < value(received) {
			return false
		}
		last = hi
	}
	w.ackSeq = ack.GetAckSeq()
	w.received, w.played = cloneWatermark(received), cloneWatermark(played)
	w.missing = nil
	for _, gap := range ack.GetMissingChunks() {
		w.missing = append(w.missing, proto.CloneOf(gap))
	}
	return true
}

func value(p *uint64) uint64 {
	if p == nil {
		return 0
	}
	return *p
}

func cloneWatermark(p *uint64) *uint64 {
	if p == nil {
		return nil
	}
	return proto.Uint64(*p)
}

// PlaybackAck 只接受本通话所绑定的认证设备上报，累计进展不阻塞连接读循环。
func (c *Call) PlaybackAck(terminalID string, ack *v2.PlaybackAck) bool {
	if c.features.GetVersion() == 0 || terminalID != c.terminalID || ack.GetStreamId() != c.meterID {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.evidence {
		if r.generation != ack.GetGeneration() {
			continue
		}
		w := &r.playback
		if w.ready || w.settling || !w.deadline.IsZero() && !c.now().Before(w.deadline) ||
			!w.accept(ack, c.features, r.sentChunks) {
			return false
		}
		matchedStop := w.cancelID != "" && ack.GetCancelId() == w.cancelID
		if matchedStop && !w.stopSeen && ack.StopElapsedUs != nil {
			w.stopSeen = true
			metrics.StreamCancelDevice.WithLabelValues("call").Observe(float64(ack.GetStopElapsedUs()) / 1e6)
		}
		if ack.GetFinal() && !w.deadline.IsZero() && w.played != nil &&
			w.coversSent(r.sentChunks) && (matchedStop || w.cancelID == "" && r.done && value(w.played) == value(w.received)) {
			w.ready = true
			c.wakeEvidence()
		}
		return true
	}
	return false
}

func (w *playbackWindow) coversSent(sentChunks uint64) bool {
	if len(w.missing) == 0 {
		return w.received != nil && *w.received == w.sent
	}
	start, known := w.chunkStart(w.missing[0].GetFromSeq(), sentChunks)
	return known && w.received != nil && *w.received == start
}

func (c *Call) now() time.Time {
	if c.m == nil || c.m.Service == nil {
		return (clock.Real{}).Now()
	}
	return c.m.Service.Store.Clock.Now()
}

func (m *Manager) evidenceWindow() time.Duration {
	if m.EvidenceWindow <= 0 {
		return defaultEvidenceWindow
	}
	return m.EvidenceWindow
}

func (m *Manager) playbackGrace() time.Duration {
	if m.PlaybackGrace <= 0 {
		return defaultPlaybackGrace
	}
	return m.PlaybackGrace
}

func (c *Call) wakeEvidence() {
	select {
	case c.evidenceWake <- struct{}{}:
	default:
	}
}

// sealEvidenceLocked 将生成结束和停播分开计时，打断可以终止仍在等待播放的轮次。
func (c *Call) sealEvidenceLocked(r *response, reason, cancelID string) {
	w := &r.playback
	now := c.now()
	if w.settling {
		return
	}
	if w.ready {
		if reason == "moderation" {
			// 播放证据已经齐备，正文仍需等待审核结果。
			w.reason = reason
		}
		return
	}
	switch {
	case w.deadline.IsZero():
		end := now
		if reason == "response_done" && w.sent != 0 {
			const maxSecs = uint64(math.MaxInt64 / time.Second)
			secs := r.samples / realtime.OutputSampleRate
			rem := r.samples % realtime.OutputSampleRate
			duration := time.Duration(maxSecs) * time.Second
			if secs < maxSecs && rem < realtime.OutputSampleRate {
				duration = time.Duration(secs)*time.Second + time.Duration(rem)*time.Second/realtime.OutputSampleRate
			}
			if estimated := w.firstSent.Add(duration).Add(c.m.playbackGrace()); estimated.After(end) {
				end = estimated
			}
		}
		w.deadline = end.Add(c.m.evidenceWindow())
	case w.reason == "response_done" && reason != "response_done":
		// 到期的窗口不能再接收 ACK，尚未提交的正文仍可因打断而省略。
		if now.Before(w.deadline) {
			w.deadline = now.Add(c.m.evidenceWindow())
		}
	case w.reason == reason && w.cancelID == "" && cancelID != "":
		// 审核可能先于取消帧封窗，保留其时点并补上停播关联。
	default:
		return
	}
	w.reason, w.cancelID = reason, cancelID
	c.wakeEvidence()
}

func (c *Call) finalEvidence(r *response) *v2.StreamEvidenceRecorded {
	w := &r.playback
	f := &v2.StreamEvidenceRecorded{StreamId: c.meterID, TerminalId: c.terminalID, Generation: r.generation,
		EvidenceVersion: 1, SampleRateHz: realtime.OutputSampleRate, EndReason: w.reason,
		GeneratedThrough: proto.Uint64(r.samples), SentThrough: proto.Uint64(w.sent), ReceivedThrough: w.received,
		PossiblyPlayedThrough: proto.Uint64(w.sent), MissingChunks: w.missing}
	if c.features.GetRenderedSampleAck() {
		f.PlaybackCapability = v2.PlaybackCapability_PLAYBACK_CAPABILITY_NEGOTIATED_NO_ACK
	}
	if w.played != nil {
		f.PlaybackCapability = v2.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED
		f.PlayedThrough = w.played
		if w.ready && len(w.missing) == 0 {
			f.PossiblyPlayedThrough = w.played
		}
	}
	return f
}

// writeEvidence 按代次提交。到期后立即拒收新 ACK，即使较早代次仍在等待审核或存储。
func (c *Call) writeEvidence() {
	defer close(c.evidenceDone)
	for {
		if c.modelOwnershipLost() {
			c.End(service.CallEndGatewayLost)
			return
		}
		c.mu.Lock()
		if len(c.evidence) == 0 && c.ended {
			c.mu.Unlock()
			return
		}
		var wait time.Duration
		if len(c.evidence) != 0 {
			r := c.evidence[0]
			w := &r.playback
			if !w.deadline.IsZero() {
				wait = w.deadline.Sub(c.now())
				if (w.ready || wait <= 0) && !r.reviewPending {
					w.settling = true
					f := c.finalEvidence(r)
					transcript := service.CallFinalTranscript{Completed: r.done, Reviewed: r.reviewed,
						PlaybackTimeElapsed: w.reason == "response_done" && w.sent != 0 && wait <= 0}
					c.mu.Unlock()
					if c.modelOwnershipLost() {
						c.End(service.CallEndGatewayLost)
						return
					}
					err := c.m.Service.RecordCallFinal(c.wctx, c.sid, f, transcript)
					if err != nil && !errors.Is(err, service.ErrConflict) && !errors.Is(err, service.ErrNotFound) &&
						!errors.Is(err, session.ErrInvalid) && c.wctx.Err() == nil && !c.modelOwnershipLost() {
						// 写入回包丢失时，重试复查已提交的最终证据。
						err = c.m.Service.RecordCallFinal(c.wctx, c.sid, f, transcript)
					}
					c.mu.Lock()
					c.evidence[0] = nil
					c.evidence = c.evidence[1:]
					if err != nil {
						c.evidenceFailed = true
					}
					c.mu.Unlock()
					if err != nil && !errors.Is(err, service.ErrConflict) && !errors.Is(err, service.ErrNotFound) {
						c.m.log().Warn("call evidence not recorded", "session", c.sid, "call", c.id, "err_code", tracing.ErrorCode(err))
						c.End(service.CallEndError)
					}
					continue
				}
			}
		}
		c.mu.Unlock()
		var tick <-chan time.Time
		var timer *time.Timer
		if wait > 0 {
			timer = time.NewTimer(wait)
			tick = timer.C
		}
		select {
		case <-c.evidenceWake:
		case <-tick:
		case <-c.wctx.Done():
			return
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (c *Call) queueReviewLocked(r *response) {
	text := r.text.String()
	if text == "" || text == r.reviewText || r.textOverflow {
		return
	}
	r.reviewText, r.reviewPending = text, true
	select {
	case c.writes <- func() { c.review(r, text) }:
	default:
		r.reviewPending = false
		go c.End(service.CallEndError)
	}
}

func (c *Call) review(r *response, text string) {
	reviewed, err := c.m.Service.ReviewCallText(c.wctx, c.businessLine, c.sid, text)
	c.mu.Lock()
	if text == r.reviewText {
		r.reviewPending = false
		if err == nil && r.text.String() == text && !r.textOverflow {
			r.reviewed = reviewed
		}
	}
	if err != nil {
		c.sealEvidenceLocked(r, "moderation", "")
	}
	c.wakeEvidence()
	c.mu.Unlock()
	if err != nil && c.wctx.Err() == nil {
		metrics.CallTranscriptsBlocked.WithLabelValues("assistant").Inc()
		c.cancelOutput(0, "", "moderation", true, time.Now(), r)
	}
}

func (c *Call) renew() {
	defer c.wg.Done()
	ticker := time.NewTicker(presence.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
			active, err := c.m.Service.RenewCall(ctx, c.sid, c.meterID)
			cancel()
			if err != nil && c.ctx.Err() == nil {
				c.m.log().Warn("call heartbeat failed", "session", c.sid, "call", c.id, "err_code", tracing.ErrorCode(err))
			} else if !active && c.ctx.Err() == nil {
				c.End(service.CallEndGatewayLost)
				return
			}
		}
	}
}
