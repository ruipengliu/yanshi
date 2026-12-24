package call

import (
	"context"
	"errors"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// pace 按 20 ms 的节拍把上行音频转给模型；没有音频时发静音：模型依赖连续的音频流（实测节奏偏离会报错）。
func (c *Call) pace() {
	defer c.wg.Done()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	silence := make([]byte, realtime.FrameBytes)
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-tick.C:
		}
		c.mu.Lock()
		if c.muted {
			c.mu.Unlock()
			continue
		}
		frame := silence
		if len(c.buf) >= realtime.FrameBytes {
			frame = c.buf[:realtime.FrameBytes:realtime.FrameBytes]
			c.buf = c.buf[realtime.FrameBytes:]
		}
		c.mu.Unlock()
		if !c.modelActive() {
			return
		}
		if err := c.rt.Audio(frame); err != nil {
			if c.ctx.Err() == nil {
				c.m.log().Warn("realtime audio failed", "call", c.id, "err_code", tracing.ErrorCode(err))
				c.End(service.CallEndProvider)
			}
			return
		}
	}
}

// listen 处理模型的事件。
func (c *Call) listen() {
	defer c.wg.Done()
	for {
		var ev realtime.Event
		var ok bool
		select {
		case <-c.ctx.Done():
			return
		case ev, ok = <-c.rt.Events():
		}
		if !ok {
			c.End(service.CallEndProvider)
			return
		}
		if ev.Kind != realtime.Failed && !c.modelActive() {
			c.End(service.CallEndProvider)
			return
		}
		switch ev.Kind {
		case realtime.SpeechStarted:
			c.clearCancelledSay()
			// VAD 由模型执行。再次发无目标的取消可能停掉模型已经开始的下一次回复。
			cancelled := c.cancelOutput(0, "", "speech_started", false, time.Now(), nil)
			if !cancelled {
				c.send(&v2.CallEvent{Kind: &v2.CallEvent_Speech{Speech: &v2.CallSpeech{}}})
			}
		case realtime.UserTranscript:
			c.clearCancelledSay()
			c.send(&v2.CallEvent{Kind: &v2.CallEvent_Text{Text: &v2.CallText{Role: "user", Text: ev.Text, Final: ev.Final}}})
			if ev.Final {
				c.record("user", ev.Text, false)
			}
		case realtime.AssistantText:
			c.assistantText(ev)
		case realtime.AssistantAudio:
			c.assistantAudio(ev)
		case realtime.ResponseDone:
			c.responseDone(ev.ResponseID)
		case realtime.ResponseCancelled:
			c.remoteTerminated(ev.ResponseID)
			c.mu.Lock()
			r := c.resp
			c.mu.Unlock()
			if r != nil && r.id == ev.ResponseID && r.id != "" {
				c.cancelOutput(0, "", "provider_cancelled", false, time.Now(), r)
			}
		case realtime.ToolCall:
			c.toolCall(ev)
		case realtime.Failed:
			if errors.Is(ev.Err, usage.ErrExceeded) {
				c.End(service.CallEndQuota)
				return
			}
			c.m.log().Warn("realtime session failed", "session", c.sid, "call", c.id, "err_code", tracing.ErrorCode(ev.Err))
			c.End(service.CallEndProvider)
			return
		}
	}
}

func (c *Call) assistantText(ev realtime.Event) {
	c.outputMu.Lock()
	err := c.writeAssistant(ev)
	c.outputMu.Unlock()
	if err != nil {
		c.End(service.CallEndDisconnected)
	}
}

func (c *Call) assistantAudio(ev realtime.Event) {
	if len(ev.Audio) == 0 || len(ev.Audio)%2 != 0 {
		metrics.CallOutputAudioDropped.WithLabelValues("invalid_pcm").Inc()
		return
	}
	if ev.ResponseID == "" {
		metrics.CallOutputAudioDropped.WithLabelValues("unattributed").Inc()
		return
	}
	c.assistantText(ev)
}

// writeAssistant 允许文本或音频先认领回复。已经见过的回复 ID 永远不能开启新代。
func (c *Call) writeAssistant(ev realtime.Event) error {
	c.mu.Lock()
	if c.ended || ev.ResponseID == "" || !c.modelActive() {
		c.mu.Unlock()
		return nil
	}
	r := c.resp
	var replaced *v2.StreamCancelled
	started := time.Now()
	if r == nil || r.id != ev.ResponseID {
		if _, seen := c.responseIDs[ev.ResponseID]; seen {
			c.mu.Unlock()
			return nil
		}
		if r != nil && r.id == "" && r.cancelled {
			// 首帧前取消的播报只需封住其回复 ID，没有待结清的输出代次。
			r.id = ev.ResponseID
			c.responseIDs[ev.ResponseID] = struct{}{}
			c.mu.Unlock()
			return nil
		}
		if len(c.evidence) >= maxEvidenceWindows {
			c.mu.Unlock()
			go c.End(service.CallEndError)
			return nil
		}
		if g := c.toolGeneration; g.cancelled && g.matches(ev) {
			c.responseIDs[ev.ResponseID] = struct{}{}
			c.mu.Unlock()
			return nil
		}
		if r == nil || r.id != "" {
			if r != nil && !r.done {
				replaced = c.sealLocked(r.generation, "", "replaced")
			}
			r = &response{}
			c.resp = r
		}
		generation := c.toolGeneration
		c.toolGeneration = toolGeneration{}
		if !generation.matches(ev) || generation.generation != c.generation {
			c.generation++
			generation.generation = c.generation
		}
		r.id, r.generation = ev.ResponseID, generation.generation
		c.evidence = append(c.evidence, r)
		c.responseIDs[ev.ResponseID] = struct{}{}
	}
	if r.cancelled || r.done {
		c.mu.Unlock()
		return nil
	}
	e := &v2.CallEvent{}
	if ev.Kind == realtime.AssistantAudio {
		start := r.samples
		r.audioChunks++
		r.samples += uint64(len(ev.Audio) / 2)
		e.Kind = &v2.CallEvent_Audio{Audio: &v2.CallOutputAudio{Pcm: ev.Audio, ResponseId: r.id,
			Generation: r.generation, ChunkSeq: r.audioChunks, StartSample: start, EndSample: r.samples}}
	} else {
		r.textChunks++
		if ev.Final {
			r.text.Reset()
			r.textOverflow = false
		}
		if !r.textOverflow && len(ev.Text) <= maxResponseTextBytes-r.text.Len() {
			r.text.WriteString(ev.Text)
		} else {
			r.text.Reset()
			r.textOverflow = true
		}
		if r.text.String() != r.reviewText {
			r.reviewed = service.ReviewedCallText{}
		}
		if ev.Final {
			c.queueReviewLocked(r)
		}
		e.Kind = &v2.CallEvent_Text{Text: &v2.CallText{Role: "assistant", Text: ev.Text, Final: ev.Final,
			ResponseId: r.id, Generation: r.generation, ChunkSeq: r.textChunks}}
	}
	c.mu.Unlock()
	if err := c.writeCancellation(replaced, started); err != nil {
		return err
	}
	if !c.modelActive() {
		return nil
	}
	if a := e.GetAudio(); a != nil {
		c.mu.Lock()
		r.sentChunks = a.GetChunkSeq()
		if r.sentChunks == 1 {
			r.playback.firstSent = c.now()
		}
		r.playback.sentAudio(a)
		c.mu.Unlock()
	}
	if err := c.sendLocked(e); err != nil {
		return err
	}
	c.sentGeneration = r.generation
	return nil
}

func (c *Call) responseDone(id string) {
	c.outputMu.Lock()
	c.mu.Lock()
	r := c.resp
	if c.ended || !c.modelActive() || r == nil || r.id != id || id == "" || r.cancelled || r.done {
		c.mu.Unlock()
		c.outputMu.Unlock()
		return
	}
	if r.text.Len() == 0 && !r.textOverflow && len(r.sayText) <= maxResponseTextBytes {
		r.text.WriteString(r.sayText)
	}
	c.queueReviewLocked(r)
	r.done = true
	c.sealEvidenceLocked(r, "response_done", "")
	e := &v2.CallEvent{Kind: &v2.CallEvent_ResponseDone{ResponseDone: &v2.CallResponseDone{ResponseId: id,
		Generation: r.generation, TotalChunks: r.audioChunks, TotalSamples: r.samples}}}
	c.mu.Unlock()
	err := c.sendLocked(e)
	c.outputMu.Unlock()
	if err != nil {
		c.End(service.CallEndDisconnected)
		return
	}
	c.notifyIdle()
}

// record 把一句话交给写入协程（按顺序写日志）。
func (c *Call) record(role, text string, interrupted bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordLocked(role, text, interrupted)
}

func (c *Call) recordLocked(role, text string, interrupted bool) {
	if c.ended {
		return
	}
	t := &v2.CallTranscript{CallId: c.id, Role: role, Text: text, Interrupted: interrupted}
	select {
	case c.writes <- func() { c.write(t) }:
	default:
		// 写入跟不上（存储或内容安全服务过慢）：宁可挂断，也不让未经检查的对话继续。
		go c.End(service.CallEndError)
	}
}

// writer 按顺序写入转写，直到 writes 关闭且其中的都已写完。
func (c *Call) writer() {
	defer c.wg.Done()
	defer close(c.drained)
	for f := range c.writes {
		f()
	}
}

// write 写入一句转写。违规（或无法检查）时中止回复并停止播放；Call 已不在进行中时挂断。
func (c *Call) write(t *v2.CallTranscript) {
	err := c.m.Service.AppendTranscript(c.wctx, c.sid, t)
	switch {
	case err == nil:
	case errors.Is(err, moderation.ErrRejected), errors.Is(err, moderation.ErrUnavailable):
		started := time.Now()
		metrics.CallTranscriptsBlocked.WithLabelValues(t.GetRole()).Inc()
		c.m.log().Info("call transcript blocked", "session", c.sid, "call", c.id, "role", t.GetRole(), "err_code", tracing.ErrorCode(err))
		c.cancelOutput(0, "", "moderation", true, started, nil)
		if t.GetRole() == "user" {
			c.speakNow(c.replies.TranscriptBlocked)
		}
	case errors.Is(err, service.ErrConflict), errors.Is(err, service.ErrNotFound):
		c.end(c.endedReason(), false)
	case c.wctx.Err() != nil:
	default:
		c.m.log().Warn("call transcript not recorded", "session", c.sid, "call", c.id, "err_code", tracing.ErrorCode(err))
		c.End(service.CallEndError)
	}
}

// endedReason 判断 Call 为何已不在进行中。
func (c *Call) endedReason() string {
	st, err := c.m.Service.Load(context.Background(), c.sid)
	switch {
	case err != nil:
		return service.CallEndSessionClosed
	case st.Closed != nil:
		return service.CallEndSessionClosed
	}
	return service.CallEndReplaced
}
