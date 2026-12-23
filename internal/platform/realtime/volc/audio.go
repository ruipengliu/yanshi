package volc

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

var errCancelTimeout = errors.New("volc: response termination timed out")

type audioResponse struct {
	started   bool
	vad       bool
	toolTurn  uint64
	toolCalls map[string]struct{}
	fromSay   bool
	// stop 非空表示已请求取消，尚未收到这个回复的终止边界。
	stop func() bool
}

func (r *audioResponse) stopWaiting() {
	if r.stop != nil {
		r.stop()
		r.stop = nil
	}
}

func (s *session) expectAudio(id string, started bool) uint64 {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if s.ctx.Err() != nil {
		return 0
	}
	r := s.responses[id]
	if r == nil {
		pending := s.responses[""]
		// 出现新 ID 后，占位要么被认领，要么因归属不确定而作废。
		if id != "" && pending != nil && !pending.started {
			switch {
			case pending.fromSay || pending.stop != nil:
				delete(s.responses, "")
				r = pending
			case pending.toolOnly() && len(s.responses) == 1 && pending.canClaimAudio():
				delete(s.responses, "")
				r = pending
			case pending.toolOnly():
				delete(s.responses, "")
			}
		}
		if r == nil {
			r = &audioResponse{}
		}
		s.responses[id] = r
	}
	r.started = r.started || started
	return r.mediaToolTurn()
}

func (r *audioResponse) toolOnly() bool {
	return r != nil && r.toolTurn != 0 && !r.started && !r.fromSay
}

// 在工具结果已经送出且期间没有 ASR 开口时，首个有 ID 的媒体边界才能认领工具轮。
func (r *audioResponse) canClaimAudio() bool {
	return len(r.toolCalls) == 0 && !r.vad
}

func (r *audioResponse) mediaToolTurn() uint64 {
	if r.stop != nil || r.vad {
		return 0
	}
	return r.toolTurn
}

func (s *session) attributeToolCall(callID string) (id string, turn uint64, rejected string) {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	var overlap bool
	for candidate, r := range s.responses {
		if r.stop != nil {
			return "", 0, "cancel_pending"
		}
		id = candidate
		overlap = overlap || r.fromSay
	}
	if overlap || len(s.responses) > 1 {
		return "", 0, "multiple_responses"
	}
	if id != "" {
		return id, s.responses[id].toolTurn, ""
	}
	r := s.responses[""]
	if r == nil {
		r = &audioResponse{}
		s.responses[""] = r
	}
	if r.toolTurn == 0 {
		s.nextToolTurn++
		r.toolTurn = s.nextToolTurn
		r.toolCalls = make(map[string]struct{})
	}
	r.toolCalls[callID] = struct{}{}
	return "", r.toolTurn, ""
}

// 插播也会发起回复；它与待认领的工具答复重叠时，不能把首帧归给任一方。
func (s *session) noteSay() {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if s.ctx.Err() != nil {
		return
	}
	pending := s.responses[""]
	if pending == nil {
		s.responses[""] = &audioResponse{fromSay: true}
	} else {
		pending.fromSay = true
		pending.toolTurn = 0
		pending.toolCalls = nil
	}
}

func (s *session) toolResultStarting(callID string) {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if pending := s.responses[""]; pending != nil {
		delete(pending.toolCalls, callID)
	}
}

func (s *session) responseToolTurn(id string) uint64 {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if r := s.responses[id]; r != nil {
		return r.mediaToolTurn()
	}
	return 0
}

func (s *session) noteSpeechStarted() {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	// 纯工具占位没有可观察的远端终止，不得跨越新的语音输入。
	if s.responses[""].toolOnly() {
		delete(s.responses, "")
	}
	// 其余回复保留候选，等待明确的终止或重叠边界。
	for _, r := range s.responses {
		r.vad = true
	}
}

func (s *session) beginCancel() bool {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if s.ctx.Err() != nil || len(s.responses) == 0 {
		return false
	}
	var started bool
	for id, r := range s.responses {
		if id == "" && r.toolOnly() {
			delete(s.responses, id)
			continue
		}
		if r.stop != nil {
			continue
		}
		started = true
		r.stop = s.afterFunc(s.cancelTimeout, func() {
			s.rmu.Lock()
			defer s.rmu.Unlock()
			if r.stop != nil {
				s.cancel(errCancelTimeout)
			}
		})
	}
	return started
}

// inferTerminal 仅在唯一候选时接受无 ID 的终止。取消优先匹配请求发出时仍活跃的回复。
func (s *session) inferTerminal(cancelled bool) (string, bool) {
	if cancelled {
		var target string
		pending := 0
		for id, r := range s.responses {
			if r.stop != nil {
				target, pending = id, pending+1
			}
		}
		if pending > 0 {
			return target, pending == 1
		}
		for id, r := range s.responses {
			if r.vad {
				target, pending = id, pending+1
			}
		}
		if pending > 0 {
			return target, pending == 1
		}
	}
	if len(s.responses) == 1 {
		for id, r := range s.responses {
			return id, cancelled || r.started
		}
	}
	return "", false
}

func (s *session) endAudio(id string, cancelled bool) string {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	target := id
	if id == "" {
		var ok bool
		target, ok = s.inferTerminal(cancelled)
		if !ok {
			return ""
		}
	} else if unknown := s.responses[""]; cancelled && s.responses[id] == nil && unknown != nil && !unknown.started {
		// 取消发出时还未取得 ID，带 ID 的终止可以结束这个尚未认领的窗口。
		target = ""
	}
	if r := s.responses[target]; r != nil {
		r.stopWaiting()
		delete(s.responses, target)
	}
	if id != "" {
		return id
	}
	return target
}

func (s *session) audioID(id string) string {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if s.ctx.Err() != nil {
		return ""
	}
	if id != "" {
		if r := s.responses[id]; r != nil && r.stop != nil {
			return ""
		}
		if unknown := s.responses[""]; unknown != nil && unknown.stop != nil && s.responses[id] == nil {
			return ""
		}
		return id
	}
	var target string
	for candidate, r := range s.responses {
		if r.stop != nil {
			return ""
		}
		if !r.started {
			continue
		}
		if candidate == "" || target != "" {
			return ""
		}
		target = candidate
	}
	return target
}

// 普通 response.done 只释放从未开始出声、也没有待确认取消的文本候选。
func (s *session) endTextOnly(id string) {
	if id == "" {
		return
	}
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if r := s.responses[id]; r != nil && !r.started && r.stop == nil {
		delete(s.responses, id)
	}
}

// 只有读循环发事件及关闭通道。超时先断开物理连接，再用 Failed 替换未消费的旧输出。
func (s *session) finishEvents() {
	s.rmu.Lock()
	s.cancel(nil)
	for _, r := range s.responses {
		r.stopWaiting()
	}
	s.responses = nil
	s.rmu.Unlock()
	if errors.Is(context.Cause(s.ctx), errCancelTimeout) {
		_ = s.conn.CloseNow()
		for range len(s.events) {
			select {
			case <-s.events:
			default:
			}
		}
		s.events <- realtime.Event{Kind: realtime.Failed, Err: errCancelTimeout}
	}
	close(s.events)
}
