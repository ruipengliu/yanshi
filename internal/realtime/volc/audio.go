package volc

import (
	"context"
	"errors"

	"yanshi/internal/realtime"
)

var errCancelTimeout = errors.New("volc: response termination timed out")

type audioResponse struct {
	started bool
	vad     bool
	// stop 非空表示已请求取消，尚未收到这个回复的终止边界。
	stop func() bool
}

func (r *audioResponse) stopWaiting() {
	if r.stop != nil {
		r.stop()
		r.stop = nil
	}
}

func (s *session) expectAudio(id string, started bool) *audioResponse {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if s.ctx.Err() != nil {
		return nil
	}
	r := s.responses[id]
	if r == nil {
		// Say 在首帧前没有 ID，首个带 ID 的文本或音频起始事件认领它。
		if pending := s.responses[""]; id != "" && pending != nil && !pending.started {
			delete(s.responses, "")
			r = pending
		} else {
			r = &audioResponse{}
		}
		s.responses[id] = r
	}
	r.started = r.started || started
	return r
}

func (s *session) noteSpeechStarted() {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	// ASR 开口可能只是噪声。仅保留待归属的旧回复，等明确的终止或重叠边界。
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
	for _, r := range s.responses {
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
