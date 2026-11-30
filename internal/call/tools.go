package call

import (
	"errors"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/call/calltask"
	"yanshi/internal/moderation"
	"yanshi/internal/realtime"
	"yanshi/internal/service"
)

type toolGeneration struct {
	generation, turn uint64
	responseID       string
	cancelled        bool
}

func (g toolGeneration) matches(e realtime.Event) bool {
	return g.generation != 0 && (g.turn != 0 && g.turn == e.ToolTurn ||
		g.responseID != "" && g.responseID == e.ResponseID)
}

type toolCallbackKey struct {
	generation uint64
	callID     string
}

func (c *Call) trackToolCallback(key toolCallbackKey) bool {
	if _, ok := c.toolCallbacks[key]; ok {
		return false
	}
	if c.toolCallbacks == nil {
		c.toolCallbacks = make(map[toolCallbackKey]struct{})
	}
	c.toolCallbacks[key] = struct{}{}
	c.toolsPending++
	return true
}

// toolCall 收下有明确归属的回调。只有已提交的事实才能触发任务。
func (c *Call) toolCall(ev realtime.Event) {
	if ev.CallID == "" {
		return
	}
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return
	}
	generation := c.toolCallGeneration(ev)
	var queued bool
	if generation != 0 {
		params := ev.Arguments
		if params == "" {
			params = "{}"
		}
		fact := &v1.StreamToolRequested{StreamId: c.meterID, Generation: generation,
			ProviderToolCallId: ev.CallID, ToolName: ev.Name, Params: []byte(params)}
		// 审核期间也要阻止插播；同键重发仍交给 L0 校验，但只记一次等待。
		key := toolCallbackKey{generation, ev.CallID}
		first := c.trackToolCallback(key)
		select {
		case c.writes <- func() { c.recordToolRequest(fact, key, first) }:
			queued = true
		default:
		}
	}
	c.mu.Unlock()
	if generation == 0 {
		_ = c.rt.ToolResult(ev.CallID, realtime.ToolCancelled)
	} else if !queued {
		c.End(service.CallEndError)
	}
}

// toolCallGeneration 持有 mu。媒体尚无正文时也可以先为明确归属的工具保留代次。
func (c *Call) toolCallGeneration(ev realtime.Event) uint64 {
	if ev.ResponseID == "" && ev.ToolTurn == 0 {
		return 0
	}
	if r := c.resp; r != nil && r.id != "" && r.id == ev.ResponseID {
		if r.cancelled || r.done {
			return 0
		}
		return r.generation
	}
	if _, stale := c.responseIDs[ev.ResponseID]; stale {
		return 0
	}
	if c.toolGeneration.matches(ev) {
		if c.toolGeneration.cancelled {
			return 0
		}
		return c.toolGeneration.generation
	}
	c.generation++
	c.toolGeneration = toolGeneration{generation: c.generation, turn: ev.ToolTurn, responseID: ev.ResponseID}
	return c.generation
}

func (c *Call) recordToolRequest(fact *v1.StreamToolRequested, key toolCallbackKey, first bool) {
	err := c.m.Service.RecordCallToolRequest(c.wctx, c.sid, fact)
	if err == nil || !first || c.ctx.Err() != nil {
		return
	}
	reply := realtime.ToolCancelled
	if !errors.Is(err, moderation.ErrRejected) && !errors.Is(err, service.ErrConflict) && !errors.Is(err, service.ErrNotFound) {
		c.m.log().Warn("call tool fact not recorded", "session", c.sid, "stream", c.meterID, "tool_call", key.callID)
		reply = "任务暂时提交不了，请告诉用户稍后再试。"
	}
	c.mu.Lock()
	delete(c.toolCallbacks, key)
	c.mu.Unlock()
	c.toolResult(key.callID, reply)
}

// toolResult 回传工具结果，结束一次挂起。
func (c *Call) toolResult(toolCallID, text string) {
	err := c.rt.ToolResult(toolCallID, text)
	c.mu.Lock()
	c.toolsPending--
	c.mu.Unlock()
	if err != nil && c.ctx.Err() == nil {
		c.End(service.CallEndProvider)
	}
	c.flushSpeech()
}

// task 把任务交给 Session 的 Agent，并跟随它所在的 Run。
func (c *Call) task(e *v1.Event, settled <-chan service.SubmitResult) {
	toolCallID := e.GetStreamToolRequested().GetProviderToolCallId()
	res, err := calltask.Process(c.ctx, c.m.Service, c.sid, e)
	switch {
	case err == nil:
	case errors.Is(err, service.ErrConflict), errors.Is(err, service.ErrNotFound):
		c.toolResult(toolCallID, realtime.ToolCancelled)
		c.end(c.endedReason(), false)
		return
	default:
		// Worker 会退避后接手。等待持久回执，避免报错后任务又悄悄执行。
		select {
		case result := <-settled:
			res = &result
		case <-c.ctx.Done():
			return
		}
	}
	switch res.CallToolRejection {
	case v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_UNSPECIFIED:
	case v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS:
		_, reply := calltask.Input(e.GetStreamToolRequested())
		if reply == "" {
			reply = "参数错误：请检查 task 参数后重试。"
		}
		c.toolResult(toolCallID, reply)
		return
	default:
		c.toolResult(toolCallID, realtime.ToolCancelled)
		return
	}
	status := "started"
	switch {
	case res.Answered != "":
		status = "answered"
	case res.Steered:
		status = "steered"
	}
	if res.Answered != "" {
		c.answered(res.RunID, res.Answered)
	}
	c.send(&v1.CallEvent{Kind: &v1.CallEvent_Task{Task: &v1.CallTask{RunId: res.RunID, Status: status}}})
	c.watchRun(res.RunID, toolCallID)
}
