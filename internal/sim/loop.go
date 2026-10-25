package sim

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/eventlog"
	"yanshi/internal/lifecycle"
	"yanshi/internal/loop"
)

// simLoop 从原始日志独立核对请求的状态，避免投影或快照同时丢状态而蒙混过关。
type simLoop struct{ w *World }

var errLoopHTTP = errors.New("simulated loop HTTP error")
var errLoopInterrupted = errors.New("simulated loop interrupted")

func (s simLoop) Step(ctx context.Context, name, bl string, q *v1.LoopStepRequest) (*v1.LoopStepResponse, error) {
	w := s.w
	w.Stats.LoopRequests++
	if name != "sim" || bl != "bl" {
		return nil, loop.ErrConfig
	}
	events, err := eventlog.ReadAll(ctx, w.log, q.GetSessionId(), 0)
	if err != nil {
		return nil, err
	}
	var state []byte
	var turns uint32
	for _, e := range events {
		if a := e.GetAssistantMessage(); a.GetRunId() == q.GetRunId() {
			state = a.GetLoopState()
			turns++
		}
	}
	canCompare := true
	if len(events) == 0 {
		deleted, err := lifecycle.Deleted(ctx, w.deletions, q.GetSessionId())
		if err != nil {
			return nil, err
		}
		// 旧请求可能仍在途，Janitor 已删除事实源；提交端的 ErrGone 与删除不变量负责阻止旧回复复活 Session。
		canCompare = !deleted
	}
	if canCompare && (!bytes.Equal(state, q.GetState()) || q.GetTurn() != turns+1) {
		w.violations = append(w.violations, fmt.Sprintf("external loop request lost committed state or turn in %s/%s: requested turn %d, log turns %d, state bytes %d/%d", q.GetSessionId(), q.GetRunId(), q.GetTurn(), turns, len(q.GetState()), len(state)))
	}
	if len(state) > 0 {
		w.Stats.LoopStates++
	}
	if w.faults && w.chance(0.04) {
		w.Stats.LoopTimeouts++
		return nil, context.DeadlineExceeded
	}
	if w.faults && w.chance(0.04) {
		w.Stats.LoopErrors++
		return nil, errLoopHTTP
	}
	request, err := loop.ModelRequest(q, "sim/m")
	if err != nil {
		return nil, err
	}
	provider := &simModel{w}
	if w.faults && w.chance(0.06) {
		// 模拟业务线已处理请求、响应丢失，同一标识再次被处理；丢弃的回复不推进平台状态。
		w.Stats.LoopDuplicates++
		_, _ = provider.Generate(ctx, request, nil)
	}
	resp, err := provider.Generate(ctx, request, nil)
	if err != nil || resp == nil {
		if err == nil {
			err = errLoopInterrupted
		}
		return nil, err
	}
	return &v1.LoopStepResponse{Content: resp.Content, ToolCalls: resp.ToolCalls, State: []byte(fmt.Sprintf("%s:%d", q.GetRunId(), q.GetTurn()))}, nil
}
