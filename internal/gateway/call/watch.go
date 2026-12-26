package call

import (
	"errors"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func execSeed(st *session.State) callapi.ExecSeed {
	active := st.Active()
	if active == nil {
		return callapi.ExecSeed{}
	}
	seed := callapi.ExecSeed{ID: active.ExecID}
	for _, id := range active.EffectIDs {
		track, ok := st.EffectStates.Lookup(id)
		if !ok {
			continue
		}
		if track.Approval != nil && track.Decision == nil {
			seed.Effects = append(seed.Effects, callapi.PendingEffect{
				ID:               id,
				AwaitingApproval: true,
				ApprovalSummary:  track.Approval.GetSummary(),
			})
		}
	}
	return seed
}

// follow 跟随 Session 的日志，直到 Call 结束。
func (c *Call) follow(st *session.State) {
	defer c.wg.Done()
	err := c.m.Feed.StreamCall(c.ctx, st, st.Seq, c.meterID, sink{c})
	switch {
	case c.ctx.Err() != nil:
	case errors.Is(err, feed.ErrDeleted):
		c.end(service.CallEndSessionClosed, false)
	case errors.Is(err, errCallEnded):
	case err != nil:
		c.m.log().Warn("call feed failed", "session", c.sid, "call", c.id, "err_code", tracing.ErrorCode(err))
		c.End(service.CallEndError)
	}
}

var errCallEnded = errors.New("call ended")

type toolWaiter struct {
	key    toolCallbackKey
	result chan service.SubmitResult
}

type sink struct{ c *Call }

func (s sink) Event(e *v2.Event) error { return s.c.observe(e) }
func (sink) Delta(live.Delta) error    { return nil }
func (sink) Ping() error               { return nil }
func (sink) Flush() error              { return nil }

// observe 投递工具事实及其回执，并在日志中的通话结束时挂断。
func (c *Call) observe(e *v2.Event) error {
	if ce := e.GetCallEnded(); ce != nil && ce.GetCallId() == c.id {
		c.end(ce.GetReason(), false)
		return errCallEnded
	}
	if fact := e.GetStreamToolRequested(); fact != nil {
		if fact.GetStreamId() != c.meterID {
			return nil
		}
		c.mu.Lock()
		key := toolCallbackKey{fact.GetGeneration(), fact.GetProviderToolCallId()}
		c.trackToolCallback(key)
		if c.toolWaiters == nil {
			c.toolWaiters = make(map[string]toolWaiter)
		}
		waiter := make(chan service.SubmitResult, 1)
		c.toolWaiters[e.GetId()] = toolWaiter{key, waiter}
		c.mu.Unlock()
		c.wg.Go(func() {
			c.task(e, waiter)
			c.mu.Lock()
			delete(c.toolWaiters, e.GetId())
			c.mu.Unlock()
		})
		return nil
	}
	c.mu.Lock()
	cause := e.GetEnvelope().GetCausalEventId()
	if receipt := e.GetStreamToolSettled(); receipt != nil && receipt.GetStreamId() == c.meterID {
		key := toolCallbackKey{receipt.GetGeneration(), receipt.GetProviderToolCallId()}
		for id, waiter := range c.toolWaiters {
			if waiter.key == key {
				cause = id
				break
			}
		}
	}
	if waiter, tracked := c.toolWaiters[cause]; tracked {
		if result, ok := service.CallToolDisposition(e); ok {
			waiter.result <- result
			delete(c.toolWaiters, cause)
		}
	}
	c.mu.Unlock()
	if view := progressEvent(e); view != nil {
		c.observer.OnEvent(view)
	}
	return nil
}
