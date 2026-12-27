package modelgw

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

var errRealtimeOwnerClosed = errors.New("realtime session closed by owner")

type realtimeSession struct {
	realtime.Session
	events chan realtime.Event
	cancel context.CancelCauseFunc
	close  func() error
	call   *streamCall
}

func (s *realtimeSession) Events() <-chan realtime.Event { return s.events }

func (s *realtimeSession) Close() error {
	s.cancel(errRealtimeOwnerClosed)
	return s.close()
}

// settle 区分 owner 的关闭与意外断流。关闭会话只证明本地处置，逐轮的远端取消仍需提供商回执。
func (s *realtimeSession) settle(ctx context.Context) {
	s.cancel(nil)
	var evidence modelstream.Evidence
	if err := s.close(); err == nil && errors.Is(context.Cause(ctx), errRealtimeOwnerClosed) {
		evidence = modelstream.OwnerClosed
	}
	_ = s.call.complete(evidence, nil)
}

// HasRealtime 报告实时语音模型引用所需的提供商是否已装配。
func (g *Gateway) HasRealtime(ref string) bool {
	return g != nil && g.Realtime != nil && g.Realtime.Has(ref)
}

// OpenRealtime 包装实时提供商的会话生命周期，按到达的用量报告计量，并在超额时关闭会话。
func (g *Gateway) OpenRealtime(ctx context.Context, a Admission, ref string, cfg realtime.Config) (realtime.Session, error) {
	if g.Realtime == nil {
		return nil, ErrNotConfigured
	}
	callCtx, finish, err := g.start(ctx, a, ref, "call")
	if err != nil {
		return nil, err
	}
	call, err := g.openCall(callCtx, a, modelstream.Call)
	if err != nil {
		finish()
		return nil, err
	}
	if err := call.startProvider(call.ctx, a); err != nil {
		call.close()
		finish()
		return nil, err
	}
	media, cancel := context.WithCancelCause(call.ctx)
	raw, err := g.Realtime.Open(media, ref, cfg)
	if err != nil {
		cancel(nil)
		_ = call.complete("", nil)
		call.close()
		finish()
		return nil, err
	}
	s := &realtimeSession{Session: raw, events: make(chan realtime.Event), cancel: cancel, close: sync.OnceValue(raw.Close), call: call}
	if err := g.finishSpeech(call, a); err != nil {
		s.settle(media)
		call.close()
		finish()
		return nil, err
	}
	go g.relayRealtime(media, finish, s, a, ref)
	return s, nil
}

func (g *Gateway) relayRealtime(ctx context.Context, finish func(), s *realtimeSession, a Admission, ref string) {
	defer close(s.events)
	defer finish()
	defer s.call.close()
	defer s.settle(ctx)
	callID := a.Stream.Key
	if callID == "" {
		callID = g.id()
	}
	var turn uint64
	for {
		var e realtime.Event
		select {
		case <-ctx.Done():
			return
		case next, ok := <-s.Session.Events():
			if !ok {
				return
			}
			e = next
		}
		if ctx.Err() != nil || !s.Active() {
			return
		}
		if e.Kind == realtime.UsageReport {
			turn++
			u := e.Usage
			meterCtx, cancel := s.meterContext(ctx)
			if s.call.lease != nil && !g.checkLease(meterCtx, s.call.lease) {
				cancel()
				return
			}
			id := fmt.Sprintf("call_%s/%d", callID, turn)
			if a.Stream.Generation != 0 {
				id = fmt.Sprintf("%s/%d/%d", callID, a.Stream.Generation, turn)
			}
			if g.Meter != nil && g.Meter.Store != nil {
				g.Meter.Call(meterCtx, a.Scope, id, a.TargetID, ref, usage.CallTokens{
					InputText: u.InputText, InputAudio: u.InputAudio, CachedInput: u.CachedInput,
					OutputText: u.OutputText, OutputAudio: u.OutputAudio,
				}, g.Now())
			}
			cancel()
			// 通话已经准入，周期配额只有在确认达到上限时才结束当前通话。
			if err := g.quota(ctx, a, "call"); errors.Is(err, usage.ErrExceeded) {
				select {
				case s.events <- realtime.Event{Kind: realtime.Failed, Err: err}:
					s.cancel(errRealtimeOwnerClosed)
				case <-ctx.Done():
				}
				return
			}
		}
		if ctx.Err() != nil || !s.Active() {
			return
		}
		select {
		case s.events <- e:
		case <-ctx.Done():
			return
		}
	}
}

// Active 供 Call 在下行写口复查模型租约。逐帧检查只读本地期限。
func (s *realtimeSession) Active() bool { return s.call.err() == nil }

// OwnershipLost 由 Call 区分租约丢失与提供商断连，前者沿用保守恢复。
func (s *realtimeSession) OwnershipLost() bool {
	l := s.call.lease
	return l != nil && !l.ended.Load() && !l.valid(s.call.g)
}

func (s *realtimeSession) meterContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.call.lease == nil {
		return context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	}
	remaining := s.call.lease.remaining(s.call.g)
	return context.WithTimeout(ctx, min(remaining, 10*time.Second))
}
