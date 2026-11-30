package modelgw

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"yanshi/internal/realtime"
	"yanshi/internal/usage"
)

type realtimeSession struct {
	realtime.Session
	events chan realtime.Event
	cancel context.CancelFunc
	close  func() error
}

func (s *realtimeSession) Events() <-chan realtime.Event { return s.events }

func (s *realtimeSession) Close() error {
	s.cancel()
	return s.close()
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
	callCtx, cancel := context.WithCancel(callCtx)
	raw, err := g.Realtime.Open(callCtx, ref, cfg)
	if err != nil {
		cancel()
		finish()
		return nil, err
	}
	s := &realtimeSession{Session: raw, events: make(chan realtime.Event), cancel: cancel, close: sync.OnceValue(raw.Close)}
	if err := g.finishSpeech(callCtx, a); err != nil {
		finish()
		_ = s.Close()
		return nil, err
	}
	go g.relayRealtime(callCtx, finish, s, a, ref)
	return s, nil
}

func (g *Gateway) relayRealtime(ctx context.Context, finish func(), s *realtimeSession, a Admission, ref string) {
	defer close(s.events)
	defer finish()
	defer s.Close()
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
		if e.Kind == realtime.UsageReport {
			turn++
			u := e.Usage
			meterCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			id := fmt.Sprintf("call_%s/%d", callID, turn)
			if a.Stream.Generation != 0 {
				id = fmt.Sprintf("%s/%d/%d", callID, a.Stream.Generation, turn)
			}
			g.Meter.Call(meterCtx, a.Scope, id, a.Agent, ref, usage.CallTokens{
				InputText: u.InputText, InputAudio: u.InputAudio, CachedInput: u.CachedInput,
				OutputText: u.OutputText, OutputAudio: u.OutputAudio,
			}, g.Now())
			cancel()
			// 通话已经准入，周期配额只有在确认达到上限时才结束当前通话。
			if err := g.quota(ctx, a, "call"); errors.Is(err, usage.ErrExceeded) {
				select {
				case s.events <- realtime.Event{Kind: realtime.Failed, Err: err}:
				case <-ctx.Done():
				}
				return
			}
		}
		select {
		case s.events <- e:
		case <-ctx.Done():
			return
		}
	}
}
