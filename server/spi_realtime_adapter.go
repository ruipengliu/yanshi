package server

import (
	"context"
	"sync"

	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	spirealtime "github.com/ruipengliu/yanshi/spi/realtime"
)

type spiRealtimeProviderAdapter struct {
	p spirealtime.Provider
}

func adaptSPIRealtimeProvider(p spirealtime.Provider) realtime.Opener {
	if p == nil {
		return nil
	}
	return spiRealtimeProviderAdapter{p: p}
}

func (a spiRealtimeProviderAdapter) Has(ref string) bool {
	return a.p.Has(ref)
}

func (a spiRealtimeProviderAdapter) Open(ctx context.Context, ref string, cfg realtime.Config) (realtime.Session, error) {
	tools := make([]spirealtime.Tool, len(cfg.Tools))
	for i, t := range cfg.Tools {
		tools[i] = spirealtime.Tool{
			Name:           t.Name,
			Description:    t.Description,
			ParametersJSON: t.ParametersJSON,
		}
	}
	history := make([]spirealtime.Turn, len(cfg.History))
	for i, h := range cfg.History {
		history[i] = spirealtime.Turn{Role: h.Role, Text: h.Text}
	}
	spiCfg := spirealtime.Config{
		Model:            cfg.Model,
		Instructions:     cfg.Instructions,
		Voice:            cfg.Voice,
		InputCodec:       "pcm16le",
		OutputCodec:      "pcm16le",
		InputSampleRate:  realtime.InputSampleRate,
		OutputSampleRate: realtime.OutputSampleRate,
		Tools:            tools,
		History:          history,
	}
	s, err := a.p.Open(ctx, ref, spiCfg)
	if err != nil {
		return nil, err
	}
	out := &spiRealtimeSessionAdapter{
		s:      s,
		events: make(chan realtime.Event),
		done:   make(chan struct{}),
	}
	go out.pump(ctx)
	return out, nil
}

type spiRealtimeSessionAdapter struct {
	s         spirealtime.Session
	events    chan realtime.Event
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func (a *spiRealtimeSessionAdapter) Audio(pcm []byte) error {
	return a.s.SendFrame(spirealtime.MediaFrame{
		Kind:       spirealtime.MediaAudio,
		Codec:      "pcm16le",
		SampleRate: realtime.InputSampleRate,
		Channels:   1,
		Data:       pcm,
	})
}

func (a *spiRealtimeSessionAdapter) Mute(muted bool) error {
	kind := spirealtime.ControlUnmute
	if muted {
		kind = spirealtime.ControlMute
	}
	return a.s.SendControl(spirealtime.ControlSignal{Kind: kind})
}

func (a *spiRealtimeSessionAdapter) CancelResponse() error {
	return a.s.SendControl(spirealtime.ControlSignal{Kind: spirealtime.ControlCancelResponse})
}

func (a *spiRealtimeSessionAdapter) ToolResult(callID, output string) error {
	return a.s.ToolResult(callID, output)
}

func (a *spiRealtimeSessionAdapter) Say(text string) error {
	return a.s.SendControl(spirealtime.ControlSignal{Kind: spirealtime.ControlSay, Text: text})
}

func (a *spiRealtimeSessionAdapter) AddContext(turns []realtime.Turn) error {
	spiTurns := make([]spirealtime.Turn, len(turns))
	for i, t := range turns {
		spiTurns[i] = spirealtime.Turn{Role: t.Role, Text: t.Text}
	}
	return a.s.AddContext(spiTurns)
}

func (a *spiRealtimeSessionAdapter) Events() <-chan realtime.Event {
	return a.events
}

func (a *spiRealtimeSessionAdapter) Close() error {
	a.closeOnce.Do(func() {
		close(a.done)
		a.closeErr = a.s.Close()
	})
	return a.closeErr
}

func (a *spiRealtimeSessionAdapter) pump(ctx context.Context) {
	defer close(a.events)
	in := a.s.Events()
	if in == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.done:
			return
		case ev, ok := <-in:
			if !ok {
				return
			}
			mapped, emit := mapSPIRealtimeEvent(ev)
			if !emit {
				continue
			}
			select {
			case a.events <- mapped:
			case <-ctx.Done():
				return
			case <-a.done:
				return
			}
		}
	}
}

func mapSPIRealtimeEvent(ev spirealtime.Event) (realtime.Event, bool) {
	out := realtime.Event{
		ResponseID: ev.ResponseID,
		ToolTurn:   ev.ToolTurn,
		Text:       ev.Text,
		Final:      ev.Final,
		CallID:     ev.CallID,
		Name:       ev.Name,
		Arguments:  ev.Arguments,
		Usage: realtime.Usage{
			InputText:   ev.Usage.InputText,
			InputAudio:  ev.Usage.InputAudio,
			CachedInput: ev.Usage.CachedInput,
			OutputText:  ev.Usage.OutputText,
			OutputAudio: ev.Usage.OutputAudio,
		},
		Err: ev.Err,
	}
	switch ev.Kind {
	case spirealtime.EventSpeechStarted:
		out.Kind = realtime.SpeechStarted
	case spirealtime.EventUserTranscript:
		out.Kind = realtime.UserTranscript
	case spirealtime.EventAssistantText:
		out.Kind = realtime.AssistantText
	case spirealtime.EventMediaFrame:
		if ev.Frame == nil || ev.Frame.Kind != spirealtime.MediaAudio {
			return realtime.Event{}, false
		}
		out.Kind = realtime.AssistantAudio
		out.Audio = ev.Frame.Data
	case spirealtime.EventResponseDone:
		out.Kind = realtime.ResponseDone
	case spirealtime.EventResponseCancelled:
		out.Kind = realtime.ResponseCancelled
	case spirealtime.EventToolCall:
		out.Kind = realtime.ToolCall
	case spirealtime.EventUsageReport:
		out.Kind = realtime.UsageReport
	case spirealtime.EventFailed:
		out.Kind = realtime.Failed
	default:
		return realtime.Event{}, false
	}
	return out, true
}
