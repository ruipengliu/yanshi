package yanshi

import (
	"context"
	"errors"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// CallHandler receives serialized CallEvent and StreamCancelled messages.
// Upon cancellation, the host must stop and clear scheduled playback for the affected generation.
type CallHandler interface {
	OnCallEvent(event []byte)
	OnCallCancelled(callID string, cancel []byte)
}

// StartCall starts a call and returns its call ID once ready. Callbacks may fire before StartCall returns; CallEvent carries the call ID.
func (c *Client) StartCall(sessionID string, renderedSampleAck bool, timeoutMillis int64, handler CallHandler) (string, error) {
	nc, ctx, err := c.client()
	if err != nil {
		return "", err
	}
	if timeoutMillis > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(timeoutMillis)*time.Millisecond)
		defer cancel()
	}
	h := nodesdk.CallHandler{RenderedSampleAck: renderedSampleAck}
	if handler != nil {
		h.OnEvent = func(_ *nodesdk.Call, e *v2.CallEvent) { handler.OnCallEvent(marshal(e)) }
		h.OnCancelled = func(call *nodesdk.Call, cancel *v2.StreamCancelled) {
			handler.OnCallCancelled(call.ID(), marshal(cancel))
		}
	}
	call, err := nc.StartCall(ctx, sessionID, h)
	if err != nil {
		return "", err
	}
	return call.ID(), nil
}

func (c *Client) call(id string) (*nodesdk.Call, context.Context, error) {
	nc, ctx, err := c.client()
	if err != nil {
		return nil, nil, err
	}
	call := nc.CallByID(id)
	if call == nil {
		return nil, nil, errors.New("yanshi: call is not active")
	}
	return call, ctx, nil
}

// SendCallAudio sends 16-bit little-endian mono microphone PCM at the sample rate negotiated in CallReady.
func (c *Client) SendCallAudio(id string, pcm []byte) error {
	call, ctx, err := c.call(id)
	if err != nil {
		return err
	}
	return call.SendAudio(ctx, pcm)
}

func (c *Client) MuteCall(id string, muted bool) error {
	call, ctx, err := c.call(id)
	if err != nil {
		return err
	}
	return call.Mute(ctx, muted)
}

func (c *Client) InterruptCall(id string) error {
	call, ctx, err := c.call(id)
	if err != nil {
		return err
	}
	return call.Interrupt(ctx)
}

func (c *Client) HangupCall(id string) error {
	call, ctx, err := c.call(id)
	if err != nil {
		return err
	}
	return call.Hangup(ctx)
}

// ReportCallConsumed reports the contiguous actually consumed source-sample prefix for the given generation from CallEvent.
func (c *Client) ReportCallConsumed(id string, generation, through int64) bool {
	call, _, err := c.call(id)
	return err == nil && generation > 0 && through >= 0 && call.ReportConsumed(uint64(generation), uint64(through))
}

// CallPlaybackDrained confirms that playback for the given generation has drained completely.
func (c *Client) CallPlaybackDrained(id string, generation int64) bool {
	call, _, err := c.call(id)
	return err == nil && generation > 0 && call.PlaybackDrained(uint64(generation))
}

// CallPlaybackStopped confirms that playback for the given generation has stopped and its queue is cleared.
// Call ReportCallConsumed first to submit the final consumption watermark.
func (c *Client) CallPlaybackStopped(id string, generation int64) bool {
	call, _, err := c.call(id)
	return err == nil && generation > 0 && call.PlaybackStopped(uint64(generation))
}
