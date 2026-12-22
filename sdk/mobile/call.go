package yanshi

import (
	"context"
	"errors"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// CallHandler 收到序列化的 CallEvent 与 StreamCancelled。取消后，宿主须停止并清空对应代次的排程。
type CallHandler interface {
	OnCallEvent(event []byte)
	OnCallCancelled(callID string, cancel []byte)
}

// StartCall 接通后返回通话 ID。回调可以先于返回，CallEvent 自带 ID。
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
		h.OnEvent = func(_ *nodesdk.Call, e *v1.CallEvent) { handler.OnCallEvent(marshal(e)) }
		h.OnCancelled = func(call *nodesdk.Call, cancel *v1.StreamCancelled) {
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

// SendCallAudio 发送 16 位小端的单声道麦克风 PCM，采样率见 CallReady。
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

// ReportCallConsumed 上报以源采样计的连续实际消费前缀。回调参数的生成代次来自 CallEvent。
func (c *Client) ReportCallConsumed(id string, generation, through int64) bool {
	call, _, err := c.call(id)
	return err == nil && generation > 0 && through >= 0 && call.ReportConsumed(uint64(generation), uint64(through))
}

// CallPlaybackDrained 确认已排空该代次。
func (c *Client) CallPlaybackDrained(id string, generation int64) bool {
	call, _, err := c.call(id)
	return err == nil && generation > 0 && call.PlaybackDrained(uint64(generation))
}

// CallPlaybackStopped 确认已停播清队。先调用 ReportCallConsumed 提交最后的消费水位。
func (c *Client) CallPlaybackStopped(id string, generation int64) bool {
	call, _, err := c.call(id)
	return err == nil && generation > 0 && call.PlaybackStopped(uint64(generation))
}
