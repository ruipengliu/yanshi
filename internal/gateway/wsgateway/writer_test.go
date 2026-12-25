package wsgateway

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func textFrame(id string) *v2.GatewayMessage {
	return &v2.GatewayMessage{Msg: &v2.GatewayMessage_Delta{Delta: &v2.LiveDelta{SessionId: id, Text: id}}}
}

func audioFrame() *v2.GatewayMessage {
	return &v2.GatewayMessage{Msg: &v2.GatewayMessage_CallEvent{CallEvent: &v2.CallEvent{Kind: &v2.CallEvent_Audio{Audio: &v2.CallOutputAudio{Pcm: []byte{1, 2}}}}}}
}

func TestWriterPrioritizesControl(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c := &conn{writer: newFrameWriter(), features: &v2.StreamFeatures{Version: 1}}
		var got []*v2.GatewayMessage
		release := make(chan struct{})
		go c.writer.run(ctx, func(ctx context.Context, _ websocket.MessageType, data []byte) error {
			m := new(v2.GatewayMessage)
			if err := proto.Unmarshal(data, m); err != nil {
				return err
			}
			got = append(got, m)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})

		first := textFrame("writing")
		streams := []*v2.GatewayMessage{textFrame("a"), audioFrame(), textFrame("b")}
		controls := []*v2.GatewayMessage{
			{Msg: &v2.GatewayMessage_Response{Response: &v2.ClientResponse{RequestId: "1"}}},
			{Msg: &v2.GatewayMessage_ExecutionChecked{ExecutionChecked: &v2.ExecutionCheckResponse{RequestId: "2"}}},
			{Msg: &v2.GatewayMessage_Cancel{Cancel: &v2.Cancel{CallId: "3"}}},
			{Msg: &v2.GatewayMessage_StreamCancelled{StreamCancelled: &v2.StreamCancelled{StreamId: "4"}}},
			{Msg: &v2.GatewayMessage_Delta{Delta: &v2.LiveDelta{End: true}}},
			{Msg: &v2.GatewayMessage_Event{Event: &v2.Event{Seq: 1}}},
			{Msg: &v2.GatewayMessage_Event{Event: &v2.Event{Seq: 2}}},
			{Msg: &v2.GatewayMessage_ResultAck{ResultAck: &v2.ResultAck{CallId: "5"}}},
		}
		want := append([]*v2.GatewayMessage{first}, controls...)
		want = append(want, streams...)
		results := make(chan error, len(want))
		enqueue := func(m *v2.GatewayMessage) {
			go func() { results <- c.send(ctx, m) }()
			synctest.Wait()
		}
		enqueue(first)
		for _, m := range streams {
			enqueue(m)
		}
		for _, m := range controls {
			enqueue(m)
		}
		if len(got) != 1 || len(results) != 0 {
			t.Fatalf("慢写期间已写 %d 帧，返回 %d 次", len(got), len(results))
		}
		close(release)
		for range want {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		cancel()
		<-c.writer.done
		if len(got) != len(want) {
			t.Fatalf("写出 %d 帧，期望 %d", len(got), len(want))
		}
		for i := range want {
			if !proto.Equal(got[i], want[i]) {
				t.Fatalf("第 %d 帧为 %v，期望 %v", i, got[i], want[i])
			}
		}
	})
}

func TestWriterBackpressureAndExit(t *testing.T) {
	failed := errors.New("write failed")
	for _, cause := range []error{failed, context.Canceled, context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				c := &conn{writer: newFrameWriter()}
				fail := make(chan struct{})
				go c.writer.run(ctx, func(ctx context.Context, _ websocket.MessageType, _ []byte) error {
					select {
					case <-fail:
						return failed
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				// 一帧正在写，两个队列各自填满，音频和额外控制帧等待入队。
				n := 1 + cap(c.writer.stream) + cap(c.writer.control) + 2
				results := make(chan error, n)
				send := func(m *v2.GatewayMessage) {
					go func() { results <- c.send(ctx, m) }()
				}
				send(textFrame("writing"))
				synctest.Wait()
				for range cap(c.writer.stream) {
					send(textFrame("queued"))
				}
				synctest.Wait()
				if err := c.send(ctx, textFrame("dropped")); err != nil {
					t.Fatal(err)
				}
				send(audioFrame())
				for range cap(c.writer.control) + 1 {
					send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Response{Response: &v2.ClientResponse{}}})
				}
				synctest.Wait()
				if len(results) != 0 {
					t.Fatal("写完前错误确认了排队帧")
				}
				switch {
				case errors.Is(cause, failed):
					close(fail)
				case errors.Is(cause, context.Canceled):
					cancel()
				case errors.Is(cause, context.DeadlineExceeded):
					time.Sleep(10 * time.Second)
				}
				<-c.writer.done
				for range n {
					if err := <-results; !errors.Is(err, cause) {
						t.Fatalf("send 返回 %v，期望 %v", err, cause)
					}
				}
			})
		})
	}
}
