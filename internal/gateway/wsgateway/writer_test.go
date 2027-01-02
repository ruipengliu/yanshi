package wsgateway

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func invokeFrame(id string) *v1.GatewayMessage {
	return &v1.GatewayMessage{Msg: &v1.GatewayMessage_Invoke{Invoke: &v1.DispatchInvoke{CallId: id}}}
}

func TestWriterPreservesOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c := &conn{writer: newFrameWriter()}
		var got []*v1.GatewayMessage
		release := make(chan struct{})
		go c.writer.run(ctx, func(ctx context.Context, _ websocket.MessageType, data []byte) error {
			m := new(v1.GatewayMessage)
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

		want := []*v1.GatewayMessage{
			invokeFrame("writing"),
			{Msg: &v1.GatewayMessage_ExecutionChecked{ExecutionChecked: &v1.ExecutionCheckResponse{RequestId: "1"}}},
			{Msg: &v1.GatewayMessage_Cancel{Cancel: &v1.Cancel{CallId: "2"}}},
			{Msg: &v1.GatewayMessage_ResultAck{ResultAck: &v1.ResultAck{CallId: "3"}}},
			{Msg: &v1.GatewayMessage_ForgetSession{ForgetSession: &v1.ForgetSession{CallId: "4", SessionId: "s1"}}},
		}
		results := make(chan error, len(want))
		for _, m := range want {
			go func() { results <- c.send(ctx, m) }()
			synctest.Wait()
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
				// 一帧正在写，队列填满，额外一帧等待入队。
				n := 1 + cap(c.writer.frames) + 1
				results := make(chan error, n)
				send := func(m *v1.GatewayMessage) {
					go func() { results <- c.send(ctx, m) }()
				}
				send(invokeFrame("writing"))
				synctest.Wait()
				for range cap(c.writer.frames) + 1 {
					send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_ResultAck{ResultAck: &v1.ResultAck{CallId: "ack"}}})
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
