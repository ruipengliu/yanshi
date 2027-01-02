package wsgateway

import (
	"context"
	"time"

	"github.com/coder/websocket"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

type frame struct {
	typ     websocket.MessageType
	data    []byte
	written chan struct{}
}

type frameWriter struct {
	frames chan frame
	done   chan struct{}
	err    error // 仅写者赋值，done 关闭后可读
}

func newFrameWriter() frameWriter {
	return frameWriter{
		frames: make(chan frame, 16),
		done:   make(chan struct{}),
	}
}

// send 与写者共用连接上下文，等实际写完再返回以维持单连接帧序并感知写失败。
func (c *conn) send(ctx context.Context, m *v1.GatewayMessage) error {
	typ, data, err := c.encode(m)
	if err != nil || data == nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w := &c.writer
	f := frame{typ: typ, data: data, written: make(chan struct{})}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return w.err
	case w.frames <- f:
	}
	select {
	case <-f.written:
		return nil
	case <-w.done:
		// 当本帧成功之后的下一帧写失败，两者可能同时就绪。
		select {
		case <-f.written:
			return nil
		default:
			return w.err
		}
	}
}

func (w *frameWriter) run(ctx context.Context, write func(context.Context, websocket.MessageType, []byte) error) {
	defer close(w.done)
	for {
		if err := ctx.Err(); err != nil {
			w.err = err
			return
		}
		var f frame
		select {
		case <-ctx.Done():
			w.err = ctx.Err()
			return
		case f = <-w.frames:
		}
		wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := write(wctx, f.typ, f.data)
		cancel()
		if err != nil {
			w.err = err
			return
		}
		close(f.written)
	}
}
