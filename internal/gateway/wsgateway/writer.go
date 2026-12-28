package wsgateway

import (
	"context"
	"time"

	"github.com/coder/websocket"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

type frame struct {
	typ     websocket.MessageType
	data    []byte
	written chan struct{}
}

type frameWriter struct {
	control, stream chan frame
	done            chan struct{}
	err             error // 仅写者赋值，done 关闭后可读
}

func newFrameWriter() frameWriter {
	return frameWriter{
		control: make(chan frame, 16),
		stream:  make(chan frame, 32),
		done:    make(chan struct{}),
	}
}

// send 与写者共用连接上下文。等实际写完再返回，保证同一订阅的 End、取消或
// 提交不会越过自己的增量，也让通话端能感知音频写失败。
func (c *conn) send(ctx context.Context, m *v2.GatewayMessage) error {
	typ, data, err := c.encode(m)
	if err != nil || data == nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w := &c.writer
	f := frame{typ: typ, data: data, written: make(chan struct{})}
	if d := m.GetDelta(); d != nil && !d.GetEnd() {
		// 普通文本可由后续提交覆盖。流队列饱和时丢弃新片，不占用控制队列。
		select {
		case <-w.done:
			return w.err
		case w.stream <- f:
		default:
			return nil
		}
	} else {
		queue := w.control
		if m.GetCallEvent().GetAudio() != nil {
			queue = w.stream
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.done:
			return w.err
		case queue <- f:
		}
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

// run 只在帧之间切换优先级。空闲唤醒时两个队列可能同时就绪，拿到流帧后
// 先暂存，再检查控制队列；不把流帧塞回队尾，以免乱序。
func (w *frameWriter) run(ctx context.Context, write func(context.Context, websocket.MessageType, []byte) error) {
	defer close(w.done)
	var pending frame
	for {
		if err := ctx.Err(); err != nil {
			w.err = err
			return
		}
		var f frame
		if pending.written == nil {
			select {
			case <-ctx.Done():
				w.err = ctx.Err()
				return
			case f = <-w.control:
			case pending = <-w.stream:
				continue
			}
		} else {
			select {
			case f = <-w.control:
			default:
				f, pending = pending, frame{}
			}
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
