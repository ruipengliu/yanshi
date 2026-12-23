package nodesdk

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

type nopHandler struct{}

func (nopHandler) OnEvent(*v2.Event)     {}
func (nopHandler) OnDelta(*v2.LiveDelta) {}
func (nopHandler) OnEnded(string)        {}

func TestCreateSessionRetriesWithSameKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  string
	}{
		{name: "generated key"},
		{name: "caller key", key: "create-intent-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewClient(Config{})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			const sessionID = "s1"
			var firstKey string
			reconnected := func(_ context.Context, m *v2.NodeMessage) error {
				req := m.GetRequest()
				create := req.GetCreateSession()
				if create.GetIdempotencyKey() != firstKey || create.GetTargetId() != "a" || create.GetTargetVersion() != "v1" {
					t.Fatalf("retry changed the creation request: %v", create)
				}
				c.sessions.handle(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Response{Response: &v2.ClientResponse{
					RequestId: req.GetRequestId(), SessionId: sessionID}}})
				return nil
			}
			if err := c.sessions.attach(func(_ context.Context, m *v2.NodeMessage) error {
				firstKey = m.GetRequest().GetCreateSession().GetIdempotencyKey()
				if firstKey == "" || (tc.key != "" && firstKey != tc.key) {
					t.Fatalf("unexpected first creation key %q", firstKey)
				}
				// 网关已为这个键创建 Session，连接在响应送达前断开。
				c.sessions.detach()
				return c.sessions.attach(reconnected, nil)
			}, nil); err != nil {
				t.Fatal(err)
			}

			var got string
			var err error
			if tc.key == "" {
				got, err = c.CreateSession(ctx, "a", "v1")
			} else {
				got, err = c.CreateSessionWithKey(ctx, "a", "v1", tc.key)
			}
			if err != nil || got != sessionID {
				t.Fatalf("create returned %q, %v; want %q", got, err, sessionID)
			}
		})
	}
}

// 请求的写入卡住（网络黑洞）时：请求在自己的期限到时返回，其他会话操作不被挡住。
func TestBlockedWriteDoesNotBlockTheClient(t *testing.T) {
	c := NewClient(Config{})
	unblock := make(chan struct{})
	defer close(unblock)
	send := func(ctx context.Context, m *v2.NodeMessage) error {
		if m.GetRequest() == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-unblock:
			return errors.New("connection closed")
		}
	}
	if err := c.sessions.attach(send, nil); err != nil {
		t.Fatal(err)
	}

	stuck := make(chan error, 1)
	go func() {
		_, err := c.Request(context.Background(), &v2.ClientRequest{Op: &v2.ClientRequest_CreateSession{CreateSession: &v2.CreateSession{TargetId: "a"}}})
		stuck <- err
	}()
	time.Sleep(20 * time.Millisecond)
	done := make(chan struct{})
	go func() {
		c.Subscribe("s1", 0, nopHandler{})
		c.SetActivity("s1", true, false)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("subscribe blocked behind a stuck request write")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.Request(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_CreateSession{CreateSession: &v2.CreateSession{TargetId: "a"}}})
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("request with a stuck write returned %v after %s", err, time.Since(start))
	}
	// 已结束的 ctx：请求不发出。
	if _, err := c.Request(ctx, &v2.ClientRequest{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired request: %v", err)
	}
	unblock <- struct{}{}
	if err := <-stuck; !errors.Is(err, ErrDisconnected) {
		t.Fatalf("write failure reported as %v, want ErrDisconnected", err)
	}
}
