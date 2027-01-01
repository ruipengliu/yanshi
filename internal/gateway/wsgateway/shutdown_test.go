package wsgateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

// 把设备收件箱停在退出前的最后一次存储访问，检查网关不会提前宣告断开。
type drainingInbox struct {
	node.Inbox
	entered, cancelled, release chan struct{}
}

func (in *drainingInbox) Wait(ctx context.Context, _, _ string, _ uint64) error {
	close(in.entered)
	<-ctx.Done()
	close(in.cancelled)
	<-in.release
	return ctx.Err()
}

func connectedNode(t *testing.T, srv *httptest.Server) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	ws, _, err := dialGateway(ctx, srv)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	if err := ws.Write(ctx, websocket.MessageText, []byte(`{"hello":{"node_id":"pc","business_line":"demo","end_user":"u","label":"pc"}}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ws.Read(ctx); err != nil {
		t.Fatal(err)
	}
	return ws
}

func waitClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("等待连接清理超时")
	}
}

func TestConnectionJoinsDeliveryBeforeOffline(t *testing.T) {
	memCores := memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores()
	dir, inbox := memCores.Nodes, memCores.Inbox
	in := &drainingInbox{Inbox: inbox, entered: make(chan struct{}), cancelled: make(chan struct{}), release: make(chan struct{})}
	g := &Gateway{Hub: &node.Hub{Dir: dir, Inbox: in, Auth: node.InsecureDevAuth{}}}
	srv := httptest.NewTestServer(t, g)
	defer g.Shutdown()
	defer close(in.release)
	ws := connectedNode(t, srv)
	waitClosed(t, in.entered)
	_ = ws.CloseNow()
	waitClosed(t, in.cancelled)
	entry, err := dir.Get(t.Context(), "u", "pc")
	if err != nil || !entry.Online {
		t.Fatalf("投递尚在访问存储，设备已提前下线，err=%v", err)
	}
}

func TestShutdownStopsHandshakeAndDrainsNode(t *testing.T) {
	memCores := memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores()
	dir, inbox := memCores.Nodes, memCores.Inbox
	in := &drainingInbox{Inbox: inbox, entered: make(chan struct{}), cancelled: make(chan struct{}), release: make(chan struct{})}
	g := &Gateway{Hub: &node.Hub{Dir: dir, Inbox: in, Auth: node.InsecureDevAuth{}}}
	srv := httptest.NewTestServer(t, g)
	defer g.Shutdown()
	release := sync.OnceFunc(func() { close(in.release) })
	defer release()
	_ = connectedNode(t, srv)
	waitClosed(t, in.entered)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// 一条连接已经登记为 Node，另一条尚未发送 Hello。
	slow, _, err := dialGateway(ctx, srv)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.CloseNow()
	done := make(chan struct{})
	go func() { g.Shutdown(); close(done) }()
	waitClosed(t, in.cancelled)
	if _, _, err := slow.Read(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("未能及时结束未握手连接，err=%v", err)
	}
	if ws, resp, err := dialGateway(ctx, srv); err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		if ws != nil {
			_ = ws.CloseNow()
		}
		t.Fatalf("停机期间未拒绝新握手，err=%v", err)
	}
	select {
	case <-done:
		t.Fatal("收件箱尚未退出，Shutdown 已提前返回")
	default:
	}
	release()
	waitClosed(t, done)
	entry, err := dir.Get(t.Context(), "u", "pc")
	if err != nil || entry.Online {
		t.Fatalf("停机后未清理在线状态，err=%v", err)
	}
}
