// Package wsgateway 以 WebSocket 承载 Connection 协议：Node 角色委托给 node.Hub，
// 会话客户端角色委托给 channel。帧编码跟随 Hello：二进制帧为 protobuf，文本帧为 protojson。
package wsgateway

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"math/big"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/channel"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type Gateway struct {
	Hub            *node.Hub
	CheckExecution func(context.Context, *node.Conn, *v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error)
	// Channel 为 nil 时不支持会话客户端消息（只作 Node）。
	Channel *channel.Handler
	Logger  *slog.Logger
	// PingInterval 是心跳间隔；对端无响应时断开，Node 随之标记离线。
	PingInterval time.Duration
	// MaxHandshakes 是同时进行的接入握手（读 Hello、鉴权、登记 Node）上限，默认 128；HandshakeWait 是排队的上限，
	// 默认 2 秒，超过时以 503 拒绝，Retry-After 为带抖动的 2～10 秒。网关滚动重启时成批的连接同时重连，而登记 Node
	// 是一次数据库事务：不限制时重连风暴会压垮数据库。
	MaxHandshakes int
	HandshakeWait time.Duration
	// AcquireStream 非 nil 时为每个带 EndUser 的 WebSocket 会话占用并发流槽位（与 SSE 共享上限）。
	AcquireStream func(businessLine, endUser string) (func(), bool)
	// AcquireStreamContext 优先于 AcquireStream，透传握手上下文给外部限流策略。
	AcquireStreamContext func(ctx context.Context, businessLine, endUser string) (func(), bool)

	once  sync.Once
	slots chan struct{}

	mu          sync.Mutex
	stopping    bool
	active      map[*conn]activeConn
	connections sync.WaitGroup
}

type activeConn struct {
	cancel       context.CancelFunc
	businessLine string
}

// Shutdown 封住新握手，取消并等待已接入的连接。HTTP Server.Shutdown 不会处理升级后的 WebSocket。
func (g *Gateway) Shutdown() {
	g.mu.Lock()
	g.stopping = true
	for _, ac := range g.active {
		ac.cancel()
	}
	g.mu.Unlock()
	g.connections.Wait()
}

// DisconnectBusinessLines 在业务线热更新变更或移除时主动断开受影响的活跃连接，迫使端侧重连重验。
func (g *Gateway) DisconnectBusinessLines(changed map[string]bool) {
	if g == nil || len(changed) == 0 {
		return
	}
	g.mu.Lock()
	for _, ac := range g.active {
		if ac.businessLine != "" && changed[ac.businessLine] {
			ac.cancel()
		}
	}
	g.mu.Unlock()
}

func (g *Gateway) track(c *conn, cancel context.CancelFunc) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopping {
		return false
	}
	if g.active == nil {
		g.active = make(map[*conn]activeConn)
	}
	g.active[c] = activeConn{cancel: cancel}
	g.connections.Add(1)
	return true
}

func (g *Gateway) bindBusinessLine(c *conn, bl string) {
	g.mu.Lock()
	if ac, ok := g.active[c]; ok {
		ac.businessLine = bl
		g.active[c] = ac
	}
	g.mu.Unlock()
}

func (g *Gateway) untrack(c *conn) {
	g.mu.Lock()
	delete(g.active, c)
	g.mu.Unlock()
	g.connections.Done()
}

// admit 取得一个握手名额；排队超过 HandshakeWait 时返回 false。
func (g *Gateway) admit(ctx context.Context) (func(), bool) {
	g.once.Do(func() {
		n := g.MaxHandshakes
		if n <= 0 {
			n = 128
		}
		g.slots = make(chan struct{}, n)
	})
	wait := g.HandshakeWait
	if wait <= 0 {
		wait = 2 * time.Second
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case g.slots <- struct{}{}:
		var once sync.Once
		return func() { once.Do(func() { <-g.slots }) }, true
	case <-t.C:
	case <-ctx.Done():
	}
	return nil, false
}

// retryAfterSeconds 返回带抖动的 2～10 秒退避值。
func retryAfterSeconds() int {
	n, err := rand.Int(rand.Reader, big.NewInt(9))
	if err != nil {
		return 2
	}
	return 2 + int(n.Int64())
}

func (g *Gateway) log() *slog.Logger {
	if g.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return g.Logger
}

type conn struct {
	ws *websocket.Conn
	// text 为 true 时以 protojson 文本帧收发，由第一帧（Hello）的类型决定。
	text       bool
	writer     frameWriter
	deliveries deliveries
}

var pj = protojson.MarshalOptions{}
var readJSON = protojson.UnmarshalOptions{DiscardUnknown: true}

func (c *conn) encode(m *v1.GatewayMessage) (websocket.MessageType, []byte, error) {
	typ, marshal := websocket.MessageBinary, proto.Marshal
	if c.text {
		typ, marshal = websocket.MessageText, pj.Marshal
	}
	if m == nil {
		return typ, nil, nil
	}
	b, err := marshal(m)
	return typ, b, err
}

func (c *conn) read(ctx context.Context) (*v1.NodeMessage, error) {
	typ, b, err := c.ws.Read(ctx)
	if err != nil {
		return nil, err
	}
	m, err := decodeNode(typ, b)
	if err != nil || m.GetExecutionCheck() == nil {
		return m, err
	}
	// 普通消息兼容未知字段。复核必须检查原始帧，不能让宽松解码吞掉未知或重复字段。
	if typ == websocket.MessageText {
		if protojson.Unmarshal(b, &v1.NodeMessage{}) != nil {
			return m, errInvalidCheck
		}
	} else {
		_, kind, n := protowire.ConsumeTag(b)
		if n < 0 || kind != protowire.BytesType || len(m.ProtoReflect().GetUnknown()) != 0 {
			return m, errInvalidCheck
		}
		raw, size := protowire.ConsumeBytes(b[n:])
		if size < 0 || n+size != len(b) {
			return m, errInvalidCheck
		}
		if _, err := v1.DecodeExecutionCheckRequestProto(raw); err != nil {
			return m, errInvalidCheck
		}
	}
	return m, nil
}

func decodeNode(typ websocket.MessageType, b []byte) (*v1.NodeMessage, error) {
	m := &v1.NodeMessage{}
	if typ == websocket.MessageText {
		return m, readJSON.Unmarshal(b, m)
	}
	return m, proto.Unmarshal(b, m)
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	c := &conn{}
	if !g.track(c, cancel) {
		http.Error(w, "gateway shutting down", http.StatusServiceUnavailable)
		return
	}
	defer g.untrack(c)
	handshakeDone, ok := g.admit(ctx)
	if !ok {
		metrics.HandshakesRejected.WithLabelValues().Inc()
		w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds()))
		http.Error(w, "too many connection attempts; retry later", http.StatusServiceUnavailable)
		return
	}
	defer handshakeDone()
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = ws.CloseNow() }()
	ws.SetReadLimit(16 << 20)
	c.ws = ws

	hctx, hcancel := context.WithTimeout(ctx, 10*time.Second)
	typ, b, err := ws.Read(hctx)
	var first *v1.NodeMessage
	if err == nil {
		c.text = typ == websocket.MessageText
		first, err = decodeNode(typ, b)
	}
	if err != nil || first.GetHello() == nil {
		hcancel()
		if ctx.Err() != nil {
			return
		}
		_ = ws.Close(websocket.StatusPolicyViolation, "expected hello")
		return
	}
	nc, err := g.Hub.Connect(hctx, first.GetHello())
	hcancel()
	if err != nil {
		g.log().Warn("node rejected", "err_code", tracing.ErrorCode(err))
		_ = ws.Close(websocket.StatusPolicyViolation, nodeCloseReason(err))
		return
	}
	g.bindBusinessLine(c, nc.BusinessLine)
	if (g.AcquireStreamContext != nil || g.AcquireStream != nil) && nc.EndUser != "" {
		var releaseStream func()
		var allowed bool
		if g.AcquireStreamContext != nil {
			releaseStream, allowed = g.AcquireStreamContext(ctx, nc.BusinessLine, nc.EndUser)
		} else {
			releaseStream, allowed = g.AcquireStream(nc.BusinessLine, nc.EndUser)
		}
		if !allowed {
			offline, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			g.Hub.Disconnect(offline, nc)
			stop()
			_ = ws.Close(websocket.StatusPolicyViolation, "rate_limited")
			return
		}
		defer releaseStream()
	}
	if !nc.ClientOnly {
		// 断开时用独立 context 标记离线，避免请求 context 已取消导致漏标。
		defer func() {
			offline, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer stop()
			g.Hub.Disconnect(offline, nc)
		}()
		metrics.NodesConnected.Inc()
		defer metrics.NodesConnected.Dec()
	}
	// Welcome 也经唯一写者同步确认。握手失败和正常退出都先停读写，
	// 再关闭会话客户端，避免 Handle 与 Close 并发启动和等待订阅。
	var cc *channel.Conn
	defer func() {
		if cc != nil {
			cc.Close()
		}
	}()
	var pumps sync.WaitGroup
	defer pumps.Wait()
	defer cancel()
	c.writer = newFrameWriter()
	pumps.Go(func() { c.writer.run(ctx, ws.Write) })
	if err := c.send(ctx, &v1.GatewayMessage{Msg: &v1.GatewayMessage_Welcome{Welcome: &v1.Welcome{
		NodeId: nc.NodeID, Label: nc.Label, DispatchSelection: nc.DispatchSelection,
	}}}); err != nil {
		return
	}
	handshakeDone()
	var handle func(*v1.NodeMessage) bool
	var channelDone <-chan struct{}
	if g.Channel != nil {
		cc = g.Channel.Open(ctx, channel.Identity{BusinessLine: nc.BusinessLine, EndUser: nc.EndUser,
			DeviceID: nc.NodeID, Label: nc.Label, Kind: first.GetHello().GetKind(),
			AuthzVersion: nc.AuthzVersion, Claims: nc.Claims},
			func(m *v1.GatewayMessage) error { return c.send(ctx, m) })
		handle, channelDone = cc.Handle, cc.Done()
	}

	errc := make(chan error, 4)
	if !nc.Expires.IsZero() {
		// 令牌到期即断开，SDK 取新令牌重连。
		t := time.NewTimer(time.Until(nc.Expires))
		defer t.Stop()
		pumps.Go(func() {
			select {
			case <-t.C:
				_ = ws.Close(websocket.StatusPolicyViolation, "token expired")
				errc <- errors.New("token expired")
			case <-ctx.Done():
			}
		})
	}
	if !nc.ClientOnly {
		pumps.Go(func() { errc <- g.deliver(ctx, c, nc) })
	}
	pumps.Go(func() { errc <- g.receive(ctx, c, nc, handle) })
	pumps.Go(func() { errc <- g.keepalive(ctx, ws) })
	select {
	case err = <-errc:
	case <-c.writer.done:
		err = c.writer.err
	case <-channelDone:
		err = ctx.Err()
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		g.log().Info("node connection closed", "err_code", tracing.ErrorCode(err))
	}
}

// 同一连接上可重投新序号。撤回按调用去重，每个调用只发一次 Cancel。
func (g *Gateway) deliver(ctx context.Context, c *conn, nc *node.Conn) error {
	for {
		pending, version, err := g.Hub.Inbox.PendingItems(ctx, nc.EndUser, nc.NodeID)
		if err != nil {
			return err
		}
		live := map[string]bool{}
		for _, item := range pending {
			id, _, ok := node.InboxItemMeta(item)
			if !ok {
				return node.ErrUnsupportedPayload
			}
			live[id] = true
			var epoch, number uint64
			inv := item.GetInvoke()
			if d := inv.GetDispatch(); d != nil {
				if nc.DispatchSelection.GetVersion() != 1 {
					g.log().Warn("controlled delivery skipped: protocol not negotiated")
					continue
				}
				req := d.Request
				epoch, number = req.DispatchEpoch, req.DeliveryNo
			}
			if !c.deliveries.begin(id, epoch, number) {
				continue
			}
			if fs := item.GetForgetSession(); fs != nil {
				err = c.send(ctx, &v1.GatewayMessage{Msg: &v1.GatewayMessage_ForgetSession{ForgetSession: fs}})
			} else if inv.GetDispatch() != nil {
				err = c.send(ctx, &v1.GatewayMessage{Msg: &v1.GatewayMessage_Invoke{Invoke: inv}})
			} else {
				err = g.sendInvoke(ctx, c.send, inv)
			}
			if err != nil {
				return err
			}
		}
		for _, id := range c.deliveries.withdrawn(live) {
			if err := c.send(ctx, &v1.GatewayMessage{Msg: &v1.GatewayMessage_Cancel{Cancel: &v1.Cancel{CallId: id}}}); err != nil {
				return err
			}
		}
		if err := g.Hub.Inbox.Wait(ctx, nc.EndUser, nc.NodeID, version); err != nil {
			return err
		}
	}
}

func (g *Gateway) sendInvoke(ctx context.Context, send func(context.Context, *v1.GatewayMessage) error, inv *v1.DispatchInvoke) error {
	var span *tracing.Span
	if inv.GetExecId() != "" {
		span = g.Hub.Tracer.Start(tracing.NodeDeliver, tracing.Session(inv.GetSessionId()), tracing.Exec(inv.GetExecId()),
			tracing.Call(inv.GetCallId()))
	}
	err := send(ctx, &v1.GatewayMessage{Msg: &v1.GatewayMessage_Invoke{Invoke: inv}})
	switch {
	case err == nil:
		span.End(tracing.OK)
	case errors.Is(err, context.Canceled):
		span.End(tracing.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		span.End(tracing.Timeout)
	default:
		span.End(tracing.Error)
	}
	return err
}

var errInvalidCheck = errors.New("invalid execution check")

func (g *Gateway) executionChecked(ctx context.Context, nc *node.Conn, req *v1.ExecutionCheckRequest, invalid bool) *v1.GatewayMessage {
	resp := &v1.ExecutionCheckResponse{RequestId: req.GetRequestId(), RejectionCode: "check_unavailable"}
	if invalid {
		resp.RejectionCode = "invalid_request"
	} else if !nc.ClientOnly && g.CheckExecution != nil {
		if checked, err := g.CheckExecution(ctx, nc, req); err == nil && checked != nil {
			resp = checked
		}
	}
	return &v1.GatewayMessage{Msg: &v1.GatewayMessage_ExecutionChecked{ExecutionChecked: resp}}
}

func (g *Gateway) receive(ctx context.Context, c *conn, nc *node.Conn, handle func(*v1.NodeMessage) bool) error {
	for {
		m, err := c.read(ctx)
		if req := m.GetExecutionCheck(); req != nil && (err == nil || errors.Is(err, errInvalidCheck)) {
			if err := c.send(ctx, g.executionChecked(ctx, nc, req, err != nil)); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		if handle != nil && handle(m) {
			continue
		}
		if fa := m.GetForgetAck(); fa != nil && !nc.ClientOnly && fa.GetCallId() != "" {
			c.deliveries.answer(fa.GetCallId(), 0, 0)
			if err := g.Hub.AckForget(ctx, nc.EndUser, nc.NodeID, fa.GetCallId()); err != nil {
				return err
			}
			continue
		}
		res := m.GetResult()
		if res == nil || nc.ClientOnly {
			continue
		}
		if res.GetDispatchBinding() != nil && nc.DispatchSelection.GetVersion() != 1 {
			return node.ErrConflict
		}
		binding := res.GetDispatchBinding()
		c.deliveries.answer(res.GetCallId(), binding.GetDispatchEpoch(), binding.GetDeliveryNo())
		nodeID := nc.NodeID
		if err := g.Hub.Result(ctx, nc.EndUser, nodeID, res); err != nil {
			// 未确认的结果会在重连后因重新投递而再次返回。
			return err
		}
		if err := c.send(ctx, &v1.GatewayMessage{Msg: &v1.GatewayMessage_ResultAck{ResultAck: &v1.ResultAck{CallId: res.GetCallId()}}}); err != nil {
			return err
		}
	}
}

func (g *Gateway) keepalive(ctx context.Context, ws *websocket.Conn) error {
	interval := g.PingInterval
	if interval == 0 {
		interval = 20 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			pctx, cancel := context.WithTimeout(ctx, interval)
			err := ws.Ping(pctx)
			cancel()
			if err != nil {
				return err
			}
		}
	}
}

func nodeCloseReason(err error) string {
	switch tracing.ErrorCode(err) {
	case "unauthorized":
		return "unauthorized"
	case "invalid":
		return "invalid_hello"
	default:
		return "node_rejected"
	}
}
