package nodesdk

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const Version = "0.1.0"

// writeTimeout 是一次写入的上限：超过它的写入关闭连接并重连。
const writeTimeout = 15 * time.Second

type Config struct {
	// Controlled enables verified dispatch and blocks legacy calls by default.
	Controlled *ControlledConfig
	// URL is the gateway WebSocket URL, e.g. ws://127.0.0.1:8080/v2/connect.
	URL string
	// NodeID must be persisted on the device and remain stable across restarts.
	NodeID string
	// TokenSource returns a user token issued by the business line on each connection attempt.
	// When a token expires, the gateway closes the connection and the SDK reconnects to fetch a fresh token.
	// Host apps typically obtain tokens from their own backend service.
	TokenSource TokenSource
	// Token is a static token used only when TokenSource is nil (for development).
	Token        string
	BusinessLine string
	EndUser      string
	Label        string
	Kind         string
	HostApp      string
	// RenderedSampleAck should only be enabled when the host can read actual consumed source-sample watermarks from the player.
	RenderedSampleAck bool
	// PushPlatform and PushToken register this device for push notifications (pending approvals, questions, and finished background tasks).
	// PushToken is called on each connection attempt; if nil or returning empty, push registration is skipped. Rotated tokens apply on the next reconnect.
	PushPlatform string
	PushToken    func() string
	// Executor, when nil, connects in session-client-only mode without registering as a Node (Hello.client_only).
	Executor *Executor
	Logger   *slog.Logger
	// OnConnected is called with the gateway-assigned label after each successful connection.
	OnConnected func(label string)
	// LedgerRetention specifies how long ledger records are retained, defaulting to DefaultLedgerRetention (7 days).
	// The SDK prunes expired records hourly.
	LedgerRetention time.Duration
}

type Client struct {
	cfg      Config
	sessions sessions
}

func NewClient(cfg Config) *Client {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	c := &Client{cfg: cfg}
	c.sessions.init()
	return c
}

// Run maintains the gateway connection, reconnecting with exponential backoff until ctx is canceled, and periodically prunes the ledger.
func (c *Client) Run(ctx context.Context) error {
	if c.cfg.Executor != nil {
		go c.pruneLoop(ctx)
	}
	backoff := 500 * time.Millisecond
	for {
		connected, err := c.session(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if connected {
			backoff = 500 * time.Millisecond
		}
		// 网关忙（503）时按它给出的 Retry-After 等待：重连风暴中让出握手名额（服务端已加了抖动）。
		wait := backoff + time.Duration(rand.Int64N(int64(backoff/2)))
		var busy *busyError
		if errors.As(err, &busy) {
			wait = max(wait, busy.retryAfter)
		}
		// 错误、标签与调用参数来自远端或宿主。日志只记录固定分类与重试间隔。
		kind := "handshake"
		switch {
		case busy != nil:
			kind = "busy"
		case errors.Is(err, errNodeToken):
			kind = "credentials"
		case connected:
			kind = "disconnected"
		}
		c.cfg.Logger.Warn("node connection lost", "kind", kind, "retry_in", wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

// busyError 是网关以 503 拒绝握手（同时进行的握手过多）。
type busyError struct {
	retryAfter time.Duration
	err        error
}

func (e *busyError) Error() string {
	return fmt.Sprintf("gateway busy, retry after %s: %v", e.retryAfter, e.err)
}
func (e *busyError) Unwrap() error { return e.err }

var errNodeToken = errors.New("node credentials unavailable")

// session 处理一条连接直到断开；返回是否曾成功握手。
func (c *Client) session(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	token, err := tokenOf(ctx, c.cfg.TokenSource, c.cfg.Token)
	if err != nil {
		return false, errNodeToken
	}
	conn, resp, err := websocket.Dial(ctx, c.cfg.URL, nil)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusServiceUnavailable {
			if n, perr := strconv.Atoi(resp.Header.Get("Retry-After")); perr == nil && n > 0 {
				return false, &busyError{retryAfter: time.Duration(n) * time.Second, err: err}
			}
		}
		return false, err
	}
	defer conn.CloseNow()
	conn.SetReadLimit(16 << 20)

	var wmu sync.Mutex
	// send 写一条消息。每次写入有上限（writeTimeout），rctx 结束时也放弃：写入卡住（网络黑洞、对端不读）时，
	// 超时会关闭连接并触发重连，而不是让调用方无限期阻塞。
	send := func(rctx context.Context, m *v2.NodeMessage) error {
		b, err := proto.Marshal(m)
		if err != nil {
			return err
		}
		wmu.Lock()
		defer wmu.Unlock()
		if err := rctx.Err(); err != nil {
			return err
		}
		wctx, cancel := context.WithTimeout(ctx, writeTimeout)
		defer cancel()
		stop := context.AfterFunc(rctx, cancel)
		defer stop()
		return conn.Write(wctx, websocket.MessageBinary, b)
	}

	hello := &v2.Hello{
		NodeId: c.cfg.NodeID, Token: token, BusinessLine: c.cfg.BusinessLine, EndUser: c.cfg.EndUser,
		Label: c.cfg.Label, Kind: c.cfg.Kind, HostApp: c.cfg.HostApp, SdkVersion: Version,
		StreamFeatures: streamOffer(c.cfg.RenderedSampleAck),
	}
	if c.cfg.PushToken != nil {
		hello.PushPlatform, hello.PushToken = c.cfg.PushPlatform, c.cfg.PushToken()
	}
	if c.cfg.Executor == nil {
		hello.ClientOnly = true
	} else {
		hello.Capabilities = c.cfg.Executor.Specs()
		if cfg := c.cfg.Controlled; cfg != nil && (cfg.Verifier != nil || cfg.JWKS != nil) {
			hello.DispatchFeatures = &v2.DispatchFeatures{SupportedVersions: []uint32{1}, ApprovalProof: true, ExecutionProof: true, OnlineExecutionCheck: true}
		}
	}
	err = send(ctx, &v2.NodeMessage{Msg: &v2.NodeMessage_Hello{Hello: hello}})
	if err != nil {
		return false, err
	}
	first, err := c.read(ctx, conn)
	if err != nil {
		return false, err
	}
	w := first.GetWelcome()
	if w == nil {
		return false, fmt.Errorf("expected welcome, got %T", first.GetMsg())
	}
	checks := &wsChecker{send: send, waiters: make(map[string]chan *v2.ExecutionCheckResponse)}
	var controlled *ControlledConfig
	if sel := w.GetDispatchSelection(); hello.DispatchFeatures != nil && sel.GetVersion() == 1 && sel.ApprovalProof && sel.ExecutionProof && sel.OnlineExecutionCheck {
		cfg := *c.cfg.Controlled
		if cfg.Domain == "" {
			cfg.Domain = c.cfg.BusinessLine
		}
		if cfg.NodeID == "" {
			cfg.NodeID = c.cfg.NodeID
		}
		if cfg.NodeID != c.cfg.NodeID {
			return false, ErrControlledRejected
		}
		if err := cfg.checkKeyset(ctx, sel.KeysetSha256); err != nil {
			return false, err
		}
		cfg.Checker = checks
		controlled = &cfg
	}
	c.cfg.Logger.Info("node connected")
	if c.cfg.OnConnected != nil {
		c.cfg.OnConnected(w.GetLabel())
	}
	// 重新订阅（带上各自最后收到的 seq 续传），并让等待连接的请求发出。
	if err := c.sessions.attach(send, intersectStreamFeatures(hello.GetStreamFeatures(), w.GetStreamFeatures())); err != nil {
		return true, err
	}
	defer c.sessions.detach()
	defer cancel() // 先终止本连接的复核等待，再清理订阅。

	for {
		m, err := c.read(ctx, conn)
		if err != nil {
			return true, err
		}
		if c.sessions.handle(m) {
			continue
		}
		switch m := m.GetMsg().(type) {
		case *v2.GatewayMessage_ExecutionChecked:
			checks.resolve(m.ExecutionChecked)
		case *v2.GatewayMessage_ControlledInvoke:
			if controlled == nil {
				continue
			}
			go func(call *v2.ControlledInvoke) {
				res, err := c.cfg.Executor.executeControlled(ctx, call, *controlled)
				if err == nil && res != nil {
					_ = send(ctx, &v2.NodeMessage{Msg: &v2.NodeMessage_Result{Result: res}})
				}
			}(m.ControlledInvoke)
		case *v2.GatewayMessage_ForgetSession:
			if c.cfg.Executor == nil || m.ForgetSession.GetCallId() == "" || m.ForgetSession.GetSessionId() == "" {
				continue
			}
			go func(fs *v2.ForgetSession) {
				if err := c.cfg.Executor.Forget(fs.GetSessionId()); err != nil {
					c.cfg.Logger.Error("forget session failed")
					return
				}
				_ = send(ctx, &v2.NodeMessage{Msg: &v2.NodeMessage_ForgetAck{ForgetAck: &v2.ForgetSessionAck{CallId: fs.GetCallId()}}})
			}(m.ForgetSession)
		case *v2.GatewayMessage_Invoke:
			if c.cfg.Executor == nil || c.cfg.Controlled != nil {
				continue
			}
			go func(inv *v2.Invoke) {
				res, err := c.cfg.Executor.Execute(ctx, inv)
				if err != nil || res == nil {
					if err != nil && !errors.Is(err, context.Canceled) {
						c.cfg.Logger.Error("execute failed", "identity_conflict", errors.Is(err, ErrCallConflict))
					}
					return
				}
				_ = send(ctx, &v2.NodeMessage{Msg: &v2.NodeMessage_Result{Result: res}})
			}(m.Invoke)
		case *v2.GatewayMessage_Cancel:
			if c.cfg.Executor != nil {
				c.cfg.Executor.Cancel(m.Cancel.GetCallId())
			}
		case *v2.GatewayMessage_ResultAck:
			// 结果已持久化；Ledger 中的记录保留用于去重。
		}
	}
}

func (c *Client) read(ctx context.Context, conn *websocket.Conn) (*v2.GatewayMessage, error) {
	_, b, err := conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	m := &v2.GatewayMessage{}
	if err := proto.Unmarshal(b, m); err != nil {
		return nil, err
	}
	if (m.GetInvoke() != nil || m.GetForgetSession() != nil) && c.cfg.Controlled != nil {
		// 禁止用追加裸调用或清除指令覆盖同帧的受控分支。
		if _, _, n := protowire.ConsumeField(b); n != len(b) {
			return nil, ErrControlledRejected
		}
	}
	if m.GetControlledInvoke() != nil || m.GetExecutionChecked() != nil {
		// 原始帧只允许一个分支，避免宽松解码覆盖单值字段或合并 oneof。
		_, typ, n := protowire.ConsumeTag(b)
		if n < 0 || typ != protowire.BytesType {
			return nil, ErrControlledRejected
		}
		raw, size := protowire.ConsumeBytes(b[n:])
		if size < 0 || n+size != len(b) {
			return nil, ErrControlledRejected
		}
		if m.GetControlledInvoke() != nil {
			// 将原始 ControlledInvoke 放入 InboxItem 的第 2 个字段，复用严格解码器。
			frame := protowire.AppendBytes(protowire.AppendTag(nil, 2, protowire.BytesType), raw)
			if _, err := v2.DecodeInboxItemProto(frame); err != nil {
				return nil, ErrControlledRejected
			}
		} else if _, err := v2.DecodeExecutionCheckResponseProto(raw); err != nil {
			return nil, ErrControlledRejected
		}
	}
	return m, nil
}

// pruneLoop 每小时清理一次超过保留期的账本记录：调用结果可能含有个人数据，不应在设备上长期留存。
func (c *Client) pruneLoop(ctx context.Context) {
	retention := c.cfg.LedgerRetention
	if retention <= 0 {
		retention = DefaultLedgerRetention
	}
	t := time.NewTicker(time.Hour)
	defer t.Stop()
	for {
		if err := c.cfg.Executor.Prune(time.Now().Add(-retention)); err != nil {
			c.cfg.Logger.Warn("ledger prune failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// 每条连接独享等待表。传入的调用上下文派生自该连接，断线立即取消。
type wsChecker struct {
	send    func(context.Context, *v2.NodeMessage) error
	mu      sync.Mutex
	waiters map[string]chan *v2.ExecutionCheckResponse
}

func (w *wsChecker) CheckExecution(ctx context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	ch := make(chan *v2.ExecutionCheckResponse, 1)
	w.mu.Lock()
	if w.waiters[req.RequestId] != nil {
		w.mu.Unlock()
		return nil, ErrControlledRejected
	}
	w.waiters[req.RequestId] = ch
	w.mu.Unlock()
	defer func() { w.mu.Lock(); delete(w.waiters, req.RequestId); w.mu.Unlock() }()
	if err := w.send(ctx, &v2.NodeMessage{Msg: &v2.NodeMessage_ExecutionCheck{ExecutionCheck: req}}); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case resp := <-ch:
		return resp, nil
	}
}

func (w *wsChecker) resolve(resp *v2.ExecutionCheckResponse) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case w.waiters[resp.GetRequestId()] <- resp:
	default:
	}
}

// Welcome 只能触发预配来源刷新，不能改变信任根。
func (cfg ControlledConfig) checkKeyset(ctx context.Context, fp string) error {
	if fp == "" {
		return nil
	}
	if cfg.JWKS != nil {
		if cfg.JWKS.KeysetSHA256() != fp {
			if err := cfg.JWKS.Refresh(ctx); err != nil || cfg.JWKS.KeysetSHA256() != fp {
				return ErrControlledRejected
			}
		}
	} else if snapshot, ok := cfg.Verifier.(interface{ KeysetSHA256() string }); ok && snapshot.KeysetSHA256() != fp {
		return ErrControlledRejected
	}
	return nil
}
