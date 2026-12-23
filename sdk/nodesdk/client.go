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
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const Version = "0.1.0"

// writeTimeout 是一次写入的上限：超过它的写入关闭连接并重连。
const writeTimeout = 15 * time.Second

type Config struct {
	// URL 是网关地址，如 ws://127.0.0.1:8080/v2/connect。
	URL string
	// NodeID 必须在设备上持久保存，跨重启不变。
	NodeID string
	// TokenSource 返回业务线签发的用户令牌，每次连接时调用；令牌到期时网关断开连接，
	// SDK 重连并重新取令牌（docs/guides/api.md）。HostApp 通常向自己的业务线服务端换取。
	TokenSource TokenSource
	// Token 是固定令牌，仅在 TokenSource 为空时使用（开发）。
	Token        string
	BusinessLine string
	EndUser      string
	Label        string
	Kind         string
	HostApp      string
	// RenderedSampleAck 只有宿主能从播放器读出真实消费的源采样水位时才开启。
	RenderedSampleAck bool
	// PushPlatform 与 PushToken 登记本设备接收提醒（待审批、待回答的提问、长任务结束）：PushToken 在每次连接时调用，
	// 返回该推送通道当前的设备令牌；为空或返回空串时不登记。令牌轮换后，下次连接即更新。
	PushPlatform string
	PushToken    func() string
	// Executor 为 nil 时连接只作会话客户端，不登记为 Node（Hello.client_only）。
	Executor *Executor
	Logger   *slog.Logger
	// OnConnected 在每次连接成功后调用，参数为网关分配的标签。
	OnConnected func(label string)
	// LedgerRetention 是账本记录的保留期，默认 DefaultLedgerRetention（7 天）；SDK 每小时清理一次过期记录。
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

// Run 保持与网关的连接，断开后以指数退避重连，直到 ctx 结束；期间定期按保留期清理账本。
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
		c.cfg.Logger.Warn("node connection lost", "err", err, "retry_in", wait)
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

// session 处理一条连接直到断开；返回是否曾成功握手。
func (c *Client) session(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	token, err := tokenOf(ctx, c.cfg.TokenSource, c.cfg.Token)
	if err != nil {
		return false, fmt.Errorf("token: %w", err)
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
	c.cfg.Logger.Info("node connected", "label", w.GetLabel())
	if c.cfg.OnConnected != nil {
		c.cfg.OnConnected(w.GetLabel())
	}
	// 重新订阅（带上各自最后收到的 seq 续传），并让等待连接的请求发出。
	if err := c.sessions.attach(send, intersectStreamFeatures(hello.GetStreamFeatures(), w.GetStreamFeatures())); err != nil {
		return true, err
	}
	defer c.sessions.detach()

	for {
		m, err := c.read(ctx, conn)
		if err != nil {
			return true, err
		}
		if c.sessions.handle(m) {
			continue
		}
		switch m := m.GetMsg().(type) {
		case *v2.GatewayMessage_Invoke:
			if c.cfg.Executor == nil {
				continue
			}
			go func(inv *v2.Invoke) {
				res, err := c.cfg.Executor.Execute(ctx, inv)
				if err != nil || res == nil {
					if err != nil && !errors.Is(err, context.Canceled) {
						c.cfg.Logger.Error("execute failed", "call", inv.GetCallId(), "err", err)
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
	return m, proto.Unmarshal(b, m)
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
			c.cfg.Logger.Warn("ledger prune failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
