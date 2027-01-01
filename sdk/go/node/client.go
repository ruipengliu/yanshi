package node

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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

const Version = "0.1.0"

// writeTimeout 是一次写入的上限：超过它的写入关闭连接并重连。
const writeTimeout = 15 * time.Second

type Config struct {
	// Controlled enables verified dispatch and blocks legacy calls by default.
	Controlled *ControlledConfig
	// URL is the gateway WebSocket URL, e.g. ws://127.0.0.1:8080/v1/connect.
	URL string
	// NodeID must be persisted on the device and remain stable across restarts.
	NodeID string
	// TokenSource returns a user token issued by the business line on each connection attempt.
	// When a token expires, the gateway closes the connection and the SDK reconnects to fetch a fresh token.
	TokenSource TokenSource
	// Token is a static token used only when TokenSource is nil (for development).
	Token        string
	BusinessLine string
	EndUser      string
	Label        string
	Kind         string
	HostApp      string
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
		wait := backoff + time.Duration(rand.Int64N(int64(backoff/2))) //nolint:gosec // G404: non-cryptographic reconnect backoff jitter
		var busy *busyError
		if errors.As(err, &busy) {
			wait = max(wait, busy.retryAfter)
		}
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

type busyError struct {
	retryAfter time.Duration
	err        error
}

func (e *busyError) Error() string {
	return fmt.Sprintf("gateway busy, retry after %s: %v", e.retryAfter, e.err)
}
func (e *busyError) Unwrap() error { return e.err }

var errNodeToken = errors.New("node credentials unavailable")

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
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(16 << 20)

	var wmu sync.Mutex
	send := func(rctx context.Context, m *v1.NodeMessage) error {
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

	hello := &v1.Hello{
		NodeId: c.cfg.NodeID, Token: token, BusinessLine: c.cfg.BusinessLine, EndUser: c.cfg.EndUser,
		Label: c.cfg.Label, Kind: c.cfg.Kind, HostApp: c.cfg.HostApp, SdkVersion: Version,
	}
	if c.cfg.Executor == nil {
		hello.ClientOnly = true
	} else {
		hello.Capabilities = c.cfg.Executor.Specs()
		if cfg := c.cfg.Controlled; cfg != nil && (cfg.Verifier != nil || cfg.JWKS != nil) {
			hello.DispatchFeatures = &v1.DispatchFeatures{SupportedVersions: []uint32{1}, ApprovalProof: true, ExecutionProof: true, OnlineExecutionCheck: true}
		}
	}
	err = send(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: hello}})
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
	checks := &wsChecker{send: send, waiters: make(map[string]chan *v1.ExecutionCheckResponse)}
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
	if err := c.sessions.attach(send); err != nil {
		return true, err
	}
	defer c.sessions.detach()
	defer cancel()

	for {
		m, err := c.read(ctx, conn)
		if err != nil {
			return true, err
		}
		if c.sessions.handle(m) {
			continue
		}
		switch m := m.GetMsg().(type) {
		case *v1.GatewayMessage_ExecutionChecked:
			checks.resolve(m.ExecutionChecked)
		case *v1.GatewayMessage_ForgetSession:
			if c.cfg.Executor == nil || m.ForgetSession.GetCallId() == "" || m.ForgetSession.GetSessionId() == "" {
				continue
			}
			go func(fs *v1.ForgetSession) {
				if err := c.cfg.Executor.Forget(fs.GetSessionId()); err != nil {
					c.cfg.Logger.Error("forget session failed")
					return
				}
				_ = send(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_ForgetAck{ForgetAck: &v1.ForgetSessionAck{CallId: fs.GetCallId()}}})
			}(m.ForgetSession)
		case *v1.GatewayMessage_Invoke:
			if m.Invoke.GetDispatch() != nil {
				if controlled == nil {
					continue
				}
				go func(call *v1.DispatchInvoke) {
					res, err := c.cfg.Executor.executeControlled(ctx, call, *controlled)
					if err == nil && res != nil {
						_ = send(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_Result{Result: res}})
					}
				}(m.Invoke)
				continue
			}
			if c.cfg.Executor == nil || c.cfg.Controlled != nil {
				continue
			}
			go func(inv *v1.DispatchInvoke) {
				res, err := c.cfg.Executor.Execute(ctx, inv)
				if err != nil || res == nil {
					if err != nil && !errors.Is(err, context.Canceled) {
						c.cfg.Logger.Error("execute failed", "identity_conflict", errors.Is(err, ErrCallConflict))
					}
					return
				}
				_ = send(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_Result{Result: res}})
			}(m.Invoke)
		case *v1.GatewayMessage_Cancel:
			if c.cfg.Executor != nil {
				c.cfg.Executor.Cancel(m.Cancel.GetCallId())
			}
		case *v1.GatewayMessage_ResultAck:
			// 结果已持久化；Ledger 中的记录保留用于去重。
		}
	}
}

func (c *Client) read(ctx context.Context, conn *websocket.Conn) (*v1.GatewayMessage, error) {
	_, b, err := conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	m := &v1.GatewayMessage{}
	if err := proto.Unmarshal(b, m); err != nil {
		return nil, err
	}
	if (m.GetInvoke() != nil || m.GetForgetSession() != nil) && c.cfg.Controlled != nil {
		if _, _, n := protowire.ConsumeField(b); n != len(b) {
			return nil, ErrControlledRejected
		}
	}
	if m.GetInvoke().GetDispatch() != nil || m.GetExecutionChecked() != nil {
		_, typ, n := protowire.ConsumeTag(b)
		if n < 0 || typ != protowire.BytesType {
			return nil, ErrControlledRejected
		}
		raw, size := protowire.ConsumeBytes(b[n:])
		if size < 0 || n+size != len(b) {
			return nil, ErrControlledRejected
		}
		if m.GetInvoke().GetDispatch() != nil {
			frame := protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), raw)
			if _, err := v1.DecodeInboxItemProto(frame); err != nil {
				return nil, ErrControlledRejected
			}
		} else if _, err := v1.DecodeExecutionCheckResponseProto(raw); err != nil {
			return nil, ErrControlledRejected
		}
	}
	return m, nil
}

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

type wsChecker struct {
	send    func(context.Context, *v1.NodeMessage) error
	mu      sync.Mutex
	waiters map[string]chan *v1.ExecutionCheckResponse
}

func (w *wsChecker) CheckExecution(ctx context.Context, req *v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	ch := make(chan *v1.ExecutionCheckResponse, 1)
	w.mu.Lock()
	if w.waiters[req.RequestId] != nil {
		w.mu.Unlock()
		return nil, ErrControlledRejected
	}
	w.waiters[req.RequestId] = ch
	w.mu.Unlock()
	defer func() { w.mu.Lock(); delete(w.waiters, req.RequestId); w.mu.Unlock() }()
	if err := w.send(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_ExecutionCheck{ExecutionCheck: req}}); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case resp := <-ch:
		return resp, nil
	}
}

func (w *wsChecker) resolve(resp *v1.ExecutionCheckResponse) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case w.waiters[resp.GetRequestId()] <- resp:
	default:
	}
}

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
