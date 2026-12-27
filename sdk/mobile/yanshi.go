// Package yanshi provides mobile bindings for the Go SDK (sdk/nodesdk).
// Use `make mobile` (gomobile bind) to generate an iOS xcframework and Android AAR.
//
// Because gomobile can only pass primitive types, []byte, struct pointers, and interfaces across languages:
//   - Protocol messages (Event, LiveDelta, Presence, ClientRequest / ClientResponse, CapabilitySpec,
//     Invoke / InvokeResult, ContentBlock) are passed as serialized protobuf bytes, encoded and decoded
//     on the native side using types generated from proto/ via swift-protobuf or protobuf-javalite.
//   - Callbacks are native-implemented interfaces invoked on SDK goroutines rather than the main thread;
//     dispatch back to the main thread before updating UI.
//   - Blocking methods (Request, UploadArtifact) should be called on a background thread.
//
// Semantics match nodesdk: automatic reconnection with seq-based subscription resumption,
// automatic retry for submissions with an input ID after disconnects, and call_id-deduplicated execution.
package yanshi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// Config configures a mobile client connection.
type Config struct {
	// JWKSURL is the trusted HTTPS endpoint for rotating kernel verification keys.
	JWKSURL string
	// TrustedJWKSJSON pins a public key snapshot when JWKSURL is empty.
	TrustedJWKSJSON string
	// Audience defaults to "node". BusinessLine identifies the trusted proof domain.
	Audience string
	// URL is the gateway WebSocket endpoint, e.g. wss://example.com/v2/connect.
	URL string
	// NodeID identifies this device and must be persisted across restarts.
	NodeID string
	// Token is a static token used only when TokenSource is nil (for development).
	Token        string
	BusinessLine string
	EndUser      string
	Label        string
	// Kind is the device kind, e.g. "phone".
	Kind    string
	HostApp string
	// RenderedSampleAck should only be enabled when the native player can report actual sample consumption watermarks.
	RenderedSampleAck bool
	// PushPlatform is the push notification channel (e.g. "apns" or "fcm"); tokens are supplied by PushTokenSource.
	PushPlatform string
	// LedgerDir is the private application directory storing the invocation ledger. Required when capabilities
	// are declared so side-effecting calls are not re-executed after an app restart.
	LedgerDir string
}

// TokenSource returns a user token issued by the business line. Called on every connection attempt
// from a background thread, so it may block while refreshing.
// Return an empty string if temporarily unavailable; the attempt is aborted and retried with backoff.
// (No error return is used because gomobile does not generate idiomatic Swift throws for string-returning methods.)
type TokenSource interface {
	Token() string
}

// ErrNoToken indicates that TokenSource returned an empty string.
var ErrNoToken = errors.New("yanshi: token source returned no token")

func tokenFrom(src TokenSource) (string, error) {
	if t := src.Token(); t != "" {
		return t, nil
	}
	return "", ErrNoToken
}

// PushTokenSource returns the current device push token. Called on every connection attempt;
// returning an empty string skips push registration.
type PushTokenSource interface {
	PushToken() string
}

// ConnectionObserver receives the label assigned by the gateway after each successful connection.
type ConnectionObserver interface {
	OnConnected(label string)
}

// CapabilityHandler executes a single invocation. invoke is a serialized yanshi.v2.Invoke
// (containing session_id, call_id, and arguments_json). Return a serialized yanshi.v2.InvokeResult;
// the SDK binds the original call ID and preserves tri-state outcome knowledge. Returning an error marks the outcome as unknown.
//
// Each call_id is executed at most once (deduplicated via the ledger). On cancellation, the SDK stops
// waiting for the result, though it cannot forcibly abort running native code.
type CapabilityHandler interface {
	Execute(invoke []byte) ([]byte, error)
}

// SessionHandler receives messages for a subscription as serialized yanshi.v2.Event, LiveDelta, or Presence bytes.
// Callbacks are invoked serially in arrival order on the connection's receive goroutine and must not block.
type SessionHandler interface {
	OnEvent(event []byte)
	// OnDelta receives a live output delta; replace the draft on snapshot and discard any uncommitted draft on end.
	OnDelta(delta []byte)
	// OnPresence receives the full list of present devices once upon subscription and on each subsequent change.
	OnPresence(presence []byte)
	// OnEnded is called when the gateway terminates the subscription: "not_found", "deleted", "limit", or "error" (resubscribable).
	OnEnded(reason string)
}

// Client maintains a single connection to the gateway, acting as a session client and (when capabilities are declared) a Node.
type Client struct {
	cfg Config

	mu       sync.Mutex
	tokens   TokenSource
	push     PushTokenSource
	observer ConnectionObserver
	caps     []nodesdk.Capability
	c        *nodesdk.Client
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
}

// NewClient creates a Client. Configure callbacks and capabilities before calling Start.
func NewClient(cfg *Config) *Client {
	return &Client{cfg: *cfg}
}

func (c *Client) SetTokenSource(source TokenSource) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tokens = source
}

func (c *Client) SetPushTokenSource(source PushTokenSource) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.push = source
}

func (c *Client) SetObserver(observer ConnectionObserver) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.observer = observer
}

// ErrStarted indicates that the client has already been started; capabilities must be added before Start.
var ErrStarted = errors.New("yanshi: client already started")

// ErrNotStarted indicates that the client has not been started or has stopped.
var ErrNotStarted = errors.New("yanshi: client not started")

// AddCapability registers a local capability using a serialized yanshi.v2.CapabilitySpec. Must be called before Start.
func (c *Client) AddCapability(spec []byte, handler CapabilityHandler) error {
	s := &v2.CapabilitySpec{}
	if err := proto.Unmarshal(spec, s); err != nil {
		return fmt.Errorf("yanshi: capability spec: %w", err)
	}
	if s.GetName() == "" {
		return errors.New("yanshi: capability spec: name is required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.c != nil {
		return ErrStarted
	}
	c.caps = append(c.caps, nodesdk.Capability{Spec: s, Handler: bridge(handler)})
	return nil
}

func bridge(h CapabilityHandler) nodesdk.Handler {
	return func(ctx context.Context, _ string) ([]*v2.ContentBlock, error) {
		inv, err := proto.Marshal(nodesdk.Invocation(ctx))
		if err != nil {
			return nil, err
		}
		// 原生代码不可中止：在单独的 goroutine 中执行，取消时不再等待。
		type outcome struct {
			b   []byte
			err error
		}
		ch := make(chan outcome, 1)
		go func() {
			defer func() {
				if recover() != nil {
					ch <- outcome{err: errors.New("native handler panicked")}
				}
			}()
			b, err := h.Execute(inv)
			ch <- outcome{b, err}
		}()
		var o outcome
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case o = <-ch:
		}
		if o.err != nil {
			return nil, o.err
		}
		res := &v2.InvokeResult{}
		if err := proto.Unmarshal(o.b, res); err != nil {
			return nil, fmt.Errorf("capability returned an invalid InvokeResult: %w", err)
		}
		// 旧端只有带正文的成功可以确认。显式状态与错误标志矛盾时保留未知。
		switch res.GetOutcomeKnowledge() {
		case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:
			if res.IsError {
				return res.Content, nodesdk.ErrFailedConfirmed
			}
		case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:
			if !res.IsError {
				return res.Content, nil
			}
		default:
			if res.OutcomeKnowledge == nil && !res.IsError && len(res.Content) > 0 {
				return res.Content, nil
			}
		}
		return res.Content, errors.New("capability outcome unknown")
	}
}

// Start connects to the gateway and reconnects with exponential backoff until Stop is called.
func (c *Client) Start() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.c != nil {
		return ErrStarted
	}
	cfg := nodesdk.Config{URL: c.cfg.URL, NodeID: c.cfg.NodeID, Token: c.cfg.Token, BusinessLine: c.cfg.BusinessLine,
		EndUser: c.cfg.EndUser, Label: c.cfg.Label, Kind: c.cfg.Kind, HostApp: c.cfg.HostApp, PushPlatform: c.cfg.PushPlatform,
		RenderedSampleAck: c.cfg.RenderedSampleAck}
	if c.cfg.JWKSURL != "" || c.cfg.TrustedJWKSJSON != "" {
		controlled := &nodesdk.ControlledConfig{Domain: c.cfg.BusinessLine, NodeID: c.cfg.NodeID, Audience: c.cfg.Audience}
		if c.cfg.TrustedJWKSJSON != "" {
			var set adapter.JWKS
			dec := json.NewDecoder(bytes.NewBufferString(c.cfg.TrustedJWKSJSON))
			dec.DisallowUnknownFields()
			if !json.Valid([]byte(c.cfg.TrustedJWKSJSON)) || dec.Decode(&set) != nil || len(set.Keys) == 0 {
				return errors.New("yanshi: invalid TrustedJWKSJSON")
			}
			verifier, err := adapter.NewVerifierFromJWKS(nil, 0, set)
			if err != nil {
				return err
			}
			controlled.Verifier = verifier
		}
		if c.cfg.JWKSURL != "" {
			u, err := url.Parse(c.cfg.JWKSURL)
			if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil {
				return errors.New("yanshi: expected trusted HTTPS JWKSURL")
			}
			client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
			controlled.JWKS = adapter.NewJWKSVerifier(c.cfg.JWKSURL, client, nil, 0)
		}
		cfg.Controlled = controlled
	}
	if src := c.tokens; src != nil {
		cfg.TokenSource = func(context.Context) (string, error) { return tokenFrom(src) }
	}
	if src := c.push; src != nil {
		cfg.PushToken = src.PushToken
	}
	if o := c.observer; o != nil {
		cfg.OnConnected = o.OnConnected
	}
	if len(c.caps) > 0 {
		if c.cfg.LedgerDir == "" {
			return errors.New("yanshi: LedgerDir is required when capabilities are declared")
		}
		cfg.Executor = nodesdk.NewExecutor(nodesdk.FileLedger{Dir: c.cfg.LedgerDir}, c.caps...)
	}
	c.c = nodesdk.NewClient(cfg)
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.done = make(chan struct{})
	go func(nc *nodesdk.Client, ctx context.Context, done chan struct{}) {
		defer close(done)
		_ = nc.Run(ctx)
	}(c.c, c.ctx, c.done)
	return nil
}

// Stop closes the connection and waits for background goroutines to exit, failing in-flight requests.
// A stopped client cannot be restarted.
func (c *Client) Stop() {
	c.mu.Lock()
	cancel, done := c.cancel, c.done
	c.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

func (c *Client) client() (*nodesdk.Client, context.Context, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.c == nil {
		return nil, nil, ErrNotStarted
	}
	return c.c, c.ctx, nil
}

// Subscription represents an active session subscription; call Cancel to end it.
type Subscription struct{ cancel func() }

func (s *Subscription) Cancel() { s.cancel() }

// Subscribe subscribes to events with seq greater than afterSeq and subsequent live deltas for sessionID.
// If disconnected, it subscribes automatically once connected and resumes from the last received seq on reconnect.
// Re-subscribing to the same session replaces the previous subscription.
func (c *Client) Subscribe(sessionID string, afterSeq int64, handler SessionHandler) (*Subscription, error) {
	return c.SubscribeStreams(sessionID, afterSeq, handler, nil)
}

// SubscribeStreams behaves like Subscribe and also delivers text stream cancellation signals to streams.
func (c *Client) SubscribeStreams(sessionID string, afterSeq int64, handler SessionHandler, streams StreamCancellationHandler) (*Subscription, error) {
	nc, _, err := c.client()
	if err != nil {
		return nil, err
	}
	if afterSeq < 0 {
		afterSeq = 0
	}
	return &Subscription{cancel: nc.Subscribe(sessionID, uint64(afterSeq), sessionHandler{handler, streams})}, nil
}

// StreamCancellationHandler receives serialized yanshi.v2.StreamCancelled messages.
type StreamCancellationHandler interface {
	OnStreamCancelled(cancel []byte)
}

type sessionHandler struct {
	h       SessionHandler
	streams StreamCancellationHandler
}

func (s sessionHandler) OnStreamCancelled(cancel *v2.StreamCancelled) {
	if s.streams != nil {
		s.streams.OnStreamCancelled(marshal(cancel))
	}
}

func marshal(m proto.Message) []byte {
	b, _ := proto.Marshal(m)
	return b
}

func (s sessionHandler) OnEvent(e *v2.Event)       { s.h.OnEvent(marshal(e)) }
func (s sessionHandler) OnDelta(d *v2.LiveDelta)   { s.h.OnDelta(marshal(d)) }
func (s sessionHandler) OnPresence(p *v2.Presence) { s.h.OnPresence(marshal(p)) }
func (s sessionHandler) OnEnded(reason string)     { s.h.OnEnded(reason) }

// 实现 PresenceHandler，网关的在场列表才会转给原生侧。
var _ nodesdk.PresenceHandler = sessionHandler{}

// SetActivity reports this device's state within a subscribed session: focused indicates the session is in the
// foreground (suppressing push notifications while viewed), and typing indicates active input (expires after 10s on the gateway).
func (c *Client) SetActivity(sessionID string, focused, typing bool) {
	if nc, _, err := c.client(); err == nil {
		nc.SetActivity(sessionID, focused, typing)
	}
}

// Request sends a serialized yanshi.v2.ClientRequest and returns a serialized yanshi.v2.ClientResponse.
// request_id is populated by the SDK. Waits for a connection if currently disconnected.
//
// Gateway rejections are returned in the response's error field (code maps to HTTP status classes) with a nil Go error.
// A non-nil error means no response was received: timeout (timeoutMillis > 0), client stopped, or disconnect with unknown outcome.
// Submissions with an input_id are retried with the same ID after disconnects and deduplicated by the gateway's durable acceptance log.
// Session creation accepts an optional idempotency_key (generated automatically if empty) and retries with the same key on reconnect.
func (c *Client) Request(request []byte, timeoutMillis int64) ([]byte, error) {
	nc, ctx, err := c.client()
	if err != nil {
		return nil, err
	}
	req := &v2.ClientRequest{}
	if err := proto.Unmarshal(request, req); err != nil {
		return nil, fmt.Errorf("yanshi: request: %w", err)
	}
	if timeoutMillis > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(timeoutMillis)*time.Millisecond)
		defer cancel()
	}
	var resp *v2.ClientResponse
	if in := req.GetSubmit(); in != nil {
		resp, err = nc.SubmitInput(ctx, in)
	} else {
		if create := req.GetCreateSession(); create != nil && create.GetIdempotencyKey() == "" {
			create.IdempotencyKey = NewInputID()
		}
		resp, err = nc.Request(ctx, req)
	}
	var re *nodesdk.RequestError
	if errors.As(err, &re) {
		resp, err = &v2.ClientResponse{RequestId: req.GetRequestId(), Error: &v2.ClientError{Code: re.Code, Message: re.Message}}, nil
		if !re.RetryAt.IsZero() {
			resp.Error.RetryAt = timestamppb.New(re.RetryAt)
		}
	}
	if err != nil {
		return nil, err
	}
	return proto.Marshal(resp)
}

// SubmitText submits a text message with a fresh input ID (retried automatically on disconnect) and returns a serialized ClientResponse.
func (c *Client) SubmitText(sessionID, text string, timeoutMillis int64) ([]byte, error) {
	req, err := proto.Marshal(&v2.ClientRequest{Op: &v2.ClientRequest_Submit{Submit: &v2.SubmitInput{
		SessionId: sessionID, InputId: NewInputID(),
		Input: []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: text}}}}}}})
	if err != nil {
		return nil, err
	}
	return c.Request(req, timeoutMillis)
}

// CancelEffect requests cancellation of a pending or dispatched effect and returns a serialized ClientResponse.
func (c *Client) CancelEffect(sessionID, effectID string, timeoutMillis int64) ([]byte, error) {
	req, err := proto.Marshal(&v2.ClientRequest{Op: &v2.ClientRequest_CancelEffect{CancelEffect: &v2.CancelEffect{
		SessionId: sessionID, EffectId: effectID}}})
	if err != nil {
		return nil, err
	}
	return c.Request(req, timeoutMillis)
}

// RespondInteraction submits a user JSON response to a generic interaction and returns a serialized ClientResponse.
func (c *Client) RespondInteraction(sessionID, interactionID, responseID string, payloadJSON []byte, timeoutMillis int64) ([]byte, error) {
	req, err := proto.Marshal(&v2.ClientRequest{Op: &v2.ClientRequest_RespondInteraction{RespondInteraction: &v2.RespondInteraction{
		SessionId: sessionID, InteractionId: interactionID, ResponseId: responseID, PayloadJson: payloadJSON}}})
	if err != nil {
		return nil, err
	}
	return c.Request(req, timeoutMillis)
}

// NewInputID generates a random input ID. Persist it and pass it in SubmitInput.input_id to retry across app restarts.
func NewInputID() string { return nodesdk.NewInputID() }

// UploadArtifact uploads data as an artifact belonging to sessionID and returns a serialized yanshi.v2.ContentBlock
// (Media referencing artifact://) suitable for invocation results or inputs. Typically called from CapabilityHandler using Invoke.session_id.
func (c *Client) UploadArtifact(sessionID, name, mimeType string, data []byte) ([]byte, error) {
	_, ctx, err := c.client()
	if err != nil {
		return nil, err
	}
	base, err := nodesdk.APIBaseFromGateway(c.cfg.URL)
	if err != nil {
		return nil, err
	}
	arts := &kernel.Client{BaseURL: base}
	c.mu.Lock()
	src, fixed := c.tokens, c.cfg.Token
	c.mu.Unlock()
	arts.Token = fixed
	if src != nil {
		arts.TokenSource = func(context.Context) (string, error) { return tokenFrom(src) }
	}
	b, err := arts.UploadArtifact(ctx, sessionID, name, mimeType, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return proto.Marshal(b)
}
