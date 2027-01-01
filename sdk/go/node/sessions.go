package node

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// SessionHandler receives messages for a session subscription.
// Callbacks are invoked serially in arrival order on the receive goroutine and must not block.
type SessionHandler interface {
	OnEvent(e *v1.Event)
	// OnDelta receives live output deltas: replace the current draft when Snapshot is true, and discard uncommitted drafts on End.
	OnDelta(d *v1.LiveDelta)
	// OnEnded is called when the gateway closes the subscription (see v1.SubscriptionEnded for reasons); no further callbacks follow.
	OnEnded(reason string)
}

// StreamCancellationHandler is an optional SessionHandler extension for stream cancellation signals.
type StreamCancellationHandler interface {
	OnStreamCancelled(cancel *v1.StreamCancelled)
}

// ErrDisconnected indicates the connection was lost after sending a request and before receiving a response; the outcome is unknown.
// Create requests with an idempotency key and SubmitInput calls with an input ID are retried automatically.
var ErrDisconnected = errors.New("node: connection lost before response; outcome unknown")

// RequestError describes a request rejected by the gateway (see v1.ClientError for Code values).
type RequestError struct {
	Code    string
	Message string
	RetryAt time.Time
}

func (e *RequestError) Error() string { return e.Code + ": " + e.Message }

type subscriber struct {
	after   uint64
	h       SessionHandler
	streams liveGenerations
}

type subscription struct {
	primary   *subscriber
	observers []*subscriber
}

func (sub *subscription) members() []*subscriber {
	if sub == nil {
		return nil
	}
	out := make([]*subscriber, 0, 1+len(sub.observers))
	if sub.primary != nil {
		out = append(out, sub.primary)
	}
	return append(out, sub.observers...)
}

func (sub *subscription) has(n *subscriber) bool {
	return sub != nil && (sub.primary == n || slices.Contains(sub.observers, n))
}

func (sub *subscription) minAfter() uint64 {
	var after uint64
	for i, n := range sub.members() {
		if i == 0 || n.after < after {
			after = n.after
		}
	}
	return after
}

type sessions struct {
	mu      sync.Mutex
	send    func(context.Context, *v1.NodeMessage) error
	ready   chan struct{}
	subs    map[string]*subscription
	pending map[string]chan *v1.ClientResponse
	nextID  uint64
}

func (s *sessions) init() {
	s.ready = make(chan struct{})
	s.subs = map[string]*subscription{}
	s.pending = map[string]chan *v1.ClientResponse{}
}

func (s *sessions) attach(send func(context.Context, *v1.NodeMessage) error) error {
	ctx := context.Background()
	s.mu.Lock()
	defer s.mu.Unlock()
	for sid, sub := range s.subs {
		if err := send(ctx, subscribeMsg(sid, sub.minAfter())); err != nil {
			return err
		}
	}
	s.send = send
	close(s.ready)
	return nil
}

func (s *sessions) detach() {
	s.mu.Lock()
	s.send = nil
	s.ready = make(chan struct{})
	for id, ch := range s.pending {
		close(ch)
		delete(s.pending, id)
	}
	s.mu.Unlock()
}

func (s *sessions) handleStreamCancelled(cancel *v1.StreamCancelled) {
	if cancel.GetStreamId() == "" || cancel.GetGeneration() == 0 {
		return
	}
	s.mu.Lock()
	subs := make(map[string][]*subscriber, len(s.subs))
	for sid, sub := range s.subs {
		subs[sid] = sub.members()
	}
	s.mu.Unlock()
	for sid, members := range subs {
		for _, n := range members {
			if s.current(sid, n) && n.streams.cancel(cancel) {
				if h, ok := n.h.(StreamCancellationHandler); ok {
					h.OnStreamCancelled(cancel)
				}
			}
		}
	}
}

func subscribeMsg(sid string, after uint64) *v1.NodeMessage {
	return &v1.NodeMessage{Msg: &v1.NodeMessage_Subscribe{Subscribe: &v1.Subscribe{SessionId: sid, AfterSeq: after}}}
}

func (s *sessions) handle(m *v1.GatewayMessage) bool {
	switch m := m.GetMsg().(type) {
	case *v1.GatewayMessage_Event:
		sid, seq := m.Event.GetSessionId(), m.Event.GetSeq()
		s.mu.Lock()
		var fresh []*subscriber
		for _, n := range s.subs[sid].members() {
			if seq > n.after {
				n.after = seq
				fresh = append(fresh, n)
			}
		}
		s.mu.Unlock()
		for _, n := range fresh {
			if s.current(sid, n) {
				n.streams.event(m.Event)
				n.h.OnEvent(m.Event)
			}
		}
	case *v1.GatewayMessage_Delta:
		sid := m.Delta.GetSessionId()
		s.mu.Lock()
		receivers := s.subs[sid].members()
		s.mu.Unlock()
		for _, n := range receivers {
			if s.current(sid, n) && n.streams.delta(m.Delta) {
				n.h.OnDelta(m.Delta)
			}
		}
	case *v1.GatewayMessage_StreamCancelled:
		s.handleStreamCancelled(m.StreamCancelled)
	case *v1.GatewayMessage_SubscriptionEnded:
		sid := m.SubscriptionEnded.GetSessionId()
		s.mu.Lock()
		ended := s.subs[sid].members()
		delete(s.subs, sid)
		s.mu.Unlock()
		for _, n := range ended {
			n.h.OnEnded(m.SubscriptionEnded.GetReason())
		}
	case *v1.GatewayMessage_Response:
		s.mu.Lock()
		ch := s.pending[m.Response.GetRequestId()]
		delete(s.pending, m.Response.GetRequestId())
		s.mu.Unlock()
		if ch != nil {
			ch <- m.Response
		}
	default:
		return false
	}
	return true
}

func (s *sessions) current(sid string, n *subscriber) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subs[sid].has(n)
}

// Subscribe subscribes to events with seq greater than after and subsequent live deltas for sessionID, returning a cancel function.
// If disconnected, it subscribes automatically once connected; re-subscribing to the same session replaces the previous subscription.
func (c *Client) Subscribe(sessionID string, after uint64, h SessionHandler) (cancel func()) {
	return c.sessions.add(sessionID, &subscriber{after: after, h: h}, true)
}

func (s *sessions) add(sid string, n *subscriber, primary bool) (cancel func()) {
	s.mu.Lock()
	sub := s.subs[sid]
	if sub == nil {
		sub = &subscription{}
		s.subs[sid] = sub
	}
	if primary {
		sub.primary = n
	} else {
		sub.observers = append(sub.observers, n)
	}
	if s.send != nil {
		_ = s.send(context.Background(), subscribeMsg(sid, sub.minAfter()))
	}
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		sub := s.subs[sid]
		switch {
		case sub == nil:
			return
		case primary:
			if sub.primary != n {
				return
			}
			sub.primary = nil
		default:
			i := slices.Index(sub.observers, n)
			if i < 0 {
				return
			}
			sub.observers = slices.Delete(sub.observers, i, i+1)
		}
		s.release(sid, sub)
	}
}

func (s *sessions) release(sid string, sub *subscription) {
	if sub.primary == nil && len(sub.observers) == 0 {
		delete(s.subs, sid)
		if s.send != nil {
			_ = s.send(context.Background(), &v1.NodeMessage{Msg: &v1.NodeMessage_Unsubscribe{Unsubscribe: &v1.Unsubscribe{SessionId: sid}}})
		}
	}
}

// Request sends a client request and waits for a response, waiting for connection if disconnected. request_id is populated by the SDK.
// CreateSession requests with an idempotency key are retried automatically with the same key after disconnects.
func (c *Client) Request(ctx context.Context, req *v1.ClientRequest) (*v1.ClientResponse, error) {
	return c.requestWithRetry(ctx, req, req.GetCreateSession().GetIdempotencyKey() != "")
}

func (c *Client) requestWithRetry(ctx context.Context, req *v1.ClientRequest, idempotent bool) (*v1.ClientResponse, error) {
	for {
		resp, err := c.request(ctx, req)
		if errors.Is(err, ErrDisconnected) && idempotent {
			continue
		}
		return resp, err
	}
}

func (c *Client) request(ctx context.Context, req *v1.ClientRequest) (*v1.ClientResponse, error) {
	s := &c.sessions
	var ch chan *v1.ClientResponse
	for ch == nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if s.send == nil {
			ready := s.ready
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ready:
			}
			continue
		}
		s.nextID++
		req.RequestId = "r" + strconv.FormatUint(s.nextID, 10)
		ch = make(chan *v1.ClientResponse, 1)
		s.pending[req.RequestId] = ch
		send := s.send
		s.mu.Unlock()
		if err := send(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_Request{Request: req}}); err != nil {
			s.mu.Lock()
			delete(s.pending, req.RequestId)
			s.mu.Unlock()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("%w: %w", ErrDisconnected, err)
		}
	}
	select {
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.pending, req.GetRequestId())
		s.mu.Unlock()
		return nil, ctx.Err()
	case resp, ok := <-ch:
		if !ok {
			return nil, ErrDisconnected
		}
		if e := resp.GetError(); e != nil {
			re := &RequestError{Code: e.GetCode(), Message: e.GetMessage()}
			if e.GetRetryAt() != nil {
				re.RetryAt = e.GetRetryAt().AsTime()
			}
			return nil, re
		}
		return resp, nil
	}
}

// CreateSession creates a session for the connected end user with a fresh idempotency key retried across disconnects.
func (c *Client) CreateSession(ctx context.Context, agent, version string) (string, error) {
	return c.CreateSessionWithKey(ctx, agent, version, NewInputID())
}

// CreateSessionWithKey creates a session using the specified idempotency key.
func (c *Client) CreateSessionWithKey(ctx context.Context, agent, version, key string) (string, error) {
	resp, err := c.Request(ctx, &v1.ClientRequest{Op: &v1.ClientRequest_CreateSession{CreateSession: &v1.CreateSession{
		TargetId: agent, TargetVersion: version, IdempotencyKey: key}}})
	if err != nil {
		return "", err
	}
	return resp.GetSessionId(), nil
}

// Submit submits input: steers an active run (steered is true) or starts a new run otherwise.
func (c *Client) Submit(ctx context.Context, sessionID string, input ...*v1.ContentBlock) (runID string, steered bool, err error) {
	resp, err := c.SubmitInput(ctx, &v1.SubmitInput{SessionId: sessionID, Input: input, InputId: NewInputID()})
	if err != nil {
		return "", false, err
	}
	return resp.GetExecId(), resp.GetSteered(), nil
}

// SubmitInput submits input and returns the full response.
func (c *Client) SubmitInput(ctx context.Context, in *v1.SubmitInput) (*v1.ClientResponse, error) {
	return c.requestWithRetry(ctx, &v1.ClientRequest{Op: &v1.ClientRequest_Submit{Submit: in}}, in.GetInputId() != "")
}

// NewInputID generates a random input ID.
func NewInputID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "in_" + hex.EncodeToString(b[:])
}

// StructuredContext builds a domain-neutral structured context ContentBlock to accompany user input in Submit.
func StructuredContext(schemaURI, mediaType string, data []byte) *v1.ContentBlock {
	return &v1.ContentBlock{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{
		SchemaUri: schemaURI, MediaType: mediaType, Data: data,
	}}}
}

// UIContext encodes UI screen metadata into a domain-neutral StructuredContext ContentBlock.
func UIContext(screen, ref, selection, content string) *v1.ContentBlock {
	raw, _ := json.Marshal(struct {
		Screen    string `json:"screen,omitempty"`
		Ref       string `json:"ref,omitempty"`
		Selection string `json:"selection,omitempty"`
		Content   string `json:"content,omitempty"`
	}{Screen: screen, Ref: ref, Selection: selection, Content: content})
	return StructuredContext("yanshi://context/ui/v1", "application/json", raw)
}

// SubmitText submits a text input block to the given session.
func (c *Client) SubmitText(ctx context.Context, sessionID, text string) (execID string, steered bool, err error) {
	return c.Submit(ctx, sessionID, &v1.ContentBlock{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: text}}})
}

// Interrupt cancels the specified active execution.
func (c *Client) Interrupt(ctx context.Context, sessionID, execID string) error {
	_, err := c.Request(ctx, &v1.ClientRequest{Op: &v1.ClientRequest_Interrupt{Interrupt: &v1.InterruptExecution{
		SessionId: sessionID, ExecId: execID}}})
	return err
}

// Decide approves or denies a pending high-risk effect.
func (c *Client) Decide(ctx context.Context, sessionID, effectID string, approve bool) error {
	_, err := c.Request(ctx, &v1.ClientRequest{Op: &v1.ClientRequest_Decide{Decide: &v1.DecideApproval{
		SessionId: sessionID, EffectId: effectID, Approve: approve}}})
	return err
}

// RespondInteraction submits a JSON payload responding to an open generic interaction.
func (c *Client) RespondInteraction(ctx context.Context, sessionID, interactionID, responseID string, payloadJSON []byte) error {
	return c.RespondInteractionVersion(ctx, sessionID, interactionID, responseID, 1, payloadJSON)
}

// RespondInteractionVersion submits a JSON response for the specified interaction version.
func (c *Client) RespondInteractionVersion(ctx context.Context, sessionID, interactionID, responseID string, version uint64, payloadJSON []byte) error {
	_, err := c.Request(ctx, &v1.ClientRequest{Op: &v1.ClientRequest_RespondInteraction{RespondInteraction: &v1.RespondInteraction{
		SessionId: sessionID, InteractionId: interactionID, ResponseId: responseID, Version: version, PayloadJson: payloadJSON}}})
	return err
}

// CancelEffect requests cancellation of a pending or dispatched effect.
func (c *Client) CancelEffect(ctx context.Context, sessionID, effectID string) error {
	_, err := c.Request(ctx, &v1.ClientRequest{Op: &v1.ClientRequest_CancelEffect{CancelEffect: &v1.CancelEffect{
		SessionId: sessionID, EffectId: effectID}}})
	return err
}

// CloseSession closes the session permanently.
func (c *Client) CloseSession(ctx context.Context, sessionID, reason string) error {
	_, err := c.Request(ctx, &v1.ClientRequest{Op: &v1.ClientRequest_Close{Close: &v1.CloseSession{
		SessionId: sessionID, Reason: reason}}})
	return err
}
