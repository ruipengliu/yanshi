// Package channel 是 Connection 的会话客户端角色（ADR-0024）：
// 在同一条连接上订阅多个 Session 的事件流，并执行客户端请求（创建 Session、输入、中断、审批、关闭）。
// 它与传输无关：wsgateway 负责收发帧，测试可以直接驱动 Conn。
package channel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/auth"
	"yanshi/internal/call"
	"yanshi/internal/clock"
	"yanshi/internal/feed"
	"yanshi/internal/ids"
	"yanshi/internal/interactionwire"
	"yanshi/internal/live"
	"yanshi/internal/moderation"
	"yanshi/internal/notify"
	"yanshi/internal/presence"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/shard"
	"yanshi/internal/usage"
)

// MaxSubscriptions 限制一条连接同时订阅的 Session 数。
const MaxSubscriptions = 32

// maxInflight 限制一条连接同时执行的请求数：请求在独立的 goroutine 中执行，
// 以免内容安全检查等慢操作阻塞同一连接上的设备结果。
const maxInflight = 8

// Identity 是连接认证得到的 EndUser 与设备；会话客户端只能访问该 EndUser 在该业务线下的 Session。
type Identity struct {
	BusinessLine string
	EndUser      string
	// 设备信息来自 Hello，用于在场显示。
	DeviceID string
	Label    string
	Kind     string
	// 握手协商的流能力，连接期间只读；nil 表示旧协议。
	StreamFeatures *v1.StreamFeatures
}

type Calls interface {
	Start(context.Context, call.StartRequest, func(*v1.CallEvent) error) (*call.Call, error)
}

type Handler struct {
	Service *service.Service
	Live    live.Bus
	// Presence 为 nil 时不记录、不推送在场。
	Presence *presence.Service
	// Push 非 nil 时，设备在前台使用（聚焦 Session、提交输入、审批、回答、中断）时更新其最近使用时间，
	// 提醒据此选择设备。
	Push notify.Registry
	// Calls 为 nil 时不支持 Call（ADR-0076）。
	Calls Calls
	// Feeds 非 nil 时，本进程同一 Session 的事件流共用一个读者（feed.Hub）。
	Feeds *feed.Hub
	Clock clock.Clock
	// IDs 生成连接 ID，默认随机。
	IDs          ids.Generator
	Logger       *slog.Logger
	ClientAccess *auth.ClientAccess
}

var errForbidden = errors.New("forbidden")

func clientPrincipal(id Identity) auth.Principal {
	return auth.Principal{BusinessLine: id.BusinessLine, EndUser: id.EndUser}
}

func (h *Handler) log() *slog.Logger {
	if h.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return h.Logger
}

// Conn 是一条连接上的会话客户端状态。send 可被多个 goroutine 并发调用，须自行串行化。
type Conn struct {
	h      *Handler
	id     Identity
	connID string
	send   func(*v1.GatewayMessage) error

	ctx      context.Context
	cancel   context.CancelFunc
	inflight chan struct{}
	wg       sync.WaitGroup

	mu   sync.Mutex
	subs map[string]*subscription
	// touched 是最近一次更新推送设备最近使用时间的时刻，用于限频。
	touched time.Time
	// 退订会立即释放 subs 名额，旧订阅撤下在场记录前仍由同一循环负责重订。
	running map[string]bool
	// call 是本连接正在进行（或正在开始）的 Call；一条连接同一时刻至多一个。
	call *callSlot
}

// callSlot 是本连接的 Call：开始期间 c 为 nil（音频在接通之前丢弃）。开始期间的挂断取消开始（cancel），
// 并记下 hungUp：开始恰好已经成功时，接通后立即挂断。
type callSlot struct {
	id     string
	c      *call.Call
	cancel context.CancelFunc
	hungUp bool
}

type subscription struct {
	after uint64
	// 以下由 Conn.mu 保护。尚未开始的订阅无需取消，直接替换即可。
	cancel context.CancelFunc
	// joined 表示订阅已通过授权，此后 Activity 才写入存储。
	joined      bool
	focused     bool
	typingUntil time.Time
}

func (h *Handler) now() time.Time {
	if h.Clock == nil {
		return time.Now()
	}
	return h.Clock.Now()
}

// Open 为一条已认证的连接创建会话客户端状态；连接结束时调用 Close。
func (h *Handler) Open(ctx context.Context, id Identity, send func(*v1.GatewayMessage) error) *Conn {
	ctx, cancel := context.WithCancel(ctx)
	gen := h.IDs
	if gen == nil {
		gen = ids.Random()
	}
	c := &Conn{h: h, id: id, connID: "conn_" + gen(), send: send, ctx: ctx, cancel: cancel,
		inflight: make(chan struct{}, maxInflight), subs: map[string]*subscription{}, running: map[string]bool{}}
	if h.Presence != nil {
		c.wg.Go(c.heartbeat)
	}
	return c
}

// touchEvery 限制更新推送设备最近使用时间的频率：选择设备只需要分钟级的精度。
const touchEvery = time.Minute

// touch 记下本设备刚在前台使用过。
func (c *Conn) touch() {
	if c.h.Push == nil {
		return
	}
	now := c.h.now()
	c.mu.Lock()
	if now.Sub(c.touched) < touchEvery {
		c.mu.Unlock()
		return
	}
	c.touched = now
	c.mu.Unlock()
	if err := c.h.Push.Touch(c.ctx, c.id.BusinessLine, c.id.EndUser, c.id.DeviceID, now); err != nil && c.ctx.Err() == nil {
		c.h.log().Warn("push device touch failed", "err", err)
	}
}

// heartbeat 定期为本连接的全部在场记录续期。
func (c *Conn) heartbeat() {
	t := time.NewTicker(presence.Heartbeat)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			c.touchPresence()
		}
	}
}

func (c *Conn) touchPresence() {
	// 只复制已授权的订阅；数据库调用不占连接锁。退订后的迟到续期不会重建记录。
	c.mu.Lock()
	var sessions []string
	for sid, sub := range c.subs {
		if sub.joined {
			sessions = append(sessions, sid)
		}
	}
	c.mu.Unlock()
	slices.Sort(sessions)
	expires := c.h.now().Add(presence.TTL)
	for _, sid := range sessions {
		if err := c.h.Presence.Store.Touch(c.ctx, sid, c.connID, expires); err != nil && c.ctx.Err() == nil {
			c.h.log().Warn("presence heartbeat failed", "session", sid, "err", err)
		}
	}
}

// Done 在连接必须停止写出时关闭。
func (c *Conn) Done() <-chan struct{} { return c.ctx.Done() }

// Close 结束全部订阅与进行中的请求，并等待它们退出。
func (c *Conn) Close() {
	c.cancel()
	if cl := c.connectedCall(); cl != nil {
		cl.End(service.CallEndDisconnected)
	}
	c.wg.Wait()
}

// Handle 处理一条会话客户端消息；不属于会话客户端的消息返回 false。
func (c *Conn) Handle(m *v1.NodeMessage) bool {
	switch m := m.GetMsg().(type) {
	case *v1.NodeMessage_Subscribe:
		c.subscribe(m.Subscribe)
	case *v1.NodeMessage_Unsubscribe:
		c.unsubscribe(m.Unsubscribe.GetSessionId())
	case *v1.NodeMessage_Activity:
		if m.Activity.GetFocused() {
			c.touch()
		}
		c.activity(m.Activity)
	case *v1.NodeMessage_CallStart:
		c.touch()
		c.startCall(m.CallStart)
	case *v1.NodeMessage_CallAudio:
		if cl := c.activeCall(m.CallAudio.GetCallId()); cl != nil {
			cl.Audio(m.CallAudio.GetPcm())
		}
	case *v1.NodeMessage_CallControl:
		if m.CallControl.GetAction() == v1.CallAction_CALL_ACTION_HANGUP && c.hangUpStarting(m.CallControl.GetCallId()) {
			break
		}
		if cl := c.activeCall(m.CallControl.GetCallId()); cl != nil {
			cl.Control(m.CallControl)
		}
	case *v1.NodeMessage_PlaybackAck:
		if c.id.StreamFeatures.GetVersion() != 0 {
			if cl := c.connectedCall(); cl != nil {
				cl.PlaybackAck(c.id.DeviceID, m.PlaybackAck)
			}
		}
	case *v1.NodeMessage_Request:
		if _, ok := m.Request.GetOp().(*v1.ClientRequest_CreateSession); !ok {
			c.touch()
		}
		// 占满时在读循环中等待：对过快的客户端施加背压，而不是无限开 goroutine。
		select {
		case c.inflight <- struct{}{}:
		case <-c.ctx.Done():
			return true
		}
		c.wg.Go(func() {
			defer func() { <-c.inflight }()
			_ = c.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_Response{Response: c.h.Request(c.ctx, c.id, m.Request)}})
		})
	default:
		return false
	}
	return true
}

func (c *Conn) subscribe(sub *v1.Subscribe) {
	sid := sub.GetSessionId()
	if c.h.ClientAccess != nil && !c.h.ClientAccess.AllowsRoute(clientPrincipal(c.id), auth.RouteSessionsStream) {
		c.ended(sid, "forbidden")
		return
	}
	c.mu.Lock()
	s := &subscription{after: sub.GetAfterSeq()}
	if old := c.subs[sid]; old != nil {
		// 重复订阅沿用设备状态，退订后重订则从空状态开始。
		s.focused, s.typingUntil = old.focused, old.typingUntil
		if old.cancel != nil {
			old.cancel()
		}
	} else if len(c.subs) >= MaxSubscriptions {
		c.mu.Unlock()
		c.ended(sid, "limit")
		return
	}
	c.subs[sid] = s
	if !c.running[sid] {
		c.running[sid] = true
		c.wg.Go(func() { c.runSubscription(sid) })
	}
	c.mu.Unlock()
}

// 同一个 (Session, 连接) 共用在场键。等 stream 撤下旧记录再取最新订阅，跳过期间的所有中间代。
func (c *Conn) runSubscription(sid string) {
	for {
		c.mu.Lock()
		s := c.subs[sid]
		if s == nil || c.ctx.Err() != nil {
			delete(c.subs, sid)
			delete(c.running, sid)
			c.mu.Unlock()
			return
		}
		ctx, cancel := context.WithCancel(c.ctx)
		s.cancel = cancel
		c.mu.Unlock()

		reason := c.stream(ctx, s, sid)
		cancel()
		c.mu.Lock()
		mine := c.subs[sid] == s
		if mine {
			delete(c.subs, sid)
		}
		c.mu.Unlock()
		if mine && reason != "" && c.ctx.Err() == nil {
			c.ended(sid, reason)
		}
	}
}

func (c *Conn) unsubscribe(sid string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.subs[sid]; s != nil && s.cancel != nil {
		s.cancel()
	}
	delete(c.subs, sid)
}

func (c *Conn) ended(sid, reason string) {
	_ = c.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_SubscriptionEnded{SubscriptionEnded: &v1.SubscriptionEnded{
		SessionId: sid, Reason: reason}}})
}

// stream 推送一个订阅直到结束，返回结束原因；被取消时返回空串。
func (c *Conn) stream(ctx context.Context, s *subscription, sid string) string {
	h := c.h
	st, err := h.load(ctx, c.id, sid)
	if errors.Is(err, service.ErrNotFound) || errors.Is(err, shard.ErrInvalidID) {
		return "not_found"
	}
	if err == nil && h.Presence != nil {
		// 订阅结束（含连接关闭）时撤下在场记录；ctx 此时可能已取消。
		defer func() {
			if err := h.Presence.Store.Remove(context.WithoutCancel(ctx), sid, c.connID); err != nil {
				h.log().Warn("presence remove failed", "session", sid, "err", err)
			}
		}()
		err = c.join(ctx, s, sid)
	}
	if err == nil {
		sink := &sink{send: c.send, features: c.id.StreamFeatures}
		src := feed.Source{Log: h.Service.Store.Log, Live: h.Live, Deletions: h.Service.Deletions, Hub: h.Feeds}
		streamCtx := ctx
		if h.Presence != nil {
			// 在场发送失败也要停止事件流，撤下记录前先等两者退出。
			var cancel context.CancelFunc
			streamCtx, cancel = context.WithCancel(ctx)
			var wg sync.WaitGroup
			wg.Go(func() { defer cancel(); c.pushPresence(streamCtx, sid) })
			defer wg.Wait()
			defer cancel()
		}
		err = src.Stream(streamCtx, st, s.after, sink)
	}
	switch {
	case ctx.Err() != nil:
		return ""
	case errors.Is(err, feed.ErrDeleted):
		return "deleted"
	case errors.Is(err, feed.ErrLiveDisconnected):
		c.cancel()
		return ""
	}
	h.log().Warn("subscription failed", "session", sid, "err", err)
	return "error"
}

type sink struct {
	send     func(*v1.GatewayMessage) error
	features *v1.StreamFeatures
	current  live.Delta
}

func (k *sink) Event(e *v1.Event) error {
	if current := k.current; current.RunID != "" {
		switch p := e.GetPayload().(type) {
		case *v1.Event_AssistantMessage:
			if e.GetSeq() > current.AfterSeq {
				k.current = live.Delta{}
			}
		case *v1.Event_RunCompleted:
			if p.RunCompleted.GetRunId() == current.RunID {
				k.current = live.Delta{}
			}
		case *v1.Event_RunFailed:
			if p.RunFailed.GetRunId() == current.RunID {
				k.current = live.Delta{}
			}
		case *v1.Event_RunInterrupted:
			if p.RunInterrupted.GetRunId() == current.RunID {
				k.current = live.Delta{}
			}
		}
	}
	return k.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_Event{Event: e}})
}

func (k *sink) Delta(d live.Delta) error {
	sameDraft := k.current.RunID == d.RunID && k.current.Attempt == d.Attempt && k.current.AfterSeq == d.AfterSeq
	same := sameDraft && k.current.StreamID == d.StreamID && k.current.Generation == d.Generation
	if cancelled := d.Cancellation(); cancelled != nil {
		if k.features.GetVersion() != 0 {
			return k.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_StreamCancelled{StreamCancelled: cancelled}})
		}
		if !same {
			return nil
		}
		d.End = true
	}
	if d.End {
		if same {
			k.current = live.Delta{}
		}
		if !same && k.features.GetVersion() == 0 {
			return nil
		}
	} else {
		if !same && sameDraft && k.features.GetVersion() == 0 {
			d.Snapshot = true
		}
		k.current = d
		k.current.Text, k.current.Reasoning = "", ""
	}
	return k.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_Delta{Delta: d.Proto()}})
}

// 连接层有自己的保活。
func (sink) Ping() error  { return nil }
func (sink) Flush() error { return nil }

// owned 返回只能作用于连接的 EndUser 的 Session 的 ctx（service.WithAccess）：Service 读取 Session 时一并校验归属。
func owned(ctx context.Context, id Identity) context.Context {
	return service.WithAccess(ctx, func(bl, eu string) bool { return bl == id.BusinessLine && eu == id.EndUser })
}

// load 读取 Session 并要求它属于连接的 EndUser；否则一律视为不存在。
func (h *Handler) load(ctx context.Context, id Identity, sid string) (*session.State, error) {
	st, err := h.Service.Load(ctx, sid)
	if err == nil && (st.Created.GetBusinessLine() != id.BusinessLine || st.Created.GetEndUser() != id.EndUser) {
		err = fmt.Errorf("%w: session %s", service.ErrNotFound, sid)
	}
	return st, err
}

// Request 执行一个客户端请求。
func (h *Handler) Request(ctx context.Context, id Identity, req *v1.ClientRequest) *v1.ClientResponse {
	resp := &v1.ClientResponse{RequestId: req.GetRequestId()}
	if err := h.do(ctx, id, req, resp); err != nil {
		resp.Error = h.clientError(err)
	}
	return resp
}

func (h *Handler) do(ctx context.Context, id Identity, req *v1.ClientRequest, resp *v1.ClientResponse) error {
	by := "end_user:" + id.EndUser
	p := clientPrincipal(id)
	switch op := req.GetOp().(type) {
	case *v1.ClientRequest_CreateSession:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsSessionCreation(p) {
			return fmt.Errorf("%w: session creation forbidden for client token", errForbidden)
		}
		sid, err := h.Service.Create(ctx, service.CreateRequest{BusinessLine: id.BusinessLine, EndUser: id.EndUser,
			Agent: op.CreateSession.GetAgent(), AgentVersion: op.CreateSession.GetAgentVersion(),
			IdempotencyKey: op.CreateSession.GetIdempotencyKey()})
		resp.SessionId = sid
		return err
	case *v1.ClientRequest_Submit:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsInput) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsInput)
		}
		input := op.Submit.GetInput()
		if id.Label != "" {
			// 网关注明来源设备（覆盖客户端自报的值）：设备歧义消解的第一顺位（ADR-0030）。
			input = service.WithDevice(input, id.Label, true)
		}
		res, err := h.Service.SubmitWithID(owned(ctx, id), op.Submit.GetSessionId(), op.Submit.GetInputId(), input)
		if err != nil {
			return err
		}
		resp.RunId, resp.Steered, resp.Answered, resp.Duplicate = res.RunID, res.Steered, res.Answered, res.Duplicate
		return nil
	case *v1.ClientRequest_Interrupt:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsInterrupt) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsInterrupt)
		}
		return h.Service.Interrupt(owned(ctx, id), op.Interrupt.GetSessionId(), op.Interrupt.GetRunId())
	case *v1.ClientRequest_Decide:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsApprovals) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsApprovals)
		}
		return h.Service.Decide(owned(ctx, id), op.Decide.GetSessionId(), op.Decide.GetCallId(), op.Decide.GetApprove(), by)
	case *v1.ClientRequest_Answer:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsAnswers) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsAnswers)
		}
		return h.Service.Answer(owned(ctx, id), op.Answer.GetSessionId(), op.Answer.GetCallId(), &interactionwire.Answer{
			Selected: op.Answer.GetSelected(), Values: op.Answer.GetValues(), Text: op.Answer.GetText()})
	case *v1.ClientRequest_Close:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsClose) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsClose)
		}
		return h.Service.Close(owned(ctx, id), op.Close.GetSessionId(), by, op.Close.GetReason())
	case *v1.ClientRequest_CancelBackground:
		if h.ClientAccess != nil && !h.ClientAccess.AllowsRoute(p, auth.RouteSessionsBackground) {
			return fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsBackground)
		}
		return h.Service.CancelBackground(owned(ctx, id), op.CancelBackground.GetSessionId(), op.CancelBackground.GetCallId(), by)
	}
	return fmt.Errorf("%w: unknown request", service.ErrInvalid)
}

// activeCall 返回本连接上 ID 为 id 的已接通的 Call。
func (c *Conn) activeCall(id string) *call.Call {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.call == nil || c.call.id != id {
		return nil
	}
	return c.call.c
}

// 接通过程会在原槽位内发布 Call，必须在锁内读取指针，锁外再调用。
func (c *Conn) connectedCall() *call.Call {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.call == nil {
		return nil
	}
	return c.call.c
}

func intersectStreamFeatures(connection, player *v1.StreamFeatures) *v1.StreamFeatures {
	version := min(connection.GetVersion(), player.GetVersion())
	if version == 0 {
		return nil
	}
	return &v1.StreamFeatures{Version: version, ReceivedAck: connection.GetReceivedAck() && player.GetReceivedAck(),
		RenderedSampleAck: connection.GetRenderedSampleAck() && player.GetRenderedSampleAck()}
}

// startCall 在独立的 goroutine 中开始 Call（连接实时语音模型需要时间），不阻塞读循环。
func (c *Conn) startCall(m *v1.CallStart) {
	fail := func(err error) {
		_ = c.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_CallEvent{CallEvent: &v1.CallEvent{CallId: m.GetCallId(),
			Kind: &v1.CallEvent_Error{Error: c.h.clientError(err)}}}})
	}
	if c.h.ClientAccess != nil && !c.h.ClientAccess.AllowsRoute(clientPrincipal(c.id), auth.RouteSessionsSpeech) {
		fail(fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsSpeech))
		return
	}
	if c.h.Calls == nil {
		fail(call.ErrNotSupported)
		return
	}
	c.mu.Lock()
	if c.call != nil {
		c.mu.Unlock()
		fail(fmt.Errorf("%w: a call is already in progress on this connection", service.ErrConflict))
		return
	}
	ctx, cancel := context.WithCancel(c.ctx)
	slot := &callSlot{id: m.GetCallId(), cancel: cancel}
	c.call = slot
	c.mu.Unlock()
	release := func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.call == slot {
			c.call = nil
		}
		return slot.hungUp
	}
	c.wg.Go(func() {
		defer cancel()
		out := func(e *v1.CallEvent) error {
			if e.GetEnded() != nil {
				// 设备一收到 Ended 就能再次拨号，旧通话仍由下方的 Done 等待收尾。
				release()
			}
			return c.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_CallEvent{CallEvent: e}})
		}
		req := call.StartRequest{SessionID: m.GetSessionId(), CallID: m.GetCallId(), DeviceID: c.id.DeviceID,
			Features: intersectStreamFeatures(c.id.StreamFeatures, m.GetPlayerFeatures())}
		// 设备在 Ready 后可以立即上行。等 Start 返回再登记会丢掉第一帧或控制消息。
		req.Connected = func(cl *call.Call) {
			c.mu.Lock()
			slot.c = cl
			hungUp := slot.hungUp
			c.mu.Unlock()
			// 开始期间连接断开或设备挂断，原处理路径可能还看不到这个 Call。
			switch {
			case c.ctx.Err() != nil:
				cl.End(service.CallEndDisconnected)
			case hungUp:
				cl.End(service.CallEndHangup)
			}
		}
		if req.Features != nil {
			req.Cancelled = func(cancelled *v1.StreamCancelled) error {
				return c.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_StreamCancelled{StreamCancelled: cancelled}})
			}
		}
		var cl *call.Call
		_, err := c.h.load(ctx, c.id, m.GetSessionId())
		if err == nil {
			cl, err = c.h.Calls.Start(ctx, req, out)
		}
		if err != nil {
			if release() {
				// 归属校验与模型握手都可能被设备取消，未接通也要通知设备结束。
				_ = out(&v1.CallEvent{CallId: m.GetCallId(), Kind: &v1.CallEvent_Ended{Ended: &v1.CallEnded{CallId: m.GetCallId(), Reason: service.CallEndHangup}}})
			} else {
				fail(err)
			}
			return
		}
		<-cl.Done()
		release()
	})
}

// hangUpStarting 挂断本连接上正在开始、尚未接通的 Call：取消开始（打开语音模型、写入 CallStarted），
// 避免设备放弃之后网关仍接通并产生费用。Call 不在开始中时返回 false。
func (c *Conn) hangUpStarting(callID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	slot := c.call
	if slot == nil || slot.id != callID || slot.c != nil {
		return false
	}
	slot.hungUp = true
	slot.cancel()
	return true
}

// clientError 与 HTTP API 的状态码一一对应（httpapi.Server.fail）。
func (h *Handler) clientError(err error) *v1.ClientError {
	e := &v1.ClientError{Code: "internal", Message: err.Error()}
	var ex *usage.ExceededError
	var ov *service.OverloadedError
	switch {
	case errors.Is(err, service.ErrNotFound), errors.Is(err, shard.ErrInvalidID):
		// 无法解析的 ID 不可能指向任何对象，按不存在处理。
		e.Code = "not_found"
	case errors.Is(err, errForbidden):
		e.Code = "forbidden"
	case errors.Is(err, service.ErrInvalid):
		e.Code = "invalid"
	case errors.Is(err, service.ErrConflict):
		e.Code = "conflict"
	case errors.Is(err, moderation.ErrRejected):
		e.Code = "rejected"
	case errors.Is(err, service.ErrInputIndexNotReady), errors.Is(err, service.ErrInteractionIndexNotReady),
		errors.Is(err, moderation.ErrUnavailable), errors.Is(err, call.ErrProvider):
		e.Code = "unavailable"
	case errors.As(err, &ov):
		e.Code, e.RetryAt = "unavailable", timestamppb.New(ov.RetryAt)
	case errors.As(err, &ex):
		e.Code, e.RetryAt = "quota_exceeded", timestamppb.New(ex.Period.ResetAt)
	case errors.Is(err, usage.ErrExceeded):
		e.Code = "quota_exceeded"
	}
	if e.Code == "internal" {
		h.log().Error("client request failed", "err", err)
		e.Message = "internal error"
	}
	return e
}

// join 在订阅通过授权后写入在场记录，此前收到的 Activity 一并生效。
func (c *Conn) join(ctx context.Context, s *subscription, sid string) error {
	c.mu.Lock()
	s.joined = true
	e := c.entry(s, sid)
	c.mu.Unlock()
	return c.h.Presence.Put(ctx, e)
}

// entry 由订阅的当前状态生成在场记录；调用方持有 c.mu。
func (c *Conn) entry(s *subscription, sid string) *presence.Entry {
	kind := c.id.Kind
	if kind == presence.KindCall {
		kind = ""
	}
	return &presence.Entry{SessionID: sid, ConnID: c.connID, DeviceID: c.id.DeviceID, Label: c.id.Label, Kind: kind,
		Focused: s.focused, TypingUntil: s.typingUntil, Expires: c.h.now().Add(presence.TTL)}
}

// activity 更新本设备在一个已订阅 Session 中的状态；未订阅时忽略。
func (c *Conn) activity(a *v1.Activity) {
	if c.h.Presence == nil {
		return
	}
	sid := a.GetSessionId()
	c.mu.Lock()
	s := c.subs[sid]
	if s == nil {
		c.mu.Unlock()
		return
	}
	s.focused = a.GetFocused()
	s.typingUntil = time.Time{}
	if a.GetTyping() {
		s.typingUntil = c.h.now().Add(presence.TypingFor)
	}
	if !s.joined {
		c.mu.Unlock()
		return
	}
	e := c.entry(s, sid)
	c.mu.Unlock()
	if err := c.h.Presence.Put(c.ctx, e); err != nil && c.ctx.Err() == nil {
		c.h.log().Warn("presence update failed", "session", sid, "err", err)
	}
}

// pushPresence 在订阅期间推送在场列表：先发一次，之后在记录变化或有记录过期时重发（内容不变则不发）。
func (c *Conn) pushPresence(ctx context.Context, sid string) {
	store := c.h.Presence.Store
	var last []*v1.Viewer
	sent := false
	for ctx.Err() == nil {
		now := c.h.now()
		entries, version, err := store.List(ctx, sid, now)
		if err != nil {
			if ctx.Err() == nil {
				c.h.log().Warn("presence list failed", "session", sid, "err", err)
			}
			waitPresenceRetry(ctx)
			continue
		}
		viewers := presence.Viewers(entries, now)
		if !sent || !slices.EqualFunc(last, viewers, func(a, b *v1.Viewer) bool { return proto.Equal(a, b) }) {
			if c.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_Presence{Presence: &v1.Presence{SessionId: sid, Viewers: viewers}}}) != nil {
				return
			}
			last, sent = viewers, true
		}
		wctx, cancel := ctx, context.CancelFunc(func() {})
		if next := presence.NextChange(entries, now); !next.IsZero() {
			wctx, cancel = context.WithDeadline(ctx, next)
		}
		err = store.Wait(wctx, sid, version)
		// 到期应立即重算在场列表，存储故障则与 List 一样退避。
		failed := err != nil && wctx.Err() == nil
		cancel()
		if failed {
			waitPresenceRetry(ctx)
		}
	}
}

func waitPresenceRetry(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
	}
}
