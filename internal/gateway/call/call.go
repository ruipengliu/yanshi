// Package call 中转 Call（全双工语音通话）：设备经 Connection 送来麦克风音频，
// 这里按实时节奏转给语音模型，并把播放证据与符合条件的转写经 service 写入日志。
// 媒体状态随网关进程退出，由通话租约触发保守结清。
package call

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type Orchestrator = callapi.Orchestrator

type Manager struct {
	Service               *service.Service
	Gateway               *modelgw.Gateway
	Orchestrator          Orchestrator
	AllowedRealtimeModels func(businessLine string, ref *v2.TargetRef) []string
	Feed                  feed.Source
	// MaxBacklog 是上行音频积压的上限（帧），默认 15（300 ms）：网络抖动后积压的音频超出时丢弃最旧的，
	// 使对话延迟有界。
	MaxBacklog int
	// EvidenceWindow 是预计播完或打断后继续接收播放确认的时长，默认 300 ms。
	EvidenceWindow time.Duration
	// PlaybackGrace 是估算播放结束时给排队和传输留出的宽限，默认 1 秒。
	PlaybackGrace time.Duration
	Logger        *slog.Logger
}

func (m *Manager) log() *slog.Logger {
	if m.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return m.Logger
}

var (
	// ErrNotSupported 表示 Session 的执行目标没有配置通话，或其实时语音模型未配置。
	ErrNotSupported = fmt.Errorf("%w: the target does not support calls", service.ErrInvalid)
	// ErrProvider 表示无法连接实时语音模型。
	ErrProvider = errors.New("realtime model unavailable")
)

type StartRequest struct {
	SessionID string
	CallID    string
	DeviceID  string
	Features  *v2.StreamFeatures
	Cancelled func(*v2.StreamCancelled) error
	// Connected 在握手成功后、CallReady 发出前同步登记媒体接收方。
	Connected func(*Call)
}

// 只在尚未调用实时提供商，且本地最终检查明确拒绝旧水位时重做无状态准备。
var errStalePlan = errors.New("stale call plan")

// Start 打开实时语音模型、记录 CallStarted，开始中转。out 把消息发给发起的设备（可被并发调用，须自行串行化）；
// 成功时先发出 CallReady。调用方须已确认设备有权访问该 Session。
func (m *Manager) Start(ctx context.Context, req StartRequest, out func(*v2.CallEvent) error) (*Call, error) {
	for range 8 {
		c, err := m.start(ctx, req, out)
		if !errors.Is(err, errStalePlan) {
			return c, err
		}
	}
	return nil, service.ErrConflict
}

func (m *Manager) start(ctx context.Context, req StartRequest, out func(*v2.CallEvent) error) (*Call, error) {
	st, err := m.Service.Load(ctx, req.SessionID)
	if err != nil {
		return nil, err
	}
	if st.Closed != nil || (st.ActiveCall != nil && st.ActiveCall.ID == req.CallID) {
		return nil, service.ErrConflict
	}
	if m.Orchestrator == nil || m.AllowedRealtimeModels == nil {
		return nil, ErrNotSupported
	}
	allowed := m.AllowedRealtimeModels(st.Created.GetBusinessLine(), st.Target)
	view := callapi.CallView{
		Context:      ctx,
		SessionID:    st.SessionID,
		BusinessLine: st.Created.GetBusinessLine(),
		EndUser:      st.Created.GetEndUser(),
		CallID:       req.CallID,
		FactsThrough: st.Seq,
		Target:       &v2.TargetRef{TargetId: st.Target.GetTargetId(), Version: st.Target.GetVersion()},
	}
	history, err := m.Service.Conversation(ctx, st)
	if errors.Is(err, service.ErrHistoryChanged) {
		return nil, errStalePlan
	}
	if err != nil {
		return nil, err
	}
	for _, e := range history {
		if fact := historyEvent(e); fact != nil {
			view.History = append(view.History, fact)
		}
	}
	if err := m.Service.AuthorizeDecisionHistory(ctx, st); err != nil {
		if errors.Is(err, service.ErrHistoryChanged) {
			return nil, errStalePlan
		}
		return nil, err
	}
	plan, err := m.Orchestrator.Prepare(view)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(allowed, plan.Model) || !m.Gateway.HasRealtime(plan.Model) {
		return nil, ErrNotSupported
	}
	a := modelgw.Admission{
		Scope:    usage.Scope{SessionID: req.SessionID, BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()},
		TargetID: st.Target.GetTargetId() + "@" + st.Target.GetVersion(), AllowedModels: allowed,
	}
	a.Reauthorize = func(check context.Context) error {
		err := m.Service.AuthorizeModelHistory(check, st)
		if errors.Is(err, service.ErrHistoryChanged) {
			return errStalePlan
		}
		return err
	}
	// 请求取消只控制握手。接通后由媒体持有者负责关闭网关会话。
	mediaCtx, stopMedia := context.WithCancel(context.WithoutCancel(ctx))
	stopHandshake := context.AfterFunc(ctx, stopMedia)
	defer stopHandshake()
	var rt realtime.Session
	cs, err := m.Service.StartCall(ctx, service.StartCallRequest{SessionID: req.SessionID, CallID: req.CallID,
		DeviceID: req.DeviceID, Model: plan.Model, Voice: plan.Config.Voice,
		OpenMedia: func(streamID string) error {
			a.Stream = modelgw.Stream{Key: streamID, SessionID: req.SessionID}
			opened, openErr := m.Gateway.OpenRealtime(mediaCtx, a, plan.Model, plan.Config)
			rt = opened
			switch {
			case openErr == nil, errors.Is(openErr, usage.ErrExceeded), errors.Is(openErr, errStalePlan), errors.Is(openErr, service.ErrNotFound), errors.Is(openErr, policy.ErrDenied):
				return openErr
			case errors.Is(openErr, modelgw.ErrDeleted):
				return service.ErrNotFound
			default:
				m.log().Warn("realtime open failed", "session", req.SessionID, "model", plan.Model, "err_code", tracing.ErrorCode(openErr))
				return fmt.Errorf("%w: %w", ErrProvider, openErr)
			}
		}})
	if err != nil {
		if rt != nil {
			_ = rt.Close()
		}
		stopMedia()
		return nil, err
	}
	// 从 CallStarted 之后跟随日志（写入后的投影，而不是重新加载：那可能已跨过此后的取代或关闭）。
	st = cs.State
	backlog := m.MaxBacklog
	if backlog == 0 {
		backlog = 15
	}
	replies := m.Orchestrator.Replies()
	if plan.FallbackReplies != nil {
		if plan.FallbackReplies.Unavailable != "" {
			replies.Unavailable = plan.FallbackReplies.Unavailable
		}
		if plan.FallbackReplies.InvalidParams != "" {
			replies.InvalidParams = plan.FallbackReplies.InvalidParams
		}
		if plan.FallbackReplies.TranscriptBlocked != "" {
			replies.TranscriptBlocked = plan.FallbackReplies.TranscriptBlocked
		}
	}
	c := &Call{m: m, sid: req.SessionID, id: req.CallID, meterID: cs.MeterID, businessLine: a.Scope.BusinessLine,
		rt: rt, out: out, outCancel: req.Cancelled, backlog: backlog,
		terminalID: req.DeviceID, features: req.Features,
		outQ: make(chan func() error, maxOutQueue), outDrained: make(chan struct{}),
		evidenceWake: make(chan struct{}, 1), evidenceDone: make(chan struct{}),
		responseIDs: map[string]struct{}{}, remoteCancels: map[string]*remoteCancel{}, writes: make(chan func(), 64), drained: make(chan struct{}), done: make(chan struct{}),
		replies: replies}
	c.ctx, c.cancel = mediaCtx, stopMedia
	c.wctx, c.wcancel = context.WithCancel(context.WithoutCancel(ctx))
	c.observer = m.Orchestrator.Attach(c.ctx, execSeed(st), mediaOutput{c})
	metrics.CallsActive.Inc()
	c.wg.Add(5)
	go c.writeEvidence()
	if req.Connected != nil {
		req.Connected(c)
	}
	readyErr := c.out(&v2.CallEvent{CallId: c.id, Kind: &v2.CallEvent_Ready{Ready: &v2.CallReady{Model: plan.Model, Voice: plan.Config.Voice,
		InputSampleRate: realtime.InputSampleRate, OutputSampleRate: realtime.OutputSampleRate,
		StreamId: cs.MeterID, EffectiveFeatures: req.Features}}})
	go c.sender()
	go c.pace()
	go c.listen()
	go c.writer()
	go c.renew()
	go c.follow(st)
	if readyErr != nil {
		c.End(service.CallEndDisconnected)
	}
	return c, nil
}

// maxOutQueue 限制下行发送队列长度，避免慢消费端阻塞 outputMu 或无限堆积内存。
const maxOutQueue = 512

// errOutBackpressure 表示下行队列已满，必须断开慢连接。
var errOutBackpressure = errors.New("call outbound queue full")

// Call 是一个进行中的 Call。
type Call struct {
	m       *Manager
	sid, id string
	// meterID 是 CallStarted 的事件 ID，绑定媒体流与计量。
	meterID      string
	businessLine string
	rt           realtime.Session
	out          func(*v2.CallEvent) error
	outCancel    func(*v2.StreamCancelled) error
	backlog      int
	terminalID   string
	features     *v2.StreamFeatures

	// ctx 是媒体与任务的上下文，结束时立即取消；wctx 是写入转写的上下文，结束时等已收下的转写写完（有界）再取消。
	ctx     context.Context
	cancel  context.CancelFunc
	wctx    context.Context
	wcancel context.CancelFunc
	wg      sync.WaitGroup
	// outQ 串行化异步下行发送，避免网络写入阻塞 outputMu；不纳入 wg，防止永久卡死的对端阻塞 finish。
	outQ       chan func() error
	outDrained chan struct{}
	// writes 在结束时关闭（持有 mu、ended 置位之后），drained 在写入协程写完其中全部转写后关闭。
	writes       chan func()
	drained      chan struct{}
	done         chan struct{}
	once         sync.Once
	evidenceWake chan struct{}
	evidenceDone chan struct{}
	// evidence 与各窗口的进展由 mu 保护。
	evidence       []*response
	evidenceFailed bool

	// 输出与封代共用一把锁。持有 outputMu 时可短暂取得 mu，网络写入不持有 outputMu 或 mu。
	outputMu                   sync.Mutex
	outClosed                  bool
	generation, sentGeneration uint64
	responseIDs                map[string]struct{}
	remoteCancels              map[string]*remoteCancel

	mu sync.Mutex
	// buf 是尚未转发的上行音频。
	buf   []byte
	muted bool
	// resp 是正在进行的回复；toolsPending 是挂起的工具调用数。
	resp           *response
	toolGeneration toolGeneration
	toolsPending   int
	toolCallbacks  map[toolCallbackKey]struct{}
	toolWaiters    map[string]toolWaiter
	ended          bool

	observer callapi.Observer
	replies  callapi.ToolReplies
}

type response struct {
	id                                                       string
	generation, audioChunks, sentChunks, textChunks, samples uint64
	done, cancelled                                          bool
	text                                                     strings.Builder
	sayText                                                  string
	textOverflow, reviewPending                              bool
	reviewText                                               string
	reviewed                                                 service.ReviewedCallText
	playback                                                 playbackWindow
}

// ID 返回 Call ID。
func (c *Call) ID() string { return c.id }

// Done 在 Call 结束后关闭。
func (c *Call) Done() <-chan struct{} { return c.done }

func (c *Call) modelActive() bool {
	lease, ok := c.rt.(interface{ Active() bool })
	return !ok || lease.Active()
}

func (c *Call) modelOwnershipLost() bool {
	lease, ok := c.rt.(interface{ OwnershipLost() bool })
	return ok && lease.OwnershipLost()
}

func (c *Call) send(e *v2.CallEvent) {
	c.outputMu.Lock()
	c.mu.Lock()
	ended := c.ended
	c.mu.Unlock()
	var err error
	if !ended && c.modelActive() {
		err = c.sendLocked(e)
	}
	c.outputMu.Unlock()
	if err != nil {
		c.End(service.CallEndDisconnected)
	}
}

func (c *Call) sendLocked(e *v2.CallEvent) error {
	e.CallId = c.id
	return c.enqueueOutLocked(func() error { return c.out(e) })
}

func (c *Call) enqueueOutLocked(fn func() error) error {
	if c.outClosed {
		return nil
	}
	if c.outQ == nil {
		return fn()
	}
	select {
	case c.outQ <- fn:
		return nil
	default:
		return errOutBackpressure
	}
}

func (c *Call) sender() {
	defer close(c.outDrained)
	for fn := range c.outQ {
		if err := fn(); err != nil {
			c.End(service.CallEndDisconnected)
			return
		}
	}
}

// Audio 接收设备的麦克风音频（PCM 16 位、16 kHz）。积压超过上限时丢弃最旧的。
func (c *Call) Audio(pcm []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.muted || c.ended || len(pcm) == 0 {
		return
	}
	maxBytes := c.backlog * realtime.FrameBytes
	if maxBytes <= 0 {
		return
	}
	total := len(c.buf) + len(pcm)
	if total <= maxBytes {
		c.buf = append(c.buf, pcm...)
		return
	}
	// 先计算需丢弃的整帧字节数，避免超大 pcm 直接 append 造成临时大内存分配。
	drop := total - maxBytes
	drop += (realtime.FrameBytes - drop%realtime.FrameBytes) % realtime.FrameBytes
	if drop >= total {
		metrics.CallAudioDropped.WithLabelValues().Add(float64(total / realtime.FrameBytes))
		c.buf = nil
		return
	}
	metrics.CallAudioDropped.WithLabelValues().Add(float64(drop / realtime.FrameBytes))
	next := make([]byte, total-drop)
	if drop >= len(c.buf) {
		copy(next, pcm[drop-len(c.buf):])
	} else {
		kept := copy(next, c.buf[drop:])
		copy(next[kept:], pcm)
	}
	c.buf = next
}

// Control 处理设备的控制消息。
func (c *Call) Control(control *v2.CallControl) {
	if stream := control.GetStreamId(); stream != "" && stream != c.meterID {
		return
	}
	a := control.GetAction()
	switch a {
	case v2.CallAction_CALL_ACTION_MUTE, v2.CallAction_CALL_ACTION_UNMUTE:
		muted := a == v2.CallAction_CALL_ACTION_MUTE
		c.mu.Lock()
		c.muted, c.buf = muted, nil
		c.mu.Unlock()
		if err := c.rt.Mute(muted); err != nil {
			c.End(service.CallEndProvider)
		}
	case v2.CallAction_CALL_ACTION_INTERRUPT:
		c.cancelOutput(control.GetGeneration(), control.GetCancelId(), "interrupted", true, time.Now(), nil)
	case v2.CallAction_CALL_ACTION_HANGUP:
		c.End(service.CallEndHangup)
	}
}

// End 结束 Call：立即关闭语音模型会话、停止中转；已收下的转写写完之后记录 CallEnded、通知设备，
// 全部完成后关闭 Done。可重复调用。
func (c *Call) End(reason string) { c.end(reason, true) }

// drainTimeout 是结束时等待已收下的转写写完的上限（内容安全检查与写日志）。
const drainTimeout = 5 * time.Second

// end 的 record 为 false 时不写 CallEnded：Call 已在日志中结束（被取代、Session 已关闭或删除）。
func (c *Call) end(reason string, record bool) {
	c.once.Do(func() {
		if c.modelOwnershipLost() {
			// 只用已持久化的播放证据，由现有 Call 结束事务补写保守 FINAL。
			reason = service.CallEndGatewayLost
			c.wcancel()
			c.mu.Lock()
			c.evidenceFailed = true
			c.mu.Unlock()
		}
		started := time.Now()
		c.outputMu.Lock()
		c.mu.Lock()
		cancelled := c.sealLocked(0, "", reason)
		c.ended = true
		for _, r := range c.evidence {
			c.sealEvidenceLocked(r, reason, r.playback.cancelID)
		}
		c.wakeEvidence()
		close(c.writes) // 不再收下新的转写（recordLocked 持有 mu 并检查 ended）
		c.mu.Unlock()
		_ = c.writeCancellation(cancelled, started)
		c.outClosed = true
		if c.outQ != nil {
			close(c.outQ)
		}
		for id, p := range c.remoteCancels {
			c.finishRemote(id, p, false)
		}
		c.outputMu.Unlock()
		// 正常关停先让模型网关记录关闭原因。提供商异常和租约丢失沿取消上下文传递。
		if reason == service.CallEndProvider || reason == service.CallEndGatewayLost {
			c.cancel()
		}
		_ = c.rt.Close()
		c.cancel()
		metrics.CallsActive.Dec()
		metrics.CallsEnded.WithLabelValues(reason).Inc()
		// 收尾在另一个协程中：end 可能由写入协程自己调用（写入失败），不能在这里等它。
		go c.finish(reason, record)
	})
}

// finish 等已收下的转写写完，再记录结束：用户说完立即挂断时，最后一句话不丢，且排在 CallEnded 之前。
func (c *Call) finish(reason string, record bool) {
	drained, evidenceDone, outDrained := c.drained, c.evidenceDone, c.outDrained
	outTimedOut := false
	timer := time.NewTimer(drainTimeout + c.m.evidenceWindow())
	defer timer.Stop()
	for drained != nil || evidenceDone != nil || outDrained != nil {
		select {
		case <-drained:
			drained = nil
		case <-evidenceDone:
			evidenceDone = nil
		case <-outDrained:
			outDrained = nil
		case <-timer.C:
			c.m.log().Warn("call writes not drained", "session", c.sid, "call", c.id)
			c.wcancel()
			<-c.drained
			<-c.evidenceDone
			drained, evidenceDone = nil, nil
			c.evidenceFailed = true
			if outDrained != nil {
				outDrained = nil
				outTimedOut = true
			}
		}
	}
	c.wcancel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if record {
		if err := c.m.Service.EndCallStream(ctx, c.sid, c.id, c.meterID, reason, !c.evidenceFailed); err != nil && !errors.Is(err, service.ErrNotFound) {
			c.m.log().Warn("call end not recorded", "session", c.sid, "call", c.id, "err_code", tracing.ErrorCode(err))
		}
	}
	if !outTimedOut {
		_ = c.out(&v2.CallEvent{CallId: c.id, Kind: &v2.CallEvent_Ended{Ended: &v2.CallEnded{CallId: c.id, Reason: reason}}})
	}
	c.wg.Wait()
	close(c.done)
}

// speakNow 立即申请播报；是否已播放由后续播放证据决定。
func (c *Call) speakNow(text string) {
	c.say(text, nil, false)
}

func (c *Call) say(text string, context []realtime.Turn, idleOnly bool) bool {
	started := time.Now()
	c.outputMu.Lock()
	c.mu.Lock()
	busy := c.toolsPending > 0 || c.resp != nil && !c.resp.done && !c.resp.cancelled
	if c.ended || text == "" || idleOnly && busy {
		c.mu.Unlock()
		c.outputMu.Unlock()
		return false
	}
	cancelled := c.sealLocked(0, "", "replaced")
	c.resp = &response{sayText: text}
	c.mu.Unlock()
	outErr := c.writeCancellation(cancelled, started)
	if len(context) != 0 {
		_ = c.rt.AddContext(context)
	}
	err := c.rt.Say(text)
	c.outputMu.Unlock()
	if outErr != nil {
		c.End(service.CallEndDisconnected)
	} else if err != nil {
		c.End(service.CallEndProvider)
	}
	return true
}

func (c *Call) notifyIdle() {
	if c.observer != nil {
		c.observer.OnTurnIdle()
	}
}

type mediaOutput struct{ c *Call }

func (m mediaOutput) ToolResult(toolCallID, text string) { m.c.toolResult(toolCallID, text) }

func (m mediaOutput) TaskStatus(execID, status string) {
	m.c.send(&v2.CallEvent{Kind: &v2.CallEvent_Task{Task: &v2.CallTask{ExecId: execID, Status: status}}})
}

func (m mediaOutput) TrySay(text string, context []realtime.Turn) bool {
	return m.c.say(text, context, true)
}
