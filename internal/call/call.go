// Package call 中转 Call（全双工语音通话，ADR-0076，ADR-0027）：设备经 Connection 送来麦克风音频，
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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/call/callapi"
	"yanshi/internal/feed"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/moderation"
	"yanshi/internal/realtime"
	"yanshi/internal/service"
	"yanshi/internal/usage"
)

type Orchestrator = callapi.Orchestrator

type Manager struct {
	Service               *service.Service
	Gateway               *modelgw.Gateway
	Orchestrator          Orchestrator
	AllowedRealtimeModels func(*v1.AgentRef) []string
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
	ErrNotSupported = fmt.Errorf("%w: the agent does not support calls", service.ErrInvalid)
	// ErrProvider 表示无法连接实时语音模型。
	ErrProvider = errors.New("realtime model unavailable")
)

type StartRequest struct {
	SessionID string
	CallID    string
	DeviceID  string
	Features  *v1.StreamFeatures
	Cancelled func(*v1.StreamCancelled) error
	// Connected 在握手成功后、CallReady 发出前同步登记媒体接收方。
	Connected func(*Call)
}

// Start 打开实时语音模型、记录 CallStarted，开始中转。out 把消息发给发起的设备（可被并发调用，须自行串行化）；
// 成功时先发出 CallReady。调用方须已确认设备有权访问该 Session。
func (m *Manager) Start(ctx context.Context, req StartRequest, out func(*v1.CallEvent) error) (*Call, error) {
	st, err := m.Service.Load(ctx, req.SessionID)
	if err != nil {
		return nil, err
	}
	if m.Orchestrator == nil || m.AllowedRealtimeModels == nil {
		return nil, ErrNotSupported
	}
	allowed := m.AllowedRealtimeModels(st.Agent)
	view := callapi.CallView{
		SessionID:    st.SessionID,
		BusinessLine: st.Created.GetBusinessLine(),
		EndUser:      st.Created.GetEndUser(),
		CallID:       req.CallID,
		FactsThrough: st.Seq,
		Agent:        &v1.AgentRef{Name: st.Agent.GetName(), Version: st.Agent.GetVersion()},
	}
	if st.Compaction != nil {
		view.Compaction = &v1.ContextCompacted{Summary: model.TextBlocks(model.Text(st.Compaction.GetSummary()))}
	}
	for _, e := range st.History {
		if fact := historyEvent(e); fact != nil {
			view.History = append(view.History, fact)
		}
	}
	plan, err := m.Orchestrator.Prepare(view)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(allowed, plan.Model) || !m.Gateway.HasRealtime(plan.Model) {
		return nil, ErrNotSupported
	}
	a := modelgw.Admission{
		Scope: usage.Scope{SessionID: req.SessionID, BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()},
		Agent: st.Agent.GetName() + "@" + st.Agent.GetVersion(), AllowedModels: allowed,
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
			case openErr == nil, errors.Is(openErr, usage.ErrExceeded):
				return openErr
			case errors.Is(openErr, modelgw.ErrDeleted):
				return service.ErrNotFound
			default:
				m.log().Warn("realtime open failed", "session", req.SessionID, "model", plan.Model, "err", openErr)
				return fmt.Errorf("%w: %v", ErrProvider, openErr)
			}
		}})
	if err != nil {
		if rt != nil {
			rt.Close()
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
	c := &Call{m: m, sid: req.SessionID, id: req.CallID, meterID: cs.MeterID, businessLine: a.Scope.BusinessLine,
		rt: rt, out: out, outCancel: req.Cancelled, backlog: backlog,
		terminalID: req.DeviceID, features: req.Features,
		evidenceWake: make(chan struct{}, 1), evidenceDone: make(chan struct{}),
		responseIDs: map[string]struct{}{}, remoteCancels: map[string]*remoteCancel{}, writes: make(chan func(), 64), drained: make(chan struct{}), done: make(chan struct{}),
		replies: m.Orchestrator.Replies()}
	c.ctx, c.cancel = mediaCtx, stopMedia
	c.wctx, c.wcancel = context.WithCancel(context.WithoutCancel(ctx))
	c.observer = m.Orchestrator.Attach(c.ctx, runSeed(st), mediaOutput{c})
	metrics.CallsActive.Inc()
	c.wg.Add(5)
	go c.writeEvidence()
	if req.Connected != nil {
		req.Connected(c)
	}
	c.send(&v1.CallEvent{Kind: &v1.CallEvent_Ready{Ready: &v1.CallReady{Model: plan.Model, Voice: plan.Config.Voice,
		InputSampleRate: realtime.InputSampleRate, OutputSampleRate: realtime.OutputSampleRate,
		StreamId: cs.MeterID, EffectiveFeatures: req.Features}}})
	go c.pace()
	go c.listen()
	go c.writer()
	go c.renew()
	go c.follow(st)
	return c, nil
}

// Call 是一个进行中的 Call。
type Call struct {
	m       *Manager
	sid, id string
	// meterID 是 CallStarted 的事件 ID，绑定媒体流与计量。
	meterID      string
	businessLine string
	rt           realtime.Session
	out          func(*v1.CallEvent) error
	outCancel    func(*v1.StreamCancelled) error
	backlog      int
	terminalID   string
	features     *v1.StreamFeatures

	// ctx 是媒体与任务的上下文，结束时立即取消；wctx 是写入转写的上下文，结束时等已收下的转写写完（有界）再取消。
	ctx     context.Context
	cancel  context.CancelFunc
	wctx    context.Context
	wcancel context.CancelFunc
	wg      sync.WaitGroup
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

	// 输出与封代共用一把锁。持有 outputMu 时可短暂取得 mu，网络写入不持有 mu。
	outputMu                   sync.Mutex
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

func (c *Call) send(e *v1.CallEvent) {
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

func (c *Call) sendLocked(e *v1.CallEvent) error {
	e.CallId = c.id
	return c.out(e)
}

// Audio 接收设备的麦克风音频（PCM 16 位、16 kHz）。积压超过上限时丢弃最旧的。
func (c *Call) Audio(pcm []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.muted || c.ended {
		return
	}
	c.buf = append(c.buf, pcm...)
	if max := c.backlog * realtime.FrameBytes; len(c.buf) > max {
		drop := len(c.buf) - max
		drop += (realtime.FrameBytes - drop%realtime.FrameBytes) % realtime.FrameBytes
		metrics.CallAudioDropped.WithLabelValues().Add(float64(drop / realtime.FrameBytes))
		c.buf = append([]byte(nil), c.buf[drop:]...)
	}
}

// Control 处理设备的控制消息。
func (c *Call) Control(control *v1.CallControl) {
	if stream := control.GetStreamId(); stream != "" && stream != c.meterID {
		return
	}
	a := control.GetAction()
	switch a {
	case v1.CallAction_CALL_ACTION_MUTE, v1.CallAction_CALL_ACTION_UNMUTE:
		muted := a == v1.CallAction_CALL_ACTION_MUTE
		c.mu.Lock()
		c.muted, c.buf = muted, nil
		c.mu.Unlock()
		if err := c.rt.Mute(muted); err != nil {
			c.End(service.CallEndProvider)
		}
	case v1.CallAction_CALL_ACTION_INTERRUPT:
		c.cancelOutput(control.GetGeneration(), control.GetCancelId(), "interrupted", true, time.Now(), nil)
	case v1.CallAction_CALL_ACTION_HANGUP:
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
		for id, p := range c.remoteCancels {
			c.finishRemote(id, p, false)
		}
		c.outputMu.Unlock()
		// 正常关停先让模型网关记录关闭原因。提供商异常和租约丢失沿取消上下文传递。
		if reason == service.CallEndProvider || reason == service.CallEndGatewayLost {
			c.cancel()
		}
		c.rt.Close()
		c.cancel()
		metrics.CallsActive.Dec()
		metrics.CallsEnded.WithLabelValues(reason).Inc()
		// 收尾在另一个协程中：end 可能由写入协程自己调用（写入失败），不能在这里等它。
		go c.finish(reason, record)
	})
}

// finish 等已收下的转写写完，再记录结束：用户说完立即挂断时，最后一句话不丢，且排在 CallEnded 之前。
func (c *Call) finish(reason string, record bool) {
	drained, evidenceDone := c.drained, c.evidenceDone
	timer := time.NewTimer(drainTimeout + c.m.evidenceWindow())
	defer timer.Stop()
	for drained != nil || evidenceDone != nil {
		select {
		case <-drained:
			drained = nil
		case <-evidenceDone:
			evidenceDone = nil
		case <-timer.C:
			c.m.log().Warn("call writes not drained", "session", c.sid, "call", c.id)
			c.wcancel()
			<-c.drained
			<-c.evidenceDone
			drained, evidenceDone = nil, nil
			c.evidenceFailed = true
		}
	}
	c.wcancel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if record {
		if err := c.m.Service.EndCallStream(ctx, c.sid, c.id, c.meterID, reason, !c.evidenceFailed); err != nil && !errors.Is(err, service.ErrNotFound) {
			c.m.log().Warn("call end not recorded", "session", c.sid, "call", c.id, "err", err)
		}
	}

	_ = c.out(&v1.CallEvent{CallId: c.id, Kind: &v1.CallEvent_Ended{Ended: &v1.CallEnded{CallId: c.id, Reason: reason}}})
	c.wg.Wait()
	close(c.done)
}

// pace 按 20 ms 的节拍把上行音频转给模型；没有音频时发静音：模型依赖连续的音频流（实测节奏偏离会报错）。
func (c *Call) pace() {
	defer c.wg.Done()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	silence := make([]byte, realtime.FrameBytes)
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-tick.C:
		}
		c.mu.Lock()
		if c.muted {
			c.mu.Unlock()
			continue
		}
		frame := silence
		if len(c.buf) >= realtime.FrameBytes {
			frame = c.buf[:realtime.FrameBytes:realtime.FrameBytes]
			c.buf = c.buf[realtime.FrameBytes:]
		}
		c.mu.Unlock()
		if !c.modelActive() {
			return
		}
		if err := c.rt.Audio(frame); err != nil {
			if c.ctx.Err() == nil {
				c.m.log().Warn("realtime audio failed", "call", c.id, "err", err)
				c.End(service.CallEndProvider)
			}
			return
		}
	}
}

// listen 处理模型的事件。
func (c *Call) listen() {
	defer c.wg.Done()
	for {
		var ev realtime.Event
		var ok bool
		select {
		case <-c.ctx.Done():
			return
		case ev, ok = <-c.rt.Events():
		}
		if !ok {
			c.End(service.CallEndProvider)
			return
		}
		if ev.Kind != realtime.Failed && !c.modelActive() {
			c.End(service.CallEndProvider)
			return
		}
		switch ev.Kind {
		case realtime.SpeechStarted:
			c.clearCancelledSay()
			// VAD 由模型执行。再次发无目标的取消可能停掉模型已经开始的下一次回复。
			cancelled := c.cancelOutput(0, "", "speech_started", false, time.Now(), nil)
			if !cancelled {
				c.send(&v1.CallEvent{Kind: &v1.CallEvent_Speech{Speech: &v1.CallSpeech{}}})
			}
		case realtime.UserTranscript:
			c.clearCancelledSay()
			c.send(&v1.CallEvent{Kind: &v1.CallEvent_Text{Text: &v1.CallText{Role: "user", Text: ev.Text, Final: ev.Final}}})
			if ev.Final {
				c.record("user", ev.Text, false)
			}
		case realtime.AssistantText:
			c.assistantText(ev)
		case realtime.AssistantAudio:
			c.assistantAudio(ev)
		case realtime.ResponseDone:
			c.responseDone(ev.ResponseID)
		case realtime.ResponseCancelled:
			c.remoteTerminated(ev.ResponseID)
			c.mu.Lock()
			r := c.resp
			c.mu.Unlock()
			if r != nil && r.id == ev.ResponseID && r.id != "" {
				c.cancelOutput(0, "", "provider_cancelled", false, time.Now(), r)
			}
		case realtime.ToolCall:
			c.toolCall(ev)
		case realtime.Failed:
			if errors.Is(ev.Err, usage.ErrExceeded) {
				c.End(service.CallEndQuota)
				return
			}
			c.m.log().Warn("realtime session failed", "session", c.sid, "call", c.id, "err", ev.Err)
			c.End(service.CallEndProvider)
			return
		}
	}
}

func (c *Call) assistantText(ev realtime.Event) {
	c.outputMu.Lock()
	err := c.writeAssistant(ev)
	c.outputMu.Unlock()
	if err != nil {
		c.End(service.CallEndDisconnected)
	}
}

func (c *Call) assistantAudio(ev realtime.Event) {
	if len(ev.Audio) == 0 || len(ev.Audio)%2 != 0 {
		metrics.CallOutputAudioDropped.WithLabelValues("invalid_pcm").Inc()
		return
	}
	if ev.ResponseID == "" {
		metrics.CallOutputAudioDropped.WithLabelValues("unattributed").Inc()
		return
	}
	c.assistantText(ev)
}

// writeAssistant 允许文本或音频先认领回复。已经见过的回复 ID 永远不能开启新代。
func (c *Call) writeAssistant(ev realtime.Event) error {
	c.mu.Lock()
	if c.ended || ev.ResponseID == "" || !c.modelActive() {
		c.mu.Unlock()
		return nil
	}
	r := c.resp
	var replaced *v1.StreamCancelled
	started := time.Now()
	if r == nil || r.id != ev.ResponseID {
		if _, seen := c.responseIDs[ev.ResponseID]; seen {
			c.mu.Unlock()
			return nil
		}
		if r != nil && r.id == "" && r.cancelled {
			// 首帧前取消的播报只需封住其回复 ID，没有待结清的输出代次。
			r.id = ev.ResponseID
			c.responseIDs[ev.ResponseID] = struct{}{}
			c.mu.Unlock()
			return nil
		}
		if len(c.evidence) >= maxEvidenceWindows {
			c.mu.Unlock()
			go c.End(service.CallEndError)
			return nil
		}
		if g := c.toolGeneration; g.cancelled && g.matches(ev) {
			c.responseIDs[ev.ResponseID] = struct{}{}
			c.mu.Unlock()
			return nil
		}
		if r == nil || r.id != "" {
			if r != nil && !r.done {
				replaced = c.sealLocked(r.generation, "", "replaced")
			}
			r = &response{}
			c.resp = r
		}
		generation := c.toolGeneration
		c.toolGeneration = toolGeneration{}
		if !generation.matches(ev) || generation.generation != c.generation {
			c.generation++
			generation.generation = c.generation
		}
		r.id, r.generation = ev.ResponseID, generation.generation
		c.evidence = append(c.evidence, r)
		c.responseIDs[ev.ResponseID] = struct{}{}
	}
	if r.cancelled || r.done {
		c.mu.Unlock()
		return nil
	}
	e := &v1.CallEvent{}
	if ev.Kind == realtime.AssistantAudio {
		start := r.samples
		r.audioChunks++
		r.samples += uint64(len(ev.Audio) / 2)
		e.Kind = &v1.CallEvent_Audio{Audio: &v1.CallOutputAudio{Pcm: ev.Audio, ResponseId: r.id,
			Generation: r.generation, ChunkSeq: r.audioChunks, StartSample: start, EndSample: r.samples}}
	} else {
		r.textChunks++
		if ev.Final {
			r.text.Reset()
			r.textOverflow = false
		}
		if !r.textOverflow && len(ev.Text) <= maxResponseTextBytes-r.text.Len() {
			r.text.WriteString(ev.Text)
		} else {
			r.text.Reset()
			r.textOverflow = true
		}
		if r.text.String() != r.reviewText {
			r.reviewed = service.ReviewedCallText{}
		}
		if ev.Final {
			c.queueReviewLocked(r)
		}
		e.Kind = &v1.CallEvent_Text{Text: &v1.CallText{Role: "assistant", Text: ev.Text, Final: ev.Final,
			ResponseId: r.id, Generation: r.generation, ChunkSeq: r.textChunks}}
	}
	c.mu.Unlock()
	if err := c.writeCancellation(replaced, started); err != nil {
		return err
	}
	if !c.modelActive() {
		return nil
	}
	if a := e.GetAudio(); a != nil {
		c.mu.Lock()
		r.sentChunks = a.GetChunkSeq()
		if r.sentChunks == 1 {
			r.playback.firstSent = c.now()
		}
		r.playback.sentAudio(a)
		c.mu.Unlock()
	}
	if err := c.sendLocked(e); err != nil {
		return err
	}
	c.sentGeneration = r.generation
	return nil
}

func (c *Call) responseDone(id string) {
	c.outputMu.Lock()
	c.mu.Lock()
	r := c.resp
	if c.ended || !c.modelActive() || r == nil || r.id != id || id == "" || r.cancelled || r.done {
		c.mu.Unlock()
		c.outputMu.Unlock()
		return
	}
	if r.text.Len() == 0 && !r.textOverflow && len(r.sayText) <= maxResponseTextBytes {
		r.text.WriteString(r.sayText)
	}
	c.queueReviewLocked(r)
	r.done = true
	c.sealEvidenceLocked(r, "response_done", "")
	e := &v1.CallEvent{Kind: &v1.CallEvent_ResponseDone{ResponseDone: &v1.CallResponseDone{ResponseId: id,
		Generation: r.generation, TotalChunks: r.audioChunks, TotalSamples: r.samples}}}
	c.mu.Unlock()
	err := c.sendLocked(e)
	c.outputMu.Unlock()
	if err != nil {
		c.End(service.CallEndDisconnected)
		return
	}
	c.notifyIdle()
}

// record 把一句话交给写入协程（按顺序写日志）。
func (c *Call) record(role, text string, interrupted bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordLocked(role, text, interrupted)
}

func (c *Call) recordLocked(role, text string, interrupted bool) {
	if c.ended {
		return
	}
	t := &v1.CallTranscript{CallId: c.id, Role: role, Text: text, Interrupted: interrupted}
	select {
	case c.writes <- func() { c.write(t) }:
	default:
		// 写入跟不上（存储或内容安全服务过慢）：宁可挂断，也不让未经检查的对话继续。
		go c.End(service.CallEndError)
	}
}

// writer 按顺序写入转写，直到 writes 关闭且其中的都已写完。
func (c *Call) writer() {
	defer c.wg.Done()
	defer close(c.drained)
	for f := range c.writes {
		f()
	}
}

// write 写入一句转写。违规（或无法检查）时中止回复并停止播放；Call 已不在进行中时挂断。
func (c *Call) write(t *v1.CallTranscript) {
	err := c.m.Service.AppendTranscript(c.wctx, c.sid, t)
	switch {
	case err == nil:
	case errors.Is(err, moderation.ErrRejected), errors.Is(err, moderation.ErrUnavailable):
		started := time.Now()
		metrics.CallTranscriptsBlocked.WithLabelValues(t.GetRole()).Inc()
		c.m.log().Info("call transcript blocked", "session", c.sid, "call", c.id, "role", t.GetRole(), "err", err)
		c.cancelOutput(0, "", "moderation", true, started, nil)
		if t.GetRole() == "user" {
			c.speakNow(c.replies.TranscriptBlocked)
		}
	case errors.Is(err, service.ErrConflict), errors.Is(err, service.ErrNotFound):
		c.end(c.endedReason(), false)
	case c.wctx.Err() != nil:
	default:
		c.m.log().Warn("call transcript not recorded", "session", c.sid, "call", c.id, "err", err)
		c.End(service.CallEndError)
	}
}

// endedReason 判断 Call 为何已不在进行中。
func (c *Call) endedReason() string {
	st, err := c.m.Service.Load(context.Background(), c.sid)
	switch {
	case err != nil:
		return service.CallEndSessionClosed
	case st.Closed != nil:
		return service.CallEndSessionClosed
	}
	return service.CallEndReplaced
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

func (m mediaOutput) TaskStatus(runID, status string) {
	m.c.send(&v1.CallEvent{Kind: &v1.CallEvent_Task{Task: &v1.CallTask{RunId: runID, Status: status}}})
}

func (m mediaOutput) TrySay(text string, context []realtime.Turn) bool {
	return m.c.say(text, context, true)
}
