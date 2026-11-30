// Package call 中转 Call（全双工语音通话，docs/design/m3-call.md，ADR-0027）：设备经 Connection 送来麦克风音频，
// 这里按实时节奏转给语音模型，并把播放证据与符合条件的转写经 service 写入日志。
//
// 语音模型只有一个工具 run_task：需要能力的工作交给 Session 的 Agent 作为后台 Run 执行（ADR-0005）。
// 短任务在工具调用挂起期间完成，结果作为工具结果交还模型，由它自然地说出；长任务先回答"在后台进行"，
// 结束后由这里在通话空闲时播报。Run 等待审批或提问时同样告知模型或播报。
//
// 媒体状态随网关进程退出，由通话租约触发保守结清。
package call

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/feed"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/realtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
)

type Manager struct {
	Service  *service.Service
	Realtime *realtime.Gateway
	// Feed 用于跟随 Session 的日志：派生 Run 的进展、Call 被取代或 Session 被关闭。
	Feed  feed.Source
	Meter *usage.Meter
	// HoldFor 是 run_task 挂起等待 Run 结果的时长，默认 20 秒：短任务的结果由模型自然地说出；
	// 超过它先回答"在后台进行"，结束后再播报。实测挂起 30 秒模型仍正常回复。
	HoldFor time.Duration
	// MaxBacklog 是上行音频积压的上限（帧），默认 15（300 ms）：网络抖动后积压的音频超出时丢弃最旧的，
	// 使对话延迟有界。
	MaxBacklog int
	// EvidenceWindow 是预计播完或打断后继续接收播放确认的时长，默认 300 ms。
	EvidenceWindow time.Duration
	// PlaybackGrace 是估算播放结束时给排队和传输留出的宽限，默认 1 秒。
	PlaybackGrace time.Duration
	EvidenceText  model.CallEvidenceText
	Logger        *slog.Logger
}

func (m *Manager) log() *slog.Logger {
	if m.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return m.Logger
}

func (m *Manager) holdFor() time.Duration {
	if m.HoldFor == 0 {
		return 20 * time.Second
	}
	return m.HoldFor
}

var (
	// ErrNotSupported 表示 Session 的 AgentDef 没有配置通话，或其实时语音模型未配置。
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
}

// Start 打开实时语音模型、记录 CallStarted，开始中转。out 把消息发给发起的设备（可被并发调用，须自行串行化）；
// 成功时先发出 CallReady。调用方须已确认设备有权访问该 Session。
func (m *Manager) Start(ctx context.Context, req StartRequest, out func(*v1.CallEvent) error) (*Call, error) {
	st, err := m.Service.Load(ctx, req.SessionID)
	if err != nil {
		return nil, err
	}
	def, err := m.Service.Agents.Get(st.Agent)
	if err != nil {
		return nil, err
	}
	cfg := def.Call
	if cfg.Model == "" || m.Realtime == nil || !m.Realtime.Has(cfg.Model) {
		return nil, ErrNotSupported
	}
	rt, err := m.Realtime.Open(ctx, cfg.Model, realtime.Config{Instructions: cfg.Instructions, Voice: cfg.Voice,
		Tools: []realtime.Tool{RunTaskTool}, History: RecentTurns(st, maxHistoryTurns, m.EvidenceText)})
	if err != nil {
		m.log().Warn("realtime open failed", "session", req.SessionID, "model", cfg.Model, "err", err)
		return nil, fmt.Errorf("%w: %v", ErrProvider, err)
	}
	cs, err := m.Service.StartCall(ctx, service.StartCallRequest{SessionID: req.SessionID, CallID: req.CallID,
		DeviceID: req.DeviceID, Model: cfg.Model, Voice: cfg.Voice})
	if err != nil {
		rt.Close()
		return nil, err
	}
	// 从 CallStarted 之后跟随日志（写入后的投影，而不是重新加载：那可能已跨过此后的取代或关闭）。
	st = cs.State
	backlog := m.MaxBacklog
	if backlog == 0 {
		backlog = 15
	}
	c := &Call{m: m, sid: req.SessionID, id: req.CallID, meterID: cs.MeterID, model: cfg.Model, agent: def.Name + "@" + def.Version,
		scope: usage.Scope{SessionID: req.SessionID, BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()},
		rt:    rt, out: out, outCancel: req.Cancelled, backlog: backlog,
		terminalID: req.DeviceID, features: req.Features,
		evidenceWake: make(chan struct{}, 1), evidenceDone: make(chan struct{}),
		responseIDs: map[string]struct{}{}, remoteCancels: map[string]*remoteCancel{}, writes: make(chan func(), 64), drained: make(chan struct{}), done: make(chan struct{}),
		runs: map[string]*runState{}, watches: map[string]*watch{}, changed: make(chan struct{})}
	c.ctx, c.cancel = context.WithCancel(context.WithoutCancel(ctx))
	c.wctx, c.wcancel = context.WithCancel(context.WithoutCancel(ctx))
	metrics.CallsActive.Inc()
	c.wg.Add(5)
	go c.writeEvidence()
	c.send(&v1.CallEvent{Kind: &v1.CallEvent_Ready{Ready: &v1.CallReady{Model: cfg.Model, Voice: cfg.Voice,
		InputSampleRate: realtime.InputSampleRate, OutputSampleRate: realtime.OutputSampleRate,
		StreamId: cs.MeterID, EffectiveFeatures: req.Features}}})
	go c.pace()
	go c.listen()
	go c.writer()
	go c.renew()
	go c.follow(st)
	return c, nil
}

const maxHistoryTurns = 20

// RecentTurns 是放入语音模型上下文的近期对话：用户的输入、助手的回复与之前通话中的话（不含调用与结果），
// 每句至多 300 字。之前的对话被压缩过时，以摘要开头。
func RecentTurns(st *session.State, n int, evidenceText ...model.CallEvidenceText) []realtime.Turn {
	clip := func(s string) string {
		s = strings.TrimSpace(s)
		if utf8.RuneCountInString(s) > 300 {
			s = string([]rune(s)[:300]) + "……"
		}
		return s
	}
	var turns []realtime.Turn
	add := func(role, text string) {
		if text = clip(text); text != "" {
			turns = append(turns, realtime.Turn{Role: role, Text: text})
		}
	}
	for _, e := range st.History {
		switch p := e.GetPayload().(type) {
		case *v1.Event_RunRequested:
			if p.RunRequested.GetFromCall() == "" {
				add("user", textOf(p.RunRequested.GetInput()))
			}
		case *v1.Event_Steered:
			if p.Steered.GetFromCall() == "" {
				add("user", textOf(p.Steered.GetInput()))
			}
		case *v1.Event_AssistantMessage:
			add("assistant", textOf(p.AssistantMessage.GetContent()))
		case *v1.Event_CallTranscript:
			add(p.CallTranscript.GetRole(), model.CallPlaybackLabel(p.CallTranscript)+p.CallTranscript.GetText())
		case *v1.Event_StreamEvidenceRecorded:
			if len(evidenceText) > 0 && evidenceText[0] != nil {
				add("user", evidenceText[0](p.StreamEvidenceRecorded))
			}
		}
	}
	if len(turns) > n {
		turns = turns[len(turns)-n:]
	}
	if c := st.Compaction; c != nil {
		turns = append([]realtime.Turn{{Role: "user", Text: "（之前对话的摘要）" + clip(textOf(c.GetSummary()))}}, turns...)
	}
	return turns
}

func textOf(blocks []*v1.ContentBlock) string {
	var b strings.Builder
	for _, x := range blocks {
		b.WriteString(x.GetText().GetText())
	}
	return b.String()
}

// Call 是一个进行中的 Call。
type Call struct {
	m       *Manager
	sid, id string
	// meterID 是计量标识（service.CallStart.MeterID），每轮的用量记为 "call_<meterID>/<轮次>"。
	meterID    string
	model      string
	agent      string
	scope      usage.Scope
	rt         realtime.Session
	out        func(*v1.CallEvent) error
	outCancel  func(*v1.StreamCancelled) error
	backlog    int
	terminalID string
	features   *v1.StreamFeatures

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
	turns          int

	// 输出与封代共用一把锁。持有 outputMu 时可短暂取得 mu，网络写入不持有 mu。
	outputMu                   sync.Mutex
	generation, sentGeneration uint64
	responseIDs                map[string]struct{}
	remoteCancels              map[string]*remoteCancel

	mu sync.Mutex
	// buf 是尚未转发的上行音频。
	buf   []byte
	muted bool
	// resp 是正在进行的回复；toolsPending 是挂起的工具调用数；speak 是等通话空闲时播报的内容。
	resp         *response
	toolsPending int
	speak        []string
	// runs 是跟随日志得到的、本 Call 开始之后各 Run 的进展；watches 是派生任务所在的 Run。
	runs    map[string]*runState
	watches map[string]*watch
	// changed 在 runs 更新时关闭并换新，唤醒等待的 watch。
	changed chan struct{}
	ended   bool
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

func (c *Call) send(e *v1.CallEvent) {
	c.outputMu.Lock()
	c.mu.Lock()
	ended := c.ended
	c.mu.Unlock()
	var err error
	if !ended {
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
		c.cancel()
		c.rt.Close()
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
		case realtime.UsageReport:
			c.turns++
			c.meter(ev.Usage, fmt.Sprintf("call_%s/%d", c.meterID, c.turns))
		case realtime.Failed:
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
	if c.ended || ev.ResponseID == "" {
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
		if r == nil || r.id != "" {
			if r != nil && !r.done {
				replaced = c.sealLocked(r.generation, "", "replaced")
			}
			r = &response{}
			c.resp = r
		}
		c.generation++
		r.id, r.generation = ev.ResponseID, c.generation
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
	if c.ended || r == nil || r.id != id || id == "" || r.cancelled || r.done {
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
	c.flushSpeech()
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
			c.speakNow(moderation.Refusal)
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

func (c *Call) meter(u realtime.Usage, id string) {
	if c.m.Meter != nil {
		c.m.Meter.Call(c.ctx, c.scope, id, c.agent, c.model, usage.CallTokens{InputText: u.InputText, InputAudio: u.InputAudio,
			CachedInput: u.CachedInput, OutputText: u.OutputText, OutputAudio: u.OutputAudio}, time.Now())
	}
	// 配额在通话中用尽时挂断（与 Run 在下一次模型调用前检查相同）。
	q := c.m.Service.Quotas
	if q.Enabled(c.scope.BusinessLine) {
		p, err := q.Check(c.ctx, c.scope.BusinessLine, c.scope.EndUser, time.Now())
		if err == nil && p != nil {
			c.End(service.CallEndQuota)
		}
	}
}

// speakNow 立即让模型朗读 text，转写随对应的播放证据结清。
func (c *Call) speakNow(text string) {
	started := time.Now()
	c.outputMu.Lock()
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		c.outputMu.Unlock()
		return
	}
	cancelled := c.sealLocked(0, "", "replaced")
	c.resp = &response{sayText: text}
	c.mu.Unlock()
	outErr := c.writeCancellation(cancelled, started)
	err := c.rt.Say(text)
	c.outputMu.Unlock()
	if outErr != nil {
		c.End(service.CallEndDisconnected)
	} else if err != nil {
		c.End(service.CallEndProvider)
	}
}

// enqueueSpeech 在通话空闲（没有进行中的回复与挂起的工具调用）时播报 text；忙时排队。
func (c *Call) enqueueSpeech(text string) {
	c.mu.Lock()
	c.speak = append(c.speak, text)
	c.mu.Unlock()
	c.flushSpeech()
}

func (c *Call) flushSpeech() {
	c.mu.Lock()
	if c.resp != nil && !c.resp.done && !c.resp.cancelled || c.toolsPending > 0 || len(c.speak) == 0 || c.ended {
		c.mu.Unlock()
		return
	}
	text := c.speak[0]
	c.speak = c.speak[1:]
	c.resp = &response{}
	c.mu.Unlock()
	// 后台结果是给语音模型的新信息，播放记录随对应代次结清。
	_ = c.rt.AddContext([]realtime.Turn{{Role: "user", Text: "（后台任务有了新进展）"}, {Role: "user", Text: text}})
	c.speakNow(text)
}

// toolCall 处理模型的函数调用。
func (c *Call) toolCall(ev realtime.Event) {
	if ev.Name != RunTask {
		_ = c.rt.ToolResult(ev.CallID, fmt.Sprintf("没有名为 %s 的工具；需要做事时用 %s。", ev.Name, RunTask))
		return
	}
	var args struct {
		Task string `json:"task"`
	}
	if err := json.Unmarshal([]byte(ev.Arguments), &args); err != nil || strings.TrimSpace(args.Task) == "" {
		_ = c.rt.ToolResult(ev.CallID, "参数错误：task 不能为空，请写清楚要做什么。")
		return
	}
	c.mu.Lock()
	c.toolsPending++
	c.mu.Unlock()
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.task(ev.CallID, args.Task)
	}()
}

// toolResult 回传工具结果，结束一次挂起。
func (c *Call) toolResult(toolCallID, text string) {
	c.mu.Lock()
	c.toolsPending--
	c.mu.Unlock()
	if err := c.rt.ToolResult(toolCallID, text); err != nil && c.ctx.Err() == nil {
		c.End(service.CallEndProvider)
	}
	c.flushSpeech()
}

// task 把任务交给 Session 的 Agent，并跟随它所在的 Run。
func (c *Call) task(toolCallID, text string) {
	res, err := c.m.Service.SubmitFromCall(c.ctx, c.sid, c.id, c.id+"/"+toolCallID, []*v1.ContentBlock{
		{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: text}}}})
	var exceeded *usage.ExceededError
	switch {
	case err == nil:
	case errors.Is(err, moderation.ErrRejected):
		c.toolResult(toolCallID, "这个任务没有通过内容安全检查，不能执行。请告诉用户换个说法。")
		return
	case errors.As(err, &exceeded):
		c.toolResult(toolCallID, "用户今天的额度已经用完，任务不能执行。请告诉用户。")
		return
	case errors.Is(err, service.ErrConflict), errors.Is(err, service.ErrNotFound):
		c.toolResult(toolCallID, "任务没有提交成功。")
		c.end(c.endedReason(), false)
		return
	default:
		if c.ctx.Err() == nil {
			c.m.log().Warn("call task submit failed", "session", c.sid, "call", c.id, "err", err)
			c.toolResult(toolCallID, "任务暂时提交不了，请告诉用户稍后再试。")
		}
		return
	}
	status := "started"
	switch {
	case res.Answered != "":
		status = "answered"
	case res.Steered:
		status = "steered"
	}
	if res.Answered != "" {
		c.answered(res.RunID, res.Answered)
	}
	c.send(&v1.CallEvent{Kind: &v1.CallEvent_Task{Task: &v1.CallTask{RunId: res.RunID, Status: status}}})
	c.watchRun(res.RunID, toolCallID)
}
