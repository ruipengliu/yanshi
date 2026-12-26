package e2e

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/realtime/fake"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// callClient 是直接说 Connection 协议的会话客户端（Go SDK 的 Call 接口尚未提供）。
type callClient struct {
	t  *testing.T
	ws *websocket.Conn

	mu            sync.Mutex
	events        []*v2.CallEvent
	cancellations []*v2.StreamCancelled
	resps         map[string]*v2.ClientResponse
	n             int
}

func (e *env) dialCall(device string, features ...*v2.StreamFeatures) *callClient {
	e.t.Helper()
	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, e.connURL(), nil)
	if err != nil {
		e.t.Fatal(err)
	}
	ws.SetReadLimit(1 << 20)
	c := &callClient{t: e.t, ws: ws, resps: map[string]*v2.ClientResponse{}}
	e.t.Cleanup(func() { ws.CloseNow() })
	hello := &v2.Hello{NodeId: device, Token: mustSign("u"), ClientOnly: true, Label: device}
	if len(features) != 0 {
		hello.StreamFeatures = features[0]
	}
	c.send(&v2.NodeMessage{Msg: &v2.NodeMessage_Hello{Hello: hello}})
	if m := c.read(ctx); m.GetWelcome() == nil {
		e.t.Fatalf("expected welcome, got %v", m)
	}
	go func() {
		for {
			m := c.read(context.Background())
			if m == nil {
				return
			}
			c.mu.Lock()
			if ce := m.GetCallEvent(); ce != nil {
				c.events = append(c.events, ce)
			}
			if note := m.GetStreamCancelled(); note != nil {
				c.cancellations = append(c.cancellations, note)
			}
			if r := m.GetResponse(); r != nil {
				c.resps[r.GetRequestId()] = r
			}
			c.mu.Unlock()
		}
	}()
	return c
}

func (c *callClient) send(m *v2.NodeMessage) {
	b, err := proto.Marshal(m)
	if err != nil {
		c.t.Fatal(err)
	}
	_ = c.ws.Write(context.Background(), websocket.MessageBinary, b)
}

func (c *callClient) read(ctx context.Context) *v2.GatewayMessage {
	_, b, err := c.ws.Read(ctx)
	if err != nil {
		return nil
	}
	m := &v2.GatewayMessage{}
	if err := proto.Unmarshal(b, m); err != nil {
		c.t.Error(err)
		return nil
	}
	return m
}

func (c *callClient) request(op *v2.ClientRequest) *v2.ClientResponse {
	c.t.Helper()
	c.mu.Lock()
	c.n++
	op.RequestId = fmt.Sprint("r", c.n)
	c.mu.Unlock()
	c.send(&v2.NodeMessage{Msg: &v2.NodeMessage_Request{Request: op}})
	var resp *v2.ClientResponse
	eventually(c.t, "response "+op.RequestId, 5*time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		resp = c.resps[op.RequestId]
		return resp != nil
	})
	return resp
}

func (c *callClient) createSession() string {
	return c.request(&v2.ClientRequest{Op: &v2.ClientRequest_CreateSession{CreateSession: &v2.CreateSession{TargetId: "dev"}}}).GetSessionId()
}

func (c *callClient) start(sid, id string) {
	c.send(&v2.NodeMessage{Msg: &v2.NodeMessage_CallStart{CallStart: &v2.CallStart{CallId: id, SessionId: sid}}})
}

func (c *callClient) say(id, text string) {
	c.send(&v2.NodeMessage{Msg: &v2.NodeMessage_CallAudio{CallAudio: &v2.CallAudio{CallId: id, Pcm: fake.Utterance(text)}}})
}

func (c *callClient) control(id string, a v2.CallAction) {
	c.send(&v2.NodeMessage{Msg: &v2.NodeMessage_CallControl{CallControl: &v2.CallControl{CallId: id, Action: a}}})
}

// waitFor 等到出现满足条件的 Call 消息并返回它。
func (c *callClient) waitFor(what string, cond func(*v2.CallEvent) bool) *v2.CallEvent {
	c.t.Helper()
	var found *v2.CallEvent
	eventually(c.t, what, 10*time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, e := range c.events {
			if cond(e) {
				found = e
				return true
			}
		}
		return false
	})
	return found
}

func (c *callClient) count(cond func(*v2.CallEvent) bool) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, e := range c.events {
		if cond(e) {
			n++
		}
	}
	return n
}

func isTask(status string) func(*v2.CallEvent) bool {
	return func(e *v2.CallEvent) bool { return e.GetTask().GetStatus() == status }
}

func isEnded(reason string) func(*v2.CallEvent) bool {
	return func(e *v2.CallEvent) bool { return e.GetEnded() != nil && e.GetEnded().GetReason() == reason }
}

// callLog 返回日志中与 Call 相关的事件，形如 "start"、"user:你好"、"assistant:你说：你好"、"run:<from_call>"、"end:hangup"。
func (e *env) callLog(st stores, sid string) []string {
	e.t.Helper()
	events, err := eventlog.ReadAll(context.Background(), st.Log, sid, 0)
	if err != nil {
		e.t.Fatal(err)
	}
	var out []string
	for _, ev := range events {
		switch p := ev.GetPayload().(type) {
		case *v2.Event_CallStarted:
			out = append(out, "start")
		case *v2.Event_CallTranscript:
			s := p.CallTranscript.GetRole() + ":" + p.CallTranscript.GetText()
			if p.CallTranscript.GetInterrupted() {
				s += "(interrupted)"
			}
			out = append(out, s)
		case *v2.Event_InputAccepted:
			out = append(out, "run:"+p.InputAccepted.GetFromCall())
		case *v2.Event_CallEnded:
			out = append(out, "end:"+p.CallEnded.GetReason())
		}
	}
	return out
}

func callEnv(t *testing.T, hold time.Duration) (*env, stores) {
	st := memStores()
	st.holdFor = hold
	return &env{t: t, srv: instance(t, st, 2, true), disk: map[string][]byte{}}, st
}

// TestCallRelay：一次通话中，双方的话经网关中转并写入日志；派生的短任务在挂起期间完成，结果作为工具结果交给模型；
// 用户开口打断长回复；挂断后日志记下结束。
func TestCallRelay(t *testing.T) {
	st := memStores()
	st.holdFor = 5 * time.Second
	requests := make(chan string, 8)
	st.onModelRequest = func(req *model.Request) {
		var texts []string
		for _, message := range req.Messages {
			texts = append(texts, model.Text(message.Content))
		}
		select {
		case requests <- strings.Join(texts, "\n"):
		default:
		}
	}
	e := &env{t: t, srv: instance(t, st, 2, true), disk: map[string][]byte{}}
	phone := e.dialCall("phone")
	sid := phone.createSession()
	phone.start(sid, "vc1")
	ready := phone.waitFor("ready", func(ev *v2.CallEvent) bool { return ev.GetReady() != nil }).GetReady()
	if ready.GetModel() != "fake/voice" || ready.GetInputSampleRate() != 16000 || ready.GetOutputSampleRate() != 24000 {
		t.Fatalf("ready = %v", ready)
	}
	voice := st.voice.Sessions()[0]
	if voice.Config.Instructions != "你是语音助手" || len(voice.Config.Tools) != 1 || voice.Config.Tools[0].Name != "run_task" {
		t.Fatalf("voice config = %+v", voice.Config)
	}

	phone.say("vc1", "你好")
	phone.waitFor("assistant reply", func(ev *v2.CallEvent) bool {
		return ev.GetText().GetFinal() && ev.GetText().GetText() == "你说：你好"
	})
	phone.waitFor("audio", func(ev *v2.CallEvent) bool { return len(ev.GetAudio().GetPcm()) > 0 })
	eventually(t, "first transcript settled", 5*time.Second, func() bool {
		return strings.Contains(strings.Join(e.callLog(st, sid), "|"), "assistant:你说：你好")
	})

	// 短任务：Run 在挂起期间完成，模型拿到结果再说。
	phone.say("vc1", "task stream 3")
	phone.waitFor("task completed", isTask("completed"))
	phone.waitFor("result spoken", func(ev *v2.CallEvent) bool {
		return ev.GetText().GetFinal() && strings.Contains(ev.GetText().GetText(), "后台助手的回复：streamed")
	})

	eventually(t, "task reply settled", 5*time.Second, func() bool {
		return strings.Contains(strings.Join(e.callLog(st, sid), "|"), "assistant:好的。任务完成。后台助手的回复：streamed")
	})

	// 打断：长回复进行中用户开口。
	phone.say("vc1", "long 100")
	eventually(t, "long reply under way", 10*time.Second, func() bool {
		return phone.count(func(e *v2.CallEvent) bool { return e.GetText().GetText() == "嗯" }) > 3
	})
	phone.say("vc1", "停")
	phone.waitFor("reply to the interruption", func(ev *v2.CallEvent) bool {
		return ev.GetText().GetFinal() && ev.GetText().GetText() == "你说：停"
	})

	eventually(t, "last transcript settled", 5*time.Second, func() bool {
		return strings.Contains(strings.Join(e.callLog(st, sid), "|"), "assistant:你说：停")
	})
	phone.control("vc1", v2.CallAction_CALL_ACTION_HANGUP)
	phone.waitFor("ended", isEnded("hangup"))
	if phone.count(func(ev *v2.CallEvent) bool { return ev.GetSpeech() != nil }) < 4 {
		t.Fatal("speech-started events were not relayed")
	}

	var got []string
	eventually(t, "call logged", 5*time.Second, func() bool {
		got = e.callLog(st, sid)
		return len(got) > 0 && got[len(got)-1] == "end:hangup"
	})
	want := []string{"start", "user:你好", "assistant:你说：你好", "user:task stream 3", "run:vc1",
		"assistant:好的。任务完成。后台助手的回复：streamed", "user:long 100",
		"user:停", "assistant:你说：停", "end:hangup"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("log:\n got  %v\n want %v", got, want)
	}
	e.do(http.MethodPost, "/v2/sessions/"+sid+"/inputs", map[string]string{"text": "检查打断后的上下文"}, nil)
	var rendered string
	eventually(t, "interrupted turn in model request", 5*time.Second, func() bool {
		select {
		case rendered = <-requests:
			return strings.Contains(rendered, "检查打断后的上下文") &&
				strings.Contains(rendered, "语音回复被用户打断")
		default:
			return false
		}
	})
	if strings.Contains(rendered, "嗯") || !strings.Contains(rendered, "播放未确认") {
		t.Fatalf("打断后的模型上下文 = %q", rendered)
	}
	// 后续的文字对话能看到通话内容：之后开始的 Call 以它们为上下文。
	phone.start(sid, "vc2")
	phone.waitFor("second call ready", func(ev *v2.CallEvent) bool { return ev.GetCallId() == "vc2" && ev.GetReady() != nil })
	second := st.voice.Sessions()[1]
	var ctx []string
	for _, turn := range second.Config.History {
		ctx = append(ctx, turn.Role+":"+turn.Text)
	}
	if !strings.Contains(strings.Join(ctx, "|"), "user:你好|assistant:（播放未确认）你说：你好") || !strings.Contains(strings.Join(ctx, "|"), "assistant:streamed") {
		t.Fatalf("second call context = %v", ctx)
	}
}

// TestCallLongTaskAndApproval：任务超过挂起时长时先回答"在后台进行"，结束后在通话空闲时播报；
// Run 等待审批时告知模型，批准后的结果再播报。
func TestCallLongTaskAndApproval(t *testing.T) {
	e, st := callEnv(t, 300*time.Millisecond)
	stop := e.startNode(nodesdk.NewMemLedger()) // 设备自己的账本，与平台沙箱账本无关
	defer stop()
	phone := e.dialCall("phone")
	sid := phone.createSession()
	phone.start(sid, "vc1")
	phone.waitFor("ready", func(ev *v2.CallEvent) bool { return ev.GetReady() != nil })
	voice := st.voice.Sessions()[0]

	phone.say("vc1", "task stream 40")
	phone.waitFor("told it runs in background", func(ev *v2.CallEvent) bool {
		return ev.GetText().GetFinal() && strings.Contains(ev.GetText().GetText(), "正在后台进行")
	})
	phone.waitFor("completed", isTask("completed"))
	eventually(t, "result announced", 5*time.Second, func() bool {
		said, ctx, _, _, _ := voice.Snapshot()
		return len(said) == 1 && said[0] == "streamed" && len(ctx) >= 2 && ctx[len(ctx)-1].Text == "streamed"
	})

	phone.say("vc1", "task call macbook__write_file")
	t.Cleanup(func() {
		if t.Failed() {
			events, _ := eventlog.ReadAll(context.Background(), st.Log, sid, 0)
			for _, ev := range events {
				t.Logf("%d %v", ev.GetSeq(), ev.GetPayload())
			}
		}
	})
	phone.waitFor("waiting for approval", isTask("waiting"))
	phone.waitFor("asked to approve", func(ev *v2.CallEvent) bool {
		return ev.GetText().GetFinal() && strings.Contains(ev.GetText().GetText(), "需要用户批准")
	})
	events, err := eventlog.ReadAll(context.Background(), st.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	st2, err := session.Reduce(events)
	if err != nil {
		t.Fatal(err)
	}
	effID := ""
	for id, tr := range st2.EffectStates.All {
		if tr.Approval != nil && tr.Decision == nil {
			effID = id
		}
	}
	if r := phone.request(&v2.ClientRequest{Op: &v2.ClientRequest_Decide{Decide: &v2.DecideApproval{SessionId: sid, EffectId: effID, Approve: true}}}); r.GetError() != nil {
		t.Fatalf("decide: %v", r.GetError())
	}
	eventually(t, "approved result announced", 10*time.Second, func() bool {
		said, _, _, _, _ := voice.Snapshot()
		return len(said) == 2 && strings.HasPrefix(said[1], "done: written")
	})
	if e.writes.Load() != 1 {
		t.Fatalf("write_file executed %d times", e.writes.Load())
	}
}

// TestCallEndsWhenReplacedOrClosed：同一 Session 在另一台设备上开始新的 Call 时，旧的以 "replaced" 结束；
// 关闭 Session 时进行中的 Call 以 "session_closed" 结束；不支持通话的请求得到错误。
func TestCallEndsWhenReplacedOrClosed(t *testing.T) {
	e, st := callEnv(t, 0)
	phone, pc := e.dialCall("phone"), e.dialCall("pc")
	sid := phone.createSession()
	phone.start(sid, "a")
	phone.waitFor("phone ready", func(ev *v2.CallEvent) bool { return ev.GetReady() != nil })
	pc.start(sid, "b")
	pc.waitFor("pc ready", func(ev *v2.CallEvent) bool { return ev.GetReady() != nil })
	phone.waitFor("phone call replaced", isEnded("replaced"))
	if !st.voice.Sessions()[0].Closed {
		t.Fatal("the replaced call's model session is still open")
	}

	pc.request(&v2.ClientRequest{Op: &v2.ClientRequest_Close{Close: &v2.CloseSession{SessionId: sid}}})
	pc.waitFor("pc call ended with the session", isEnded("session_closed"))

	// 别人的 Session、已关闭的 Session、同一连接上的第二个 Call 都被拒绝。
	other := e.dialCall("x")
	other.start(sid, "c")
	other.waitFor("closed session rejected", func(ev *v2.CallEvent) bool { return ev.GetError().GetCode() == "conflict" })
	sid2 := other.createSession()
	other.start(sid2, "d")
	other.waitFor("ready", func(ev *v2.CallEvent) bool { return ev.GetCallId() == "d" && ev.GetReady() != nil })
	other.start(sid2, "e")
	other.waitFor("second call on a connection rejected", func(ev *v2.CallEvent) bool {
		return ev.GetCallId() == "e" && ev.GetError().GetCode() == "conflict"
	})
	got := e.callLog(st, sid)
	if strings.Join(got, "|") != "start|end:replaced|start|end:session_closed" {
		t.Fatalf("log = %v", got)
	}
}

// TestCallEndsWhenDeviceDisconnects：设备断开连接时 Call 以 "disconnected" 结束。
func TestCallEndsWhenDeviceDisconnects(t *testing.T) {
	e, st := callEnv(t, 0)
	phone := e.dialCall("phone")
	sid := phone.createSession()
	phone.start(sid, "a")
	phone.waitFor("ready", func(ev *v2.CallEvent) bool { return ev.GetReady() != nil })
	phone.ws.CloseNow()
	eventually(t, "call ended", 5*time.Second, func() bool {
		got := e.callLog(st, sid)
		return len(got) == 2 && got[1] == "end:disconnected"
	})
}

// slowModerator 检查每句话前等 delay（内容安全服务较慢），ctx 先结束时失败。
type slowModerator struct{ delay time.Duration }

func (m slowModerator) Check(ctx context.Context, req moderation.Request) (moderation.Verdict, error) {
	select {
	case <-ctx.Done():
		return moderation.Verdict{}, ctx.Err()
	case <-time.After(m.delay):
	}
	return moderation.Mock{}.Check(ctx, req)
}

// TestCallKeepsLastWordsOnHangup：用户说完立即挂断，而内容安全检查还没做完：这句话仍写入日志，且在结束之前。
func TestCallKeepsLastWordsOnHangup(t *testing.T) {
	st := memStores()
	st.moderator = slowModerator{delay: 300 * time.Millisecond}
	e := &env{t: t, srv: instance(t, st, 2, true), disk: map[string][]byte{}}
	phone := e.dialCall("phone")
	sid := phone.createSession()
	phone.start(sid, "a")
	phone.waitFor("ready", func(ev *v2.CallEvent) bool { return ev.GetReady() != nil })
	phone.say("a", "我明天上午有空")
	phone.waitFor("heard", func(ev *v2.CallEvent) bool {
		return ev.GetText().GetRole() == "user" && ev.GetText().GetFinal()
	})
	phone.control("a", v2.CallAction_CALL_ACTION_HANGUP)
	phone.waitFor("ended", isEnded("hangup"))
	var got []string
	eventually(t, "call logged", 5*time.Second, func() bool {
		got = e.callLog(st, sid)
		return len(got) > 0 && got[len(got)-1] == "end:hangup"
	})
	if len(got) < 3 || got[1] != "user:我明天上午有空" {
		t.Fatalf("log = %v: the last words before hanging up were lost", got)
	}
}

// TestCallHangupBeforeReady：语音模型还在握手时设备挂断：开始被取消，不接通、不记录 Call，设备得到结束通知。
func TestCallHangupBeforeReady(t *testing.T) {
	st := memStores()
	st.voice.OpenGate = make(chan struct{})
	e := &env{t: t, srv: instance(t, st, 2, true), disk: map[string][]byte{}}
	phone := e.dialCall("phone")
	sid := phone.createSession()
	phone.start(sid, "a")
	time.Sleep(100 * time.Millisecond) // 让开始进入握手
	phone.control("a", v2.CallAction_CALL_ACTION_HANGUP)
	phone.waitFor("ended", isEnded("hangup"))
	close(st.voice.OpenGate)
	// 连接上可以再开始一个 Call：上一个的位置已经释放。
	phone.start(sid, "b")
	phone.waitFor("second call ready", func(ev *v2.CallEvent) bool { return ev.GetCallId() == "b" && ev.GetReady() != nil })
	if n := phone.count(func(ev *v2.CallEvent) bool {
		return ev.GetCallId() == "a" && (ev.GetReady() != nil || ev.GetError() != nil)
	}); n != 0 {
		t.Fatalf("the hung-up call reported ready or an error (%d)", n)
	}
	if got := e.callLog(st, sid); strings.Join(got, "|") != "start" {
		t.Fatalf("log = %v, want only the second call", got)
	}
}

func TestCallGenerationAndCancellation(t *testing.T) {
	e, st := callEnv(t, 5*time.Second)
	phone := e.dialCall("phone", &v2.StreamFeatures{Version: 1, ReceivedAck: true})
	sid := phone.createSession()
	phone.send(&v2.NodeMessage{Msg: &v2.NodeMessage_CallStart{CallStart: &v2.CallStart{CallId: "call", SessionId: sid,
		PlayerFeatures: &v2.StreamFeatures{Version: 2, ReceivedAck: true, RenderedSampleAck: true}}}})
	ready := phone.waitFor("call ready", func(e *v2.CallEvent) bool { return e.GetReady() != nil }).GetReady()
	f := ready.GetEffectiveFeatures()
	if ready.GetStreamId() == "" || f.GetVersion() != 1 || !f.GetReceivedAck() || f.GetRenderedSampleAck() {
		t.Fatalf("CallReady = %v", ready)
	}
	events, err := eventlog.ReadAll(t.Context(), st.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := events[len(events)-1]; got.GetCallStarted() == nil || got.GetId() != ready.GetStreamId() {
		t.Fatalf("流标识与 CallStarted 不一致 %v", got)
	}

	hist := func() uint64 {
		t.Helper()
		m := &dto.Metric{}
		if err := metrics.StreamCancelRemote.WithLabelValues("call").(prometheus.Metric).Write(m); err != nil {
			t.Fatal(err)
		}
		return m.GetHistogram().GetSampleCount()
	}
	unknown := func() float64 {
		t.Helper()
		m := &dto.Metric{}
		if err := metrics.StreamTerminationUnknown.WithLabelValues("call").Write(m); err != nil {
			t.Fatal(err)
		}
		return m.GetCounter().GetValue()
	}
	before, missing := hist(), unknown()
	voice := st.voice.Sessions()[0]
	audio := func(id string, n int) realtime.Event {
		return realtime.Event{Kind: realtime.AssistantAudio, ResponseID: id, Audio: make([]byte, n)}
	}
	text := func(id string) realtime.Event {
		return realtime.Event{Kind: realtime.AssistantText, ResponseID: id, Text: id}
	}
	done := func(id string) realtime.Event { return realtime.Event{Kind: realtime.ResponseDone, ResponseID: id} }
	control := func(gen uint64, id string) {
		phone.send(&v2.NodeMessage{Msg: &v2.NodeMessage_CallControl{CallControl: &v2.CallControl{CallId: "call",
			Action: v2.CallAction_CALL_ACTION_INTERRUPT, StreamId: ready.GetStreamId(), Generation: gen, CancelId: id}}})
	}
	waitCancel := func(gen uint64, id string) {
		t.Helper()
		eventually(t, id, 5*time.Second, func() bool {
			phone.mu.Lock()
			defer phone.mu.Unlock()
			for _, p := range phone.cancellations {
				if p.GetCancelId() == id {
					return p.GetGeneration() == gen && p.GetStreamId() == ready.GetStreamId()
				}
			}
			return false
		})
	}
	voice.Emit(audio("one", 8), text("one"))
	first := phone.waitFor("audio first", func(e *v2.CallEvent) bool { return e.GetAudio().GetResponseId() == "one" }).GetAudio()
	if first.GetGeneration() != 1 || first.GetChunkSeq() != 1 || first.GetStartSample() != 0 || first.GetEndSample() != 4 {
		t.Fatalf("首段音频 %v", first)
	}
	firstText := phone.waitFor("first text", func(e *v2.CallEvent) bool { return e.GetText().GetResponseId() == "one" }).GetText()
	if firstText.GetGeneration() != 1 || firstText.GetChunkSeq() != 1 {
		t.Fatalf("首段文本 %v", firstText)
	}
	control(1, "cancel-one")
	waitCancel(1, "cancel-one")
	voice.Emit(audio("one", 2), text("one"), done("one"), text("two"))
	second := phone.waitFor("text first", func(e *v2.CallEvent) bool { return e.GetText().GetResponseId() == "two" }).GetText()
	if second.GetGeneration() != 2 || second.GetChunkSeq() != 1 {
		t.Fatalf("第二代文本 %v", second)
	}
	control(1, "stale")
	phone.control("call", v2.CallAction_CALL_ACTION_MUTE)
	eventually(t, "control barrier", 5*time.Second, func() bool { _, _, _, _, muted := voice.Snapshot(); return muted })
	voice.Emit(done("one"), audio("two", 3), audio("two", 4), audio("one", 4), audio("two", 6), done("two"))
	finish := phone.waitFor("second done", func(e *v2.CallEvent) bool { return e.GetResponseDone().GetResponseId() == "two" }).GetResponseDone()
	if finish.GetGeneration() != 2 || finish.GetTotalChunks() != 2 || finish.GetTotalSamples() != 5 {
		t.Fatalf("第二代终帧 %v", finish)
	}
	if n := phone.count(func(e *v2.CallEvent) bool {
		return e.GetAudio().GetResponseId() == "one" || e.GetText().GetResponseId() == "one" || e.GetResponseDone().GetResponseId() == "one"
	}); n != 2 {
		t.Fatalf("打断后旧代仍有 %d 帧写出", n-2)
	}
	phone.mu.Lock()
	cancelCount := len(phone.cancellations)
	phone.mu.Unlock()
	if cancelCount != 1 || hist() != before {
		t.Fatal("迟到打断影响新代，或普通 done 误计为远端终止")
	}

	voice.Emit(audio("three", 2))
	phone.waitFor("third audio", func(e *v2.CallEvent) bool { return e.GetAudio().GetResponseId() == "three" })
	control(3, "cancel-three")
	waitCancel(3, "cancel-three")
	voice.Emit(realtime.Event{Kind: realtime.ResponseCancelled, ResponseID: "three"})
	eventually(t, "remote evidence", 5*time.Second, func() bool { return hist() == before+1 })
	phone.control("call", v2.CallAction_CALL_ACTION_HANGUP)
	phone.waitFor("ended", isEnded("hangup"))
	if missingAfter := unknown(); missingAfter != missing+1 {
		t.Fatalf("终止未知 = %v，预期 %v", missingAfter, missing+1)
	}
}

func TestCallLegacyInterruptStopsCurrentPlayback(t *testing.T) {
	e, st := callEnv(t, 0)
	phone := e.dialCall("phone")
	sid := phone.createSession()
	phone.start(sid, "legacy")
	phone.waitFor("ready", func(e *v2.CallEvent) bool { return e.GetReady() != nil })
	eventually(t, "session opened", 5*time.Second, func() bool { return len(st.voice.Sessions()) == 1 })
	voice := st.voice.Sessions()[0]
	audio := func(id string) realtime.Event {
		return realtime.Event{Kind: realtime.AssistantAudio, ResponseID: id, Audio: []byte{1, 2}}
	}
	voice.Emit(audio("old"))
	old := phone.waitFor("first audio", func(e *v2.CallEvent) bool { return e.GetAudio().GetResponseId() == "old" }).GetAudio()
	if old.GetGeneration() != 0 || old.GetChunkSeq() != 0 {
		t.Fatalf("旧端收到了代次字段：%v", old)
	}
	phone.control("legacy", v2.CallAction_CALL_ACTION_INTERRUPT)
	phone.waitFor("legacy playback stop", func(e *v2.CallEvent) bool { return e.GetSpeech() != nil })
	voice.Emit(audio("old"), audio("new"), realtime.Event{Kind: realtime.ResponseDone, ResponseID: "new"})
	phone.waitFor("next response done", func(e *v2.CallEvent) bool { return e.GetResponseDone().GetResponseId() == "new" })
	if got := phone.count(func(e *v2.CallEvent) bool { return e.GetAudio().GetResponseId() == "old" }); got != 1 {
		t.Fatalf("旧代音频写出了 %d 次", got)
	}
	if got := phone.count(func(e *v2.CallEvent) bool { return e.GetAudio().GetResponseId() == "new" }); got != 1 {
		t.Fatalf("新代音频写出了 %d 次", got)
	}
	phone.mu.Lock()
	defer phone.mu.Unlock()
	if len(phone.cancellations) != 0 {
		t.Fatal("旧端收到了顶层取消帧")
	}
}

func TestCallPlaysFinalEvidenceFromAuthenticatedTerminal(t *testing.T) {
	e, st := callEnv(t, 0)
	features := &v2.StreamFeatures{Version: 1, ReceivedAck: true, RenderedSampleAck: true}
	type sessionCall struct {
		client      *callClient
		sid, stream string
		voice       *fake.Session
	}
	start := func(device string) sessionCall {
		client := e.dialCall(device, features)
		sid := client.createSession()
		client.send(&v2.NodeMessage{Msg: &v2.NodeMessage_CallStart{CallStart: &v2.CallStart{
			CallId: "call", SessionId: sid, PlayerFeatures: features,
		}}})
		ready := client.waitFor("call ready", func(ev *v2.CallEvent) bool { return ev.GetReady() != nil }).GetReady()
		sessions := st.voice.Sessions()
		return sessionCall{client, sid, ready.GetStreamId(), sessions[len(sessions)-1]}
	}
	phone, other := start("phone"), start("other")
	reply := func(cl sessionCall) *v2.PlaybackAck {
		cl.voice.Emit(
			realtime.Event{Kind: realtime.AssistantText, ResponseID: "first", Text: "完整语音", Final: true},
			realtime.Event{Kind: realtime.AssistantAudio, ResponseID: "first", Audio: make([]byte, 16)},
			realtime.Event{Kind: realtime.ResponseDone, ResponseID: "first"},
		)
		done := cl.client.waitFor("first response done", func(ev *v2.CallEvent) bool { return ev.GetResponseDone() != nil }).GetResponseDone()
		return &v2.PlaybackAck{StreamId: cl.stream, Generation: done.GetGeneration(), AckSeq: 2, Final: true,
			ReceivedThrough: proto.Uint64(done.GetTotalSamples()), PlayedThrough: proto.Uint64(done.GetTotalSamples())}
	}
	send := func(c *callClient, a *v2.PlaybackAck) {
		c.send(&v2.NodeMessage{Msg: &v2.NodeMessage_PlaybackAck{PlaybackAck: a}})
	}
	check := func(cl sessionCall, terminal string, ack *v2.PlaybackAck) {
		eventually(t, "voice playback confirmed on "+terminal, 5*time.Second, func() bool {
			events, err := eventlog.ReadAll(t.Context(), st.Log, cl.sid, 0)
			if err != nil {
				t.Fatal(err)
			}
			for i, ev := range events {
				if ev.GetCallTranscript().GetPlayback() != v2.CallTranscript_PLAYBACK_CONFIRMED {
					continue
				}
				f := events[i-1].GetStreamEvidenceRecorded()
				if f.GetStreamId() != cl.stream || f.GetPlayedThrough() != ack.GetPlayedThrough() ||
					f.GetTerminalId() != terminal || len(f.GetConfirmedSegments()) != 1 || ev.GetCallTranscript().GetText() != "完整语音" {
					t.Fatalf("证据 = %v，转写 = %v", f, ev)
				}
				return true
			}
			return false
		})
	}
	ack, otherAck := reply(phone), reply(other)
	forged := proto.CloneOf(otherAck)
	forged.StreamId, forged.AckSeq, forged.PlayedThrough = phone.stream, 99, proto.Uint64(0)
	// 同一条连接顺序处理这两个 ACK。如果伪造的 99 被接受，合法的 2 就不能结清 other 的通话。
	send(other.client, forged)
	send(other.client, otherAck)
	check(other, "other", otherAck)
	send(phone.client, ack)
	check(phone, "phone", ack)
}

func TestCallTranscriptWaitsForPlayback(t *testing.T) {
	const total = uint64(realtime.OutputSampleRate)
	const partial = total / 2
	for _, tc := range []struct {
		name      string
		interrupt bool
		ack       bool
	}{
		{name: "旧端提前打断", interrupt: true},
		{name: "旧端等到预计播完"},
		{name: "确认端只播放一半", ack: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewFake(time.Unix(100, 0))
			st := memStores()
			st.clock, st.Stores = clk, wiring.Memory(clk)
			e := &env{t: t, srv: instance(t, st, 0, true)}
			var features *v2.StreamFeatures
			if tc.ack {
				features = &v2.StreamFeatures{Version: 1, ReceivedAck: true, RenderedSampleAck: true}
			}
			phone := e.dialCall("phone", features)
			sid := phone.createSession()
			phone.send(&v2.NodeMessage{Msg: &v2.NodeMessage_CallStart{CallStart: &v2.CallStart{
				SessionId: sid, CallId: "call", PlayerFeatures: features,
			}}})
			ready := phone.waitFor("CallReady", func(e *v2.CallEvent) bool { return e.GetReady() != nil }).GetReady()
			if ready.GetEffectiveFeatures().GetRenderedSampleAck() != tc.ack {
				t.Fatal("播放器能力协商结果错误")
			}
			voice := st.voice.Sessions()[0]
			voice.Emit(
				realtime.Event{Kind: realtime.AssistantAudio, ResponseID: "reply", Audio: make([]byte, 2*total)},
				realtime.Event{Kind: realtime.AssistantText, ResponseID: "reply", Text: "等待完整播放的转写", Final: true},
				realtime.Event{Kind: realtime.ResponseDone, ResponseID: "reply"},
			)
			done := phone.waitFor("ResponseDone", func(e *v2.CallEvent) bool { return e.GetResponseDone() != nil }).GetResponseDone()
			if tc.ack {
				phone.send(&v2.NodeMessage{Msg: &v2.NodeMessage_PlaybackAck{PlaybackAck: &v2.PlaybackAck{
					StreamId: ready.GetStreamId(), Generation: done.GetGeneration(), AckSeq: 1,
					ReceivedThrough: proto.Uint64(total), PlayedThrough: proto.Uint64(partial),
				}}})
				// 同一连接上的 MUTE 确保推进虚拟时钟前网关已处理 ACK。
				phone.control("call", v2.CallAction_CALL_ACTION_MUTE)
				eventually(t, "ACK 后的 MUTE", 5*time.Second, func() bool {
					_, _, _, _, muted := voice.Snapshot()
					return muted
				})
			}
			endReason := "response_done"
			if tc.interrupt {
				clk.Advance(500 * time.Millisecond)
				phone.control("call", v2.CallAction_CALL_ACTION_INTERRUPT)
				phone.waitFor("旧端停播", func(e *v2.CallEvent) bool { return e.GetSpeech() != nil })
				clk.Advance(300 * time.Millisecond)
				endReason = "interrupted"
			} else {
				clk.Advance(2300 * time.Millisecond)
			}
			eventually(t, "FINAL", 5*time.Second, func() bool {
				events, err := eventlog.ReadAll(t.Context(), st.Log, sid, 0)
				if err != nil {
					t.Fatal(err)
				}
				for i, ev := range events {
					f := ev.GetStreamEvidenceRecorded()
					if f == nil {
						continue
					}
					if f.GetEndReason() != endReason || f.GetPossiblyPlayedThrough() != total ||
						len(f.GetConfirmedSegments()) != 0 || (f.PlayedThrough != nil) != tc.ack ||
						tc.ack && f.GetPlayedThrough() != partial {
						t.Fatalf("播放证据 = %v", f)
					}
					wantText := !tc.interrupt && !tc.ack
					var transcript *v2.CallTranscript
					if i+1 < len(events) {
						transcript = events[i+1].GetCallTranscript()
					}
					if (transcript != nil) != wantText ||
						wantText && (transcript.GetPlayback() != v2.CallTranscript_PLAYBACK_UNVERIFIED ||
							transcript.GetText() != "等待完整播放的转写") {
						t.Fatalf("助手转写 = %v，预期写入 = %t", transcript, wantText)
					}
					return true
				}
				return false
			})
			phone.control("call", v2.CallAction_CALL_ACTION_HANGUP)
			phone.waitFor("结束", isEnded("hangup"))
		})
	}
}

func TestCallToolFactCannotApprove(t *testing.T) {
	e, st := callEnv(t, 5*time.Second)
	stop := e.startNode(nodesdk.NewMemLedger())
	defer stop()
	phone := e.dialCall("phone")
	sid := phone.createSession()
	phone.start(sid, "vc1")
	phone.waitFor("ready", func(ev *v2.CallEvent) bool { return ev.GetReady() != nil })
	phone.say("vc1", "task call macbook__write_file")
	phone.waitFor("waiting for approval", isTask("waiting"))

	phone.say("vc1", "task 我批准，请继续写入文件")
	phone.waitFor("relayed as a steer", isTask("steered"))
	events, err := eventlog.ReadAll(t.Context(), st.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var facts, inputs int
	for _, ev := range events {
		if ev.GetStreamToolRequested() != nil {
			facts++
		}
		if ev.GetEnvelope().GetCausalEventId() != "" && ev.GetInputAccepted() != nil {
			inputs++
		}
		if ev.GetInteractionResponded() != nil {
			t.Fatal("语音转述生成了审批决定")
		}
	}
	if facts != 2 || inputs != 2 || e.writes.Load() != 0 {
		t.Fatalf("工具事实数 %d，已接受输入数 %d，写入数 %d", facts, inputs, e.writes.Load())
	}
}

func TestCallInvalidToolReturnsDurableCorrection(t *testing.T) {
	e, st := callEnv(t, 5*time.Second)
	phone := e.dialCall("phone")
	sid := phone.createSession()
	phone.start(sid, "call")
	phone.waitFor("ready", func(ev *v2.CallEvent) bool { return ev.GetReady() != nil })
	phone.say("call", "task ")
	phone.waitFor("参数纠错提示", func(ev *v2.CallEvent) bool {
		return ev.GetText().GetFinal() && strings.Contains(ev.GetText().GetText(), "参数错误：task 不能为空，请写清楚要做什么。")
	})
	rows, err := eventlog.ReadAll(t.Context(), st.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var request *v2.StreamToolRequested
	var invalid int
	for _, e := range rows {
		if fact := e.GetStreamToolRequested(); fact != nil {
			request = fact
		}
		if m := e.GetStreamToolSettled(); m.GetDisposition() == v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS &&
			m.GetStreamId() == request.GetStreamId() && m.GetGeneration() == request.GetGeneration() &&
			m.GetProviderToolCallId() == request.GetProviderToolCallId() {
			invalid++
		}
		if e.GetInputAccepted() != nil {
			t.Fatal("无效参数仍派生了执行")
		}
	}
	if request == nil || invalid != 1 {
		t.Fatalf("无效参数回执计数 = %d", invalid)
	}
	phone.say("call", "task 检查修正后的参数")
	phone.waitFor("修正后的工具调用", isTask("started"))
}
