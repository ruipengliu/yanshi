package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	nodesdk "github.com/ruipengliu/yanshi/sdk/go/node"
)

// recorder 记录一个订阅收到的消息。
type recorder struct {
	mu     sync.Mutex
	events []*v1.Event
	deltas []*v1.LiveDelta
	ended  string
}

func (r *recorder) OnEvent(e *v1.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func (r *recorder) OnDelta(d *v1.LiveDelta) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deltas = append(r.deltas, d)
}

func (r *recorder) OnEnded(reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ended = reason
}

func (r *recorder) snapshot() ([]*v1.Event, []*v1.LiveDelta, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*v1.Event(nil), r.events...), append([]*v1.LiveDelta(nil), r.deltas...), r.ended
}

// completed 报告是否已收到 n 个执行输出终态事件（feed.Public 不暴露 ProposalAccepted）。
func (r *recorder) completed(n int) bool {
	events, _, _ := r.snapshot()
	got := 0
	for _, e := range events {
		if e.GetEffectDispatched().GetOutput() != nil || e.GetEffectCancelRequested().GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT {
			got++
		}
	}
	return got >= n
}

func (e *env) connURL() string { return "ws" + strings.TrimPrefix(e.srv.URL, "http") + "/v1/connect" }

// startClient 启动一个只作会话客户端的连接（不登记为 Node）。
func (e *env) startClient(id string, tokens nodesdk.TokenSource, onConnected func()) *nodesdk.Client {
	e.t.Helper()
	connected := make(chan struct{}, 8)
	c := nodesdk.NewClient(nodesdk.Config{URL: e.connURL(), NodeID: id, TokenSource: tokens, Label: id, Kind: "phone",
		OnConnected: func(string) {
			if onConnected != nil {
				onConnected()
			}
			connected <- struct{}{}
		}})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = c.Run(ctx); close(done) }()
	e.t.Cleanup(func() { cancel(); <-done })
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		e.t.Fatal("client did not connect")
	}
	return c
}

// TestDuplexChannelStreamsToEveryDevice：两台设备经各自的连接订阅同一 Session。一台创建 Session 并提交输入，
// 两台都收到已提交事件；生成中途才订阅的设备先收到一条 Snapshot（到目前为止的全文），再接着收到增量。
func TestDuplexChannelStreamsToEveryDevice(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := context.Background()
	phone := e.startClient("phone", userToken, nil)
	sid, err := phone.CreateSession(ctx, "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	var onPhone recorder
	phone.Subscribe(sid, 0, &onPhone)
	runID, steered, err := phone.SubmitText(ctx, sid, "stream 40")
	if err != nil || steered || runID == "" {
		t.Fatalf("submit: run=%q steered=%v err=%v", runID, steered, err)
	}
	eventually(t, "phone sees deltas", 5*time.Second, func() bool {
		_, deltas, _ := onPhone.snapshot()
		return len(deltas) >= 5
	})

	pc := e.startClient("pc", userToken, nil)
	var onPC recorder
	pc.Subscribe(sid, 0, &onPC)
	eventually(t, "both devices see the run complete and stream end", 10*time.Second, func() bool {
		if !onPhone.completed(1) || !onPC.completed(1) {
			return false
		}
		_, ds, _ := onPC.snapshot()
		return len(ds) > 0 && ds[len(ds)-1].GetEnd()
	})

	_, pcDeltas, _ := onPC.snapshot()
	if len(pcDeltas) == 0 || !pcDeltas[0].GetSnapshot() || !strings.HasPrefix(pcDeltas[0].GetText(), "chunk0 chunk1 ") {
		t.Fatalf("late joiner's first delta should be a snapshot of the draft so far, got %v", pcDeltas)
	}
	// 草稿 = Snapshot + 之后的增量，应恰好是完整的流式输出（不漏、不重）。
	var draft strings.Builder
	for _, d := range pcDeltas {
		if d.GetSnapshot() {
			draft.Reset()
		}
		draft.WriteString(d.GetText())
	}
	var want strings.Builder
	for i := range 40 {
		want.WriteString("chunk" + strconv.Itoa(i) + " ")
	}
	if draft.String() != want.String() {
		t.Fatalf("late joiner's draft = %q, want %q", draft.String(), want.String())
	}
	if last := pcDeltas[len(pcDeltas)-1]; !last.GetEnd() {
		t.Fatalf("generation should end with an end marker, got %v", last)
	}
	for _, r := range []*recorder{&onPhone, &onPC} {
		events, _, _ := r.snapshot()
		var prevSeq uint64
		for i, ev := range events {
			if ev.GetSeq() <= prevSeq {
				t.Fatalf("events should have strictly increasing seq, got seq %d after %d at %d", ev.GetSeq(), prevSeq, i)
			}
			prevSeq = ev.GetSeq()
		}
	}
}

// TestNodeAndClientShareOneConnection：同一条连接既是 Node（提供高风险 Capability），又是会话客户端：
// 它看到审批请求、经同一连接批准，然后执行调用。
func TestNodeAndClientShareOneConnection(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := context.Background()
	exec := nodesdk.NewExecutor(nodesdk.NewMemLedger(), nodesdk.Capability{
		Spec: &v1.CapabilitySpec{Name: "write_file", Risk: v1.Risk_RISK_HIGH},
		Handler: func(context.Context, string) ([]*v1.ContentBlock, error) {
			e.writes.Add(1)
			return textBlocks("written"), nil
		},
	})
	connected := make(chan struct{}, 1)
	c := nodesdk.NewClient(nodesdk.Config{URL: e.connURL(), NodeID: "mac", TokenSource: userToken, Label: "MacBook",
		Kind: "desktop", Executor: exec, Controlled: e.controlledNode("mac"), OnConnected: func(string) { connected <- struct{}{} }})
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { _ = c.Run(cctx) }()
	<-connected

	sid, err := c.CreateSession(ctx, "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	var rec recorder
	c.Subscribe(sid, 0, &rec)
	if _, _, err := c.SubmitText(ctx, sid, "call macbook__write_file"); err != nil {
		t.Fatal(err)
	}
	var callID string
	eventually(t, "approval requested", 5*time.Second, func() bool {
		events, _, _ := rec.snapshot()
		for _, ev := range events {
			if a := ev.GetApprovalRequested(); a != nil {
				callID = a.GetEffectId()
			}
		}
		return callID != ""
	})
	if err := c.Decide(ctx, sid, callID, true); err != nil {
		t.Fatal(err)
	}
	eventually(t, "run completes after approval", 5*time.Second, func() bool { return rec.completed(1) })
	if e.writes.Load() != 1 {
		t.Fatalf("write_file ran %d times", e.writes.Load())
	}
	// 再次决定同一调用：冲突，错误码与 HTTP 409 对应。
	err = c.Decide(ctx, sid, callID, true)
	var re *nodesdk.RequestError
	if !errors.As(err, &re) || re.Code != "not_found" && re.Code != "conflict" {
		t.Fatalf("deciding a finished call: %v", err)
	}
}

// TestChannelOnlyReachesOwnSessions：会话客户端只能访问自己的 Session，其余一律视为不存在。
func TestChannelOnlyReachesOwnSessions(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := context.Background()
	other := func(context.Context) (string, error) {
		return blKey.Sign("yanshi", "someone-else", time.Hour, time.Now())
	}
	mine := e.startClient("mine", userToken, nil)
	theirs := e.startClient("theirs", other, nil)
	sid, err := mine.CreateSession(ctx, "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	var rec recorder
	theirs.Subscribe(sid, 0, &rec)
	eventually(t, "foreign subscription ends", 5*time.Second, func() bool {
		_, _, ended := rec.snapshot()
		return ended == "not_found"
	})
	for name, err := range map[string]error{
		"submit":    func() error { _, _, err := theirs.SubmitText(ctx, sid, "hi"); return err }(),
		"close":     theirs.CloseSession(ctx, sid, ""),
		"interrupt": theirs.Interrupt(ctx, sid, "run_x"),
	} {
		var re *nodesdk.RequestError
		if !errors.As(err, &re) || re.Code != "not_found" {
			t.Errorf("%s on a foreign session: %v", name, err)
		}
	}
}

func mustSign(user string) string {
	tok, err := blKey.Sign("yanshi", user, time.Hour, time.Now())
	if err != nil {
		panic(err)
	}
	return tok
}

// TestChannelTextFrames：以文本帧发 Hello 的连接按 protojson 收发，网页无需 protobuf 运行时也能接入。
func TestChannelTextFrames(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, e.connURL(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	send := func(m *v1.NodeMessage) {
		b, err := protojson.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := ws.Write(ctx, websocket.MessageText, b); err != nil {
			t.Fatal(err)
		}
	}
	read := func() *v1.GatewayMessage {
		typ, b, err := ws.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if typ != websocket.MessageText {
			t.Fatal("reply to a text-frame connection should be a text frame")
		}
		m := &v1.GatewayMessage{}
		if err := protojson.Unmarshal(b, m); err != nil {
			t.Fatalf("%v: %s", err, b)
		}
		return m
	}
	send(&v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: &v1.Hello{NodeId: "web-1", Token: mustSign("u"), ClientOnly: true}}})
	if read().GetWelcome() == nil {
		t.Fatal("expected welcome")
	}
	send(&v1.NodeMessage{Msg: &v1.NodeMessage_Request{Request: &v1.ClientRequest{RequestId: "a",
		Op: &v1.ClientRequest_CreateSession{CreateSession: &v1.CreateSession{TargetId: "dev"}}}}})
	resp := read().GetResponse()
	if resp.GetRequestId() != "a" || resp.GetSessionId() == "" || resp.GetError() != nil {
		t.Fatalf("create session response = %v", resp)
	}
	send(&v1.NodeMessage{Msg: &v1.NodeMessage_Subscribe{Subscribe: &v1.Subscribe{SessionId: resp.GetSessionId()}}})
	var ev *v1.Event
	for ev == nil {
		m := read()
		ev = m.GetEvent()
	}
	if ev.GetSessionCreated() == nil {
		t.Fatalf("first event should be SessionCreated, got %v", ev)
	}
	// 客户端连接没有登记为 Node。
	var nodes struct{ Nodes []map[string]any }
	e.doAs(mustSign("u"), "GET", "/v1/nodes", nil, &nodes)
	if len(nodes.Nodes) != 0 {
		t.Fatalf("a client-only connection was registered as a node: %v", nodes.Nodes)
	}
}

// TestChannelResumesAfterReconnect：令牌到期断开后，SDK 重连并按最后收到的 seq 续订，事件不漏、不重。
func TestChannelResumesAfterReconnect(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := context.Background()
	short := func(context.Context) (string, error) { return blKey.Sign("yanshi", "u", 2*time.Second, time.Now()) }
	var connects atomic.Int32
	c := e.startClient("phone", short, func() { connects.Add(1) })
	sid, err := c.CreateSession(ctx, "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	var rec recorder
	c.Subscribe(sid, 0, &rec)
	if _, _, err := c.SubmitText(ctx, sid, "hello"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "first run completes", 5*time.Second, func() bool { return rec.completed(1) })
	eventually(t, "reconnect after the token expires", 8*time.Second, func() bool { return connects.Load() >= 2 })
	if _, _, err := c.SubmitText(ctx, sid, "again"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "second run completes", 5*time.Second, func() bool { return rec.completed(2) })
	events, _, _ := rec.snapshot()
	var gotSeqs []uint64
	var prevSeq uint64
	for i, ev := range events {
		if ev.GetSeq() <= prevSeq {
			t.Fatalf("events across the reconnect should have strictly increasing seq, got seq %d after %d at %d", ev.GetSeq(), prevSeq, i)
		}
		prevSeq = ev.GetSeq()
		gotSeqs = append(gotSeqs, ev.GetSeq())
	}
	var res struct {
		Events []json.RawMessage `json:"events"`
	}
	if code := e.do(http.MethodGet, "/v1/sessions/"+sid+"/events", nil, &res); code != http.StatusOK {
		t.Fatalf("GET events status = %d", code)
	}
	var wantSeqs []uint64
	for _, raw := range res.Events {
		ev := &v1.Event{}
		if err := protojson.Unmarshal(raw, ev); err != nil {
			t.Fatal(err)
		}
		wantSeqs = append(wantSeqs, ev.GetSeq())
	}
	if !slices.Equal(gotSeqs, wantSeqs) {
		t.Fatalf("events across reconnect mismatch: got seqs %v, want %v", gotSeqs, wantSeqs)
	}
}

func pendingInteractionID(events []*v1.Event) string {
	id := ""
	for _, ev := range events {
		if d := ev.GetEffectDispatched(); d != nil && d.GetInteraction() != nil {
			id = d.GetEffectId()
		}
		if ir := ev.GetEffectEvidenceRecorded(); ir != nil && ir.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION && ir.GetEffectId() == id {
			id = ""
		}
	}
	return id
}

// TestAskUserAcrossDevices：执行发起交互后挂起；手机和电脑同时看到开启事件，电脑响应后
// 双方看到执行完成；再次响应同一交互返回 conflict。
func TestAskUserAcrossDevices(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := context.Background()
	phone, pc := e.startClient("phone", userToken, nil), e.startClient("pc", userToken, nil)
	sid, err := phone.CreateSession(ctx, "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	var onPhone, onPC recorder
	phone.Subscribe(sid, 0, &onPhone)
	pc.Subscribe(sid, 0, &onPC)
	if _, _, err := phone.SubmitText(ctx, sid, "ask 订哪个会议室？"); err != nil {
		t.Fatal(err)
	}
	var interactionID string
	eventually(t, "interaction reaches the pc", 5*time.Second, func() bool {
		events, _, _ := onPC.snapshot()
		interactionID = pendingInteractionID(events)
		return interactionID != ""
	})
	if err := pc.RespondInteraction(ctx, sid, interactionID, "r1", []byte(`{"choice":"b"}`)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "both see the execution complete", 5*time.Second, func() bool { return onPhone.completed(1) && onPC.completed(1) })
	err = phone.RespondInteraction(ctx, sid, interactionID, "r2", []byte(`{"choice":"a"}`))
	var re *nodesdk.RequestError
	if !errors.As(err, &re) || re.Code != "conflict" {
		t.Fatalf("responding twice: %v", err)
	}
}

// TestRetryAfterLostResponseAppliesOnce：提交后连接立即断开（结果未知），另一条连接以同一输入 ID 重试：
// 输入恰好生效一次；再重试一次得到首次的结果（duplicate）。
func TestRetryAfterLostResponseAppliesOnce(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := e.startClient("phone", userToken, nil)
	sid, err := c.CreateSession(ctx, "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	in := &v1.SubmitInput{SessionId: sid, Input: textBlocks("hello"), InputId: nodesdk.NewInputID()}

	ws, _, err := websocket.Dial(ctx, e.connURL(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []*v1.NodeMessage{
		{Msg: &v1.NodeMessage_Hello{Hello: &v1.Hello{NodeId: "flaky", Token: mustSign("u"), ClientOnly: true}}},
		{Msg: &v1.NodeMessage_Request{Request: &v1.ClientRequest{RequestId: "r", Op: &v1.ClientRequest_Submit{Submit: in}}}},
	} {
		b, _ := protojson.Marshal(m)
		if err := ws.Write(ctx, websocket.MessageText, b); err != nil {
			t.Fatal(err)
		}
	}
	ws.CloseNow() // 不等响应

	first, err := c.SubmitInput(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	again, err := c.SubmitInput(ctx, in)
	if err != nil || !again.GetDuplicate() || again.GetExecId() != first.GetExecId() {
		t.Fatalf("second retry: %v %v (first %v)", again, err, first)
	}
	var rec recorder
	c.Subscribe(sid, 0, &rec)
	eventually(t, "execution completes", 5*time.Second, func() bool { return rec.completed(1) })
	events, _, _ := rec.snapshot()
	n := 0
	for _, ev := range events {
		if ev.GetInputAccepted().GetInputId() == in.GetInputId() {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("input applied %d times", n)
	}
}
