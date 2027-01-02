package e2e

import (
	"context"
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
	sdkkernel "github.com/ruipengliu/yanshi/sdk/go/kernel"
	nodesdk "github.com/ruipengliu/yanshi/sdk/go/node"
)

// recorder 记录一个 SSE 订阅收到的事件与实时增量。
type recorder struct {
	mu     sync.Mutex
	events []*v1.Event
	deltas []*v1.LiveDelta
	err    error
}

func (r *recorder) onEvent(e *v1.Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
	return nil
}

func (r *recorder) onDelta(d *v1.LiveDelta) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deltas = append(r.deltas, d)
	return nil
}

func (r *recorder) setErr(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.err = err
}

func (r *recorder) snapshot() ([]*v1.Event, []*v1.LiveDelta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*v1.Event(nil), r.events...), append([]*v1.LiveDelta(nil), r.deltas...), r.err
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

func (e *env) httpClient(tokens func(context.Context) (string, error)) *sdkkernel.Client {
	return &sdkkernel.Client{
		BaseURL:     e.srv.URL,
		TokenSource: tokens,
		HTTP:        e.srv.Client(),
	}
}

// startStream 在后台打开一条 SSE 会话流，等待服务端返回 200 Ready 后返回，并在测试结束时干净退出。
func startStream(t *testing.T, c *sdkkernel.Client, sid string, after uint64, rec *recorder) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, err := c.StreamSession(ctx, sid, after, sdkkernel.StreamHandler{
			Ready: func() {
				select {
				case ready <- struct{}{}:
				default:
				}
			},
			Event: rec.onEvent,
			Delta: rec.onDelta,
		})
		rec.setErr(err)
	}()
	t.Cleanup(func() { cancel(); <-done })
	select {
	case <-ready:
	case <-done:
		_, _, err := rec.snapshot()
		t.Fatalf("stream ended before ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("stream did not become ready")
	}
}

// TestStreamSessionToEveryDevice：两路并发 HTTP+SSE 客户端订阅同一 Session。一路创建并提交输入，
// 两路都收到已提交事件；生成中途才加入的客户端先收到一条 Snapshot（到目前为止的全文），再接着收到增量。
func TestStreamSessionToEveryDevice(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := context.Background()
	phone := e.httpClient(userToken)
	sid, err := phone.CreateSession(ctx, sdkkernel.CreateSessionRequest{TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	var onPhone recorder
	startStream(t, phone, sid, 0, &onPhone)

	sub, err := phone.SubmitInput(ctx, sid, sdkkernel.SubmitInputRequest{Text: "stream 40"})
	if err != nil || sub.GetSteered() || sub.GetExecId() == "" {
		t.Fatalf("submit: %+v err=%v", sub, err)
	}
	eventually(t, "phone sees deltas", 5*time.Second, func() bool {
		_, deltas, _ := onPhone.snapshot()
		return len(deltas) >= 5
	})

	pc := e.httpClient(userToken)
	var onPC recorder
	startStream(t, pc, sid, 0, &onPC)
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

// TestNodeExecutionWithHTTPApproval：Device Node 经 /v1/connect 反向接入提供高风险 Capability，
// 端侧通过 HTTP+SSE 控制面看到审批请求、提交批准，并观察 Node 执行完成。
func TestNodeExecutionWithHTTPApproval(t *testing.T) {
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
	nodeClient := nodesdk.NewClient(nodesdk.Config{
		URL:         e.connURL(),
		NodeID:      "mac",
		TokenSource: userToken,
		Label:       "MacBook",
		Kind:        "desktop",
		Executor:    exec,
		Controlled:  e.controlledNode("mac"),
		OnConnected: func(string) {
			select {
			case connected <- struct{}{}:
			default:
			}
		},
	})
	nctx, ncancel := context.WithCancel(ctx)
	nodeDone := make(chan struct{})
	go func() { defer close(nodeDone); _ = nodeClient.Run(nctx) }()
	t.Cleanup(func() { ncancel(); <-nodeDone })
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		t.Fatal("device node did not connect")
	}

	client := e.httpClient(userToken)
	sid, err := client.CreateSession(ctx, sdkkernel.CreateSessionRequest{TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	var rec recorder
	startStream(t, client, sid, 0, &rec)
	if _, err := client.SubmitInput(ctx, sid, sdkkernel.SubmitInputRequest{Text: "call macbook__write_file"}); err != nil {
		t.Fatal(err)
	}
	var effectID string
	eventually(t, "approval requested", 5*time.Second, func() bool {
		events, _, _ := rec.snapshot()
		for _, ev := range events {
			if a := ev.GetApprovalRequested(); a != nil {
				effectID = a.GetEffectId()
			}
		}
		return effectID != ""
	})
	if err := client.DecideApproval(ctx, sid, effectID, true); err != nil {
		t.Fatal(err)
	}
	eventually(t, "run completes after approval", 5*time.Second, func() bool { return rec.completed(1) })
	if e.writes.Load() != 1 {
		t.Fatalf("write_file ran %d times", e.writes.Load())
	}
	// 再次决定同一调用：返回 conflict（或 not_found）。
	err = client.DecideApproval(ctx, sid, effectID, true)
	if !sdkkernel.IsStatus(err, "conflict", "") && !sdkkernel.IsStatus(err, "not_found", "") {
		t.Fatalf("deciding a finished call: %v", err)
	}
}

// TestControlPlaneOnlyReachesOwnSessions：HTTP+SSE 控制面只能访问自己的 Session（他人一律 404），
// 且未鉴权/无效令牌返回结构化 401 unauthenticated。
func TestControlPlaneOnlyReachesOwnSessions(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := context.Background()
	other := func(context.Context) (string, error) {
		return blKey.Sign("yanshi", "someone-else", time.Hour, time.Now())
	}
	mine := e.httpClient(userToken)
	theirs := e.httpClient(other)
	sid, err := mine.CreateSession(ctx, sdkkernel.CreateSessionRequest{TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	_, streamErr := theirs.StreamSession(ctx, sid, 0, sdkkernel.StreamHandler{Event: func(*v1.Event) error { return nil }})
	if !sdkkernel.IsStatus(streamErr, "not_found", "") {
		t.Fatalf("foreign stream err = %v, want not_found", streamErr)
	}
	for name, err := range map[string]error{
		"get": func() error { _, err := theirs.GetSession(ctx, sid); return err }(),
		"submit": func() error {
			_, err := theirs.SubmitInput(ctx, sid, sdkkernel.SubmitInputRequest{Text: "hi"})
			return err
		}(),
		"close":     theirs.CloseSession(ctx, sid, ""),
		"interrupt": theirs.InterruptExecution(ctx, sid, "run_x"),
	} {
		if !sdkkernel.IsStatus(err, "not_found", "") {
			t.Errorf("%s on a foreign session: %v, want not_found", name, err)
		}
	}
	// 无效与缺失 Bearer 令牌均必须返回 401 unauthenticated JSON。
	for name, c := range map[string]*sdkkernel.Client{
		"missing": {BaseURL: e.srv.URL, HTTP: e.srv.Client()},
		"invalid": {BaseURL: e.srv.URL, Token: "not-a-valid-jwt", HTTP: e.srv.Client()},
	} {
		if _, err := c.GetSession(ctx, sid); !sdkkernel.IsStatus(err, "unauthenticated", "") {
			t.Errorf("%s token GetSession = %v, want unauthenticated", name, err)
		}
		if _, err := c.StreamSession(ctx, sid, 0, sdkkernel.StreamHandler{Event: func(*v1.Event) error { return nil }}); !sdkkernel.IsStatus(err, "unauthenticated", "") {
			t.Errorf("%s token StreamSession = %v, want unauthenticated", name, err)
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

// TestNodeWebSocketTextFrames：以文本帧发 Hello 的 Device Node 连接按 protojson 收发并登记为在线 Node。
func TestNodeWebSocketTextFrames(t *testing.T) {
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
	send(&v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: &v1.Hello{
		NodeId: "text-node-1", Token: mustSign("u"), Label: "TextNode",
	}}})
	if w := read().GetWelcome(); w == nil || w.GetNodeId() != "text-node-1" {
		t.Fatalf("expected welcome for text-node-1, got %v", w)
	}
	var nodes struct{ Nodes []map[string]any }
	e.doAs(mustSign("u"), "GET", "/v1/nodes", nil, &nodes)
	if len(nodes.Nodes) != 1 || nodes.Nodes[0]["nodeId"] != "text-node-1" {
		t.Fatalf("expected text-frame node registered in /v1/nodes, got %v", nodes.Nodes)
	}
}

// TestStreamResumesAfterTokenExpiry：SSE 流在令牌到期收到 ErrTokenExpired 后，
// 用刷新后的令牌带返回的 lastSeq 无缝续传，事件不漏、不重。
func TestStreamResumesAfterTokenExpiry(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := context.Background()
	short := func(context.Context) (string, error) { return blKey.Sign("yanshi", "u", 2*time.Second, time.Now()) }
	c := e.httpClient(short)
	sid, err := c.CreateSession(ctx, sdkkernel.CreateSessionRequest{TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}

	var rec recorder
	var connects atomic.Int32
	streamCtx, cancelStream := context.WithCancel(ctx)
	firstReady := make(chan struct{}, 1)
	streamDone := make(chan struct{})
	go func() {
		defer close(streamDone)
		var after uint64
		for {
			last, err := c.StreamSession(streamCtx, sid, after, sdkkernel.StreamHandler{
				Ready: func() {
					if connects.Add(1) == 1 {
						firstReady <- struct{}{}
					}
				},
				Event: rec.onEvent,
				Delta: rec.onDelta,
			})
			after = last
			if errors.Is(err, sdkkernel.ErrTokenExpired) {
				continue
			}
			rec.setErr(err)
			return
		}
	}()
	t.Cleanup(func() { cancelStream(); <-streamDone })
	select {
	case <-firstReady:
	case <-time.After(5 * time.Second):
		t.Fatal("initial SSE stream not ready")
	}

	if _, err := c.SubmitInput(ctx, sid, sdkkernel.SubmitInputRequest{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "first run completes", 5*time.Second, func() bool { return rec.completed(1) })
	eventually(t, "reconnect after token expires", 8*time.Second, func() bool { return connects.Load() >= 2 })
	if _, err := c.SubmitInput(ctx, sid, sdkkernel.SubmitInputRequest{Text: "again"}); err != nil {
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
	page, err := c.ListEvents(ctx, sid, sdkkernel.ListEventsOptions{Limit: 256})
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	var wantSeqs []uint64
	for _, ev := range page.GetEvents() {
		wantSeqs = append(wantSeqs, ev.GetSeq())
	}
	if !slices.Equal(gotSeqs, wantSeqs) {
		t.Fatalf("events across reconnect mismatch: got seqs %v, want %v", gotSeqs, wantSeqs)
	}
}

func pendingInteraction(events []*v1.Event) (string, uint64) {
	id := ""
	var ver uint64
	for _, ev := range events {
		if d := ev.GetEffectDispatched(); d != nil && d.GetInteraction() != nil {
			id = d.GetEffectId()
			ver = d.GetInteraction().GetVersion()
		}
		if ir := ev.GetEffectEvidenceRecorded(); ir != nil && ir.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION && ir.GetEffectId() == id {
			id = ""
			ver = 0
		}
	}
	return id, ver
}

// TestAskUserAcrossDevices：执行发起交互后挂起；手机和电脑同时经 interactions.v1 SSE 看到开启事件，
// 电脑经 HTTP 响应后双方看到执行完成；再次响应同一交互返回 conflict。
func TestAskUserAcrossDevices(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := context.Background()
	withInteractionsView := func() *sdkkernel.Client {
		base := e.srv.Client().Transport
		return &sdkkernel.Client{
			BaseURL:     e.srv.URL,
			TokenSource: userToken,
			HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if strings.HasSuffix(r.URL.Path, "/stream") {
					clone := r.Clone(r.Context())
					q := clone.URL.Query()
					q.Set("event_view", "interactions.v1")
					clone.URL.RawQuery = q.Encode()
					return base.RoundTrip(clone)
				}
				return base.RoundTrip(r)
			})},
		}
	}
	phone, pc := withInteractionsView(), withInteractionsView()
	sid, err := phone.CreateSession(ctx, sdkkernel.CreateSessionRequest{TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	var onPhone, onPC recorder
	startStream(t, phone, sid, 0, &onPhone)
	startStream(t, pc, sid, 0, &onPC)

	if _, err := phone.SubmitInput(ctx, sid, sdkkernel.SubmitInputRequest{Text: "ask 订哪个会议室？"}); err != nil {
		t.Fatal(err)
	}
	var interactionID string
	var interactionVer uint64
	eventually(t, "interaction reaches the pc", 5*time.Second, func() bool {
		events, _, _ := onPC.snapshot()
		interactionID, interactionVer = pendingInteraction(events)
		return interactionID != ""
	})
	if _, err := pc.RespondInteraction(ctx, sid, interactionID, &v1.RespondInteractionRequest{
		Version:    interactionVer,
		ResponseId: "r1",
		Response:   []byte(`{"choice":"b"}`),
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "both see the execution complete", 5*time.Second, func() bool { return onPhone.completed(1) && onPC.completed(1) })
	_, err = phone.RespondInteraction(ctx, sid, interactionID, &v1.RespondInteractionRequest{
		Version:    interactionVer,
		ResponseId: "r2",
		Response:   []byte(`{"choice":"a"}`),
	})
	if !sdkkernel.IsStatus(err, "conflict", "") {
		t.Fatalf("responding twice: %v, want conflict", err)
	}
}

// TestRetryAfterLostResponseAppliesOnce：以同一幂等 InputID 重复提交：
// 输入恰好生效一次；重试得到首次的 ExecID 且 Duplicate=true。
func TestRetryAfterLostResponseAppliesOnce(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := e.httpClient(userToken)
	sid, err := c.CreateSession(ctx, sdkkernel.CreateSessionRequest{TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	inputID := sdkkernel.NewInputID()
	req := sdkkernel.SubmitInputRequest{Text: "hello", InputID: inputID}

	first, err := c.SubmitInput(ctx, sid, req)
	if err != nil {
		t.Fatal(err)
	}
	again, err := c.SubmitInput(ctx, sid, req)
	if err != nil || !again.GetDuplicate() || again.GetExecId() != first.GetExecId() {
		t.Fatalf("second retry: %+v err=%v (first %+v)", again, err, first)
	}
	var rec recorder
	startStream(t, c, sid, 0, &rec)
	eventually(t, "execution completes", 5*time.Second, func() bool { return rec.completed(1) })
	events, _, _ := rec.snapshot()
	n := 0
	for _, ev := range events {
		if ev.GetInputAccepted().GetInputId() == inputID {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("input applied %d times", n)
	}
}
