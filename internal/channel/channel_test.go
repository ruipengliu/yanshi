package channel_test

import (
	"context"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/auth"
	"yanshi/internal/channel"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	"yanshi/internal/node"
	"yanshi/internal/presence"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue/memqueue"
)

type outbox struct {
	mu   sync.Mutex
	msgs []*v1.GatewayMessage
}

func (o *outbox) send(m *v1.GatewayMessage) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.msgs = append(o.msgs, m)
	return nil
}

func (o *outbox) find(pred func(*v1.GatewayMessage) bool) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, m := range o.msgs {
		if pred(m) {
			return true
		}
	}
	return false
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// slowRemove 让撤下记录变慢（如数据库延迟），暴露旧订阅撤下与新订阅写入之间的竞争。
type slowRemove struct{ *presence.Mem }

func (s slowRemove) Remove(ctx context.Context, sid, conn string) error {
	time.Sleep(20 * time.Millisecond)
	return s.Mem.Remove(ctx, sid, conn)
}

func setup(t *testing.T) (*channel.Handler, *presence.Mem, string) {
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	if err != nil {
		t.Fatal(err)
	}
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Random(), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Agents: agents}
	sid, err := svc.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	mem := presence.NewMem()
	return &channel.Handler{Service: svc, Live: live.NewMemBus(), Presence: &presence.Service{Store: slowRemove{mem}, Clock: clock.Real{}}}, mem, sid
}

var me = channel.Identity{BusinessLine: "bl", EndUser: "u", DeviceID: "d1", Label: "phone", Kind: "mobile"}

func subscribe(sid string) *v1.NodeMessage {
	return &v1.NodeMessage{Msg: &v1.NodeMessage_Subscribe{Subscribe: &v1.Subscribe{SessionId: sid}}}
}

func TestKeyedCreateConnection(t *testing.T) {
	ctx := context.Background()
	h, _, _ := setup(t)
	h.Service.Index = lifecycle.NewMemIndex()
	h.Service.Deletions = lifecycle.NewMemDeletions()
	h.Service.SessionKeySecret = []byte("yanshi-test-session-key-secret-v1")
	keys := map[string]*auth.SigningKey{}
	var lines []auth.BusinessLine
	for _, bl := range []string{"bl", "other"} {
		key, err := auth.GenerateDevKey(bl, bl+"-1")
		if err != nil {
			t.Fatal(err)
		}
		line, err := key.Public()
		if err != nil {
			t.Fatal(err)
		}
		keys[bl], lines = key, append(lines, line)
	}
	verifier, err := auth.NewJWT("yanshi", clock.Real{}, lines...)
	if err != nil {
		t.Fatal(err)
	}
	authenticator := node.TokenAuth{Verifier: verifier}
	identity := func(bl, eu string) channel.Identity {
		t.Helper()
		token, err := keys[bl].Sign("yanshi", eu, time.Minute, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		id, err := authenticator.Authenticate(ctx, &v1.Hello{Token: token})
		if err != nil {
			t.Fatal(err)
		}
		return channel.Identity{BusinessLine: id.BusinessLine, EndUser: id.EndUser}
	}
	create := func(id channel.Identity, key, version, wantCode string) string {
		t.Helper()
		resp := h.Request(ctx, id, &v1.ClientRequest{RequestId: "create", Op: &v1.ClientRequest_CreateSession{
			CreateSession: &v1.CreateSession{Agent: "a", AgentVersion: version, IdempotencyKey: key},
		}})
		if resp.GetError().GetCode() != wantCode || (resp.GetSessionId() != "") != (wantCode == "") {
			t.Fatalf("create response = %v; want error code %q", resp, wantCode)
		}
		return resp.GetSessionId()
	}
	owner := identity("bl", "u")
	id := create(owner, "intent", "", "")
	if replay := create(owner, "intent", "1", ""); replay != id {
		t.Fatalf("replay = %q; want %q", replay, id)
	}
	otherUser := create(identity("bl", "other"), "intent", "", "")
	otherLine := create(identity("other", "u"), "intent", "", "")
	if otherUser == id || otherLine == id || otherUser == otherLine {
		t.Fatal("idempotency key crossed an identity boundary")
	}
	create(owner, "intent", "2", "conflict")
	create(owner, "invalid key", "", "invalid")
	if err := h.Service.Delete(ctx, id, "end_user", ""); err != nil {
		t.Fatal(err)
	}
	create(owner, "intent", "", "not_found")
	h.Service.SessionKeySecret = nil
	create(owner, "unconfigured", "", "invalid")
}

// TestResubscribeKeepsPresence：重复订阅时旧订阅撤下记录在前、新订阅写入在后，记录不会被旧订阅误删；
// 前台状态沿用。连接关闭后记录撤下。
func TestResubscribeKeepsPresence(t *testing.T) {
	h, mem, sid := setup(t)
	var out outbox
	c := h.Open(context.Background(), me, out.send)
	c.Handle(subscribe(sid))
	c.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_Activity{Activity: &v1.Activity{SessionId: sid, Focused: true}}})
	focused := func() bool {
		es, _, _ := mem.List(context.Background(), sid, time.Now())
		return len(es) == 1 && es[0].Focused && es[0].DeviceID == "d1"
	}
	// 每次都等前一个订阅写入记录之后再重复订阅（或先退订再订阅）：此时旧订阅退出时一定会撤下记录。
	for i := range 4 {
		eventually(t, "focused entry", focused)
		if i%2 == 1 {
			c.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_Unsubscribe{Unsubscribe: &v1.Unsubscribe{SessionId: sid}}})
			c.Handle(subscribe(sid))
			c.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_Activity{Activity: &v1.Activity{SessionId: sid, Focused: true}}})
			continue
		}
		c.Handle(subscribe(sid))
	}
	eventually(t, "one focused entry after resubscribing", focused)
	time.Sleep(100 * time.Millisecond)
	if !focused() {
		t.Fatal("presence entry lost after resubscribing")
	}
	c.Close()
	if mem.HasSession(sid) {
		t.Fatal("presence entry left after the connection closed")
	}
}

// TestForeignSessionLeavesNoPresence：订阅他人的 Session 以 not_found 结束，不留下在场记录；
// 对未订阅的 Session 报告状态也不写入。
func TestForeignSessionLeavesNoPresence(t *testing.T) {
	h, mem, sid := setup(t)
	var out outbox
	other := me
	other.EndUser = "someone-else"
	c := h.Open(context.Background(), other, out.send)
	defer c.Close()
	c.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_Activity{Activity: &v1.Activity{SessionId: sid, Focused: true}}})
	c.Handle(subscribe(sid))
	c.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_Activity{Activity: &v1.Activity{SessionId: sid, Focused: true}}})
	eventually(t, "not_found", func() bool {
		return out.find(func(m *v1.GatewayMessage) bool { return m.GetSubscriptionEnded().GetReason() == "not_found" })
	})
	if mem.HasSession(sid) {
		t.Fatal("a foreign subscription wrote presence")
	}
}

func TestSubscriptionLimit(t *testing.T) {
	h, _, _ := setup(t)
	var out outbox
	c := h.Open(context.Background(), me, out.send)
	defer c.Close()
	// 用真实存在的 Session：不存在的会立即以 not_found 结束、让出名额。
	for range channel.MaxSubscriptions + 1 {
		sid, err := h.Service.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
		if err != nil {
			t.Fatal(err)
		}
		c.Handle(subscribe(sid))
	}
	eventually(t, "limit", func() bool {
		return out.find(func(m *v1.GatewayMessage) bool { return m.GetSubscriptionEnded().GetReason() == "limit" })
	})
}

func TestChannelClientAccessHardening(t *testing.T) {
	h, _, sid := setup(t)
	access, err := auth.NewClientAccess([]auth.BusinessLine{
		{
			Name:                       "bl",
			SessionCreationServiceOnly: true,
			ClientRoutes: auth.ClientRouteSettings{
				Allow: []string{auth.RouteSessionsInput, auth.RouteSessionsStream},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.ClientAccess = access

	ctx := context.Background()
	resp := h.Request(ctx, me, &v1.ClientRequest{
		RequestId: "req-create",
		Op:        &v1.ClientRequest_CreateSession{CreateSession: &v1.CreateSession{Agent: "a"}},
	})
	if resp.GetError() == nil || resp.GetError().GetCode() != "forbidden" {
		t.Fatalf("CreateSession expected forbidden, got %+v", resp.GetError())
	}

	// 允许的操作正常执行：Submit
	resp = h.Request(ctx, me, &v1.ClientRequest{
		RequestId: "req-submit",
		Op: &v1.ClientRequest_Submit{Submit: &v1.SubmitInput{
			SessionId: sid,
			Input:     []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}},
		}},
	})
	if resp.GetError() != nil || resp.GetRunId() == "" {
		t.Fatalf("allowed Submit failed: %+v", resp)
	}

	// 未授权的 Interrupt / Close / Decide / Answer / CancelBackground 全部被拒。
	for _, tc := range []struct {
		name string
		op   *v1.ClientRequest
	}{
		{"interrupt", &v1.ClientRequest{RequestId: "r-int", Op: &v1.ClientRequest_Interrupt{Interrupt: &v1.InterruptRun{SessionId: sid, RunId: resp.GetRunId()}}}},
		{"close", &v1.ClientRequest{RequestId: "r-cls", Op: &v1.ClientRequest_Close{Close: &v1.CloseSession{SessionId: sid}}}},
		{"decide", &v1.ClientRequest{RequestId: "r-dec", Op: &v1.ClientRequest_Decide{Decide: &v1.DecideApproval{SessionId: sid, CallId: "c1", Approve: true}}}},
		{"answer", &v1.ClientRequest{RequestId: "r-ans", Op: &v1.ClientRequest_Answer{Answer: &v1.AnswerQuestion{SessionId: sid, CallId: "q1", Text: "ok"}}}},
		{"cancel_bg", &v1.ClientRequest{RequestId: "r-bg", Op: &v1.ClientRequest_CancelBackground{CancelBackground: &v1.CancelBackground{SessionId: sid, CallId: "b1"}}}},
	} {
		r := h.Request(ctx, me, tc.op)
		if r.GetError() == nil || r.GetError().GetCode() != "forbidden" {
			t.Fatalf("%s expected forbidden, got %+v", tc.name, r.GetError())
		}
	}

	// 未授予 sessions.stream 时订阅直接以 forbidden 结束。
	accessNoStream, err := auth.NewClientAccess([]auth.BusinessLine{
		{Name: "bl", ClientRoutes: auth.ClientRouteSettings{Allow: []string{auth.RouteSessionsInput}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.ClientAccess = accessNoStream
	var out outbox
	c := h.Open(ctx, me, out.send)
	defer c.Close()
	c.Handle(subscribe(sid))
	eventually(t, "forbidden subscription end", func() bool {
		return out.find(func(m *v1.GatewayMessage) bool { return m.GetSubscriptionEnded().GetReason() == "forbidden" })
	})
	// CallStart 在未授予 sessions.speech 时同样返回 forbidden。
	c.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_CallStart{CallStart: &v1.CallStart{SessionId: sid, CallId: "call-1"}}})
	eventually(t, "forbidden call error", func() bool {
		return out.find(func(m *v1.GatewayMessage) bool {
			return m.GetCallEvent().GetError().GetCode() == "forbidden"
		})
	})
}
