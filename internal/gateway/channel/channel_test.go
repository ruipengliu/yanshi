package channel_test

import (
	"context"
	"sync"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/channel"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type outbox struct {
	mu   sync.Mutex
	msgs []*v2.GatewayMessage
}

func (o *outbox) send(m *v2.GatewayMessage) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.msgs = append(o.msgs, m)
	return nil
}

func (o *outbox) find(pred func(*v2.GatewayMessage) bool) bool {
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
	targets, err := target.NewRegistry(
		&target.Target{BusinessLine: "bl", ID: "a", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "https://decider.example"}},
		&target.Target{BusinessLine: "bl", ID: "a", Version: "2", Decider: target.DeciderEndpoint{URL: "https://decider.example"}},
		&target.Target{BusinessLine: "other", ID: "a", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "https://decider.example"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clock.Real{}), wiring.Options{
		Clock:         clock.Real{},
		Targets:       targets,
		Observability: wiring.ObservabilityOptions{Live: live.NewMemBus()},
	})
	svc := k.Service
	sid, err := svc.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	mem := presence.NewMem()
	return &channel.Handler{Service: svc, Live: live.NewMemBus(), Presence: &presence.Service{Store: slowRemove{mem}, Clock: clock.Real{}}}, mem, sid
}

var me = channel.Identity{BusinessLine: "bl", EndUser: "u", DeviceID: "d1", Label: "phone", Kind: "mobile"}

func subscribe(sid string) *v2.NodeMessage {
	return &v2.NodeMessage{Msg: &v2.NodeMessage_Subscribe{Subscribe: &v2.Subscribe{SessionId: sid}}}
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
		id, err := authenticator.Authenticate(ctx, &v2.Hello{Token: token})
		if err != nil {
			t.Fatal(err)
		}
		return channel.Identity{BusinessLine: id.BusinessLine, EndUser: id.EndUser}
	}
	create := func(id channel.Identity, key, version, wantCode string) string {
		t.Helper()
		resp := h.Request(ctx, id, &v2.ClientRequest{RequestId: "create", Op: &v2.ClientRequest_CreateSession{
			CreateSession: &v2.CreateSession{TargetId: "a", TargetVersion: version, IdempotencyKey: key},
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
	c.Handle(&v2.NodeMessage{Msg: &v2.NodeMessage_Activity{Activity: &v2.Activity{SessionId: sid, Focused: true}}})
	focused := func() bool {
		es, _, _ := mem.List(context.Background(), sid, time.Now())
		return len(es) == 1 && es[0].Focused && es[0].DeviceID == "d1"
	}
	// 每次都等前一个订阅写入记录之后再重复订阅（或先退订再订阅）：此时旧订阅退出时一定会撤下记录。
	for i := range 4 {
		eventually(t, "focused entry", focused)
		if i%2 == 1 {
			c.Handle(&v2.NodeMessage{Msg: &v2.NodeMessage_Unsubscribe{Unsubscribe: &v2.Unsubscribe{SessionId: sid}}})
			c.Handle(subscribe(sid))
			c.Handle(&v2.NodeMessage{Msg: &v2.NodeMessage_Activity{Activity: &v2.Activity{SessionId: sid, Focused: true}}})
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
	c.Handle(&v2.NodeMessage{Msg: &v2.NodeMessage_Activity{Activity: &v2.Activity{SessionId: sid, Focused: true}}})
	c.Handle(subscribe(sid))
	c.Handle(&v2.NodeMessage{Msg: &v2.NodeMessage_Activity{Activity: &v2.Activity{SessionId: sid, Focused: true}}})
	eventually(t, "not_found", func() bool {
		return out.find(func(m *v2.GatewayMessage) bool { return m.GetSubscriptionEnded().GetReason() == "not_found" })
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
		sid, err := h.Service.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
		if err != nil {
			t.Fatal(err)
		}
		c.Handle(subscribe(sid))
	}
	eventually(t, "limit", func() bool {
		return out.find(func(m *v2.GatewayMessage) bool { return m.GetSubscriptionEnded().GetReason() == "limit" })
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
	resp := h.Request(ctx, me, &v2.ClientRequest{
		RequestId: "req-create",
		Op:        &v2.ClientRequest_CreateSession{CreateSession: &v2.CreateSession{TargetId: "a"}},
	})
	if resp.GetError() == nil || resp.GetError().GetCode() != "forbidden" {
		t.Fatalf("CreateSession expected forbidden, got %+v", resp.GetError())
	}

	// 允许的操作正常执行：Submit
	resp = h.Request(ctx, me, &v2.ClientRequest{
		RequestId: "req-submit",
		Op: &v2.ClientRequest_Submit{Submit: &v2.SubmitInput{
			SessionId: sid,
			Input:     []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "hi"}}}},
		}},
	})
	if resp.GetError() != nil || resp.GetExecId() == "" {
		t.Fatalf("allowed Submit failed: %+v", resp)
	}

	// 未授权的 Interrupt / Close / Decide / RespondInteraction / CancelEffect 全部被拒。
	for _, tc := range []struct {
		name string
		op   *v2.ClientRequest
	}{
		{"interrupt", &v2.ClientRequest{RequestId: "r-int", Op: &v2.ClientRequest_Interrupt{Interrupt: &v2.InterruptExecution{SessionId: sid, ExecId: resp.GetExecId()}}}},
		{"close", &v2.ClientRequest{RequestId: "r-cls", Op: &v2.ClientRequest_Close{Close: &v2.CloseSession{SessionId: sid}}}},
		{"decide", &v2.ClientRequest{RequestId: "r-dec", Op: &v2.ClientRequest_Decide{Decide: &v2.DecideApproval{SessionId: sid, EffectId: "c1", Approve: true}}}},
		{"respond_interaction", &v2.ClientRequest{RequestId: "r-ans", Op: &v2.ClientRequest_RespondInteraction{RespondInteraction: &v2.RespondInteraction{SessionId: sid, InteractionId: "q1", ResponseId: "r1", PayloadJson: []byte(`{"text":"ok"}`)}}}},
		{"cancel_effect", &v2.ClientRequest{RequestId: "r-bg", Op: &v2.ClientRequest_CancelEffect{CancelEffect: &v2.CancelEffect{SessionId: sid, EffectId: "b1"}}}},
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
		return out.find(func(m *v2.GatewayMessage) bool { return m.GetSubscriptionEnded().GetReason() == "forbidden" })
	})
	// CallStart 在未授予 sessions.speech 时同样返回 forbidden。
	c.Handle(&v2.NodeMessage{Msg: &v2.NodeMessage_CallStart{CallStart: &v2.CallStart{SessionId: sid, CallId: "call-1"}}})
	eventually(t, "forbidden call error", func() bool {
		return out.find(func(m *v2.GatewayMessage) bool {
			return m.GetCallEvent().GetError().GetCode() == "forbidden"
		})
	})
}
