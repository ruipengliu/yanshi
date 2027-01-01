package channel_test

import (
	"context"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/channel"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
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

func setup(t *testing.T) (*channel.Handler, string) {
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
	return &channel.Handler{Service: svc, Live: live.NewMemBus()}, sid
}

var me = channel.Identity{BusinessLine: "bl", EndUser: "u", DeviceID: "d1", Label: "phone", Kind: "mobile"}

func subscribe(sid string) *v1.NodeMessage {
	return &v1.NodeMessage{Msg: &v1.NodeMessage_Subscribe{Subscribe: &v1.Subscribe{SessionId: sid}}}
}

func TestKeyedCreateConnection(t *testing.T) {
	ctx := context.Background()
	h, _ := setup(t)
	h.Service.Index = memstore.New(memstore.Options{}).CoreStores().Index
	h.Service.Deletions = memstore.New(memstore.Options{}).CoreStores().Deletions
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
			CreateSession: &v1.CreateSession{TargetId: "a", TargetVersion: version, IdempotencyKey: key},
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

func TestForeignSessionEndsNotFound(t *testing.T) {
	h, sid := setup(t)
	var out outbox
	other := me
	other.EndUser = "someone-else"
	c := h.Open(context.Background(), other, out.send)
	defer c.Close()
	c.Handle(subscribe(sid))
	eventually(t, "not_found", func() bool {
		return out.find(func(m *v1.GatewayMessage) bool { return m.GetSubscriptionEnded().GetReason() == "not_found" })
	})
}

func TestSubscriptionLimit(t *testing.T) {
	h, _ := setup(t)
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
		return out.find(func(m *v1.GatewayMessage) bool { return m.GetSubscriptionEnded().GetReason() == "limit" })
	})
}

func TestChannelClientAccessHardening(t *testing.T) {
	h, sid := setup(t)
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
		Op:        &v1.ClientRequest_CreateSession{CreateSession: &v1.CreateSession{TargetId: "a"}},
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
	if resp.GetError() != nil || resp.GetExecId() == "" {
		t.Fatalf("allowed Submit failed: %+v", resp)
	}

	// 未授权的 Interrupt / Close / Decide / RespondInteraction / CancelEffect 全部被拒。
	for _, tc := range []struct {
		name string
		op   *v1.ClientRequest
	}{
		{"interrupt", &v1.ClientRequest{RequestId: "r-int", Op: &v1.ClientRequest_Interrupt{Interrupt: &v1.InterruptExecution{SessionId: sid, ExecId: resp.GetExecId()}}}},
		{"close", &v1.ClientRequest{RequestId: "r-cls", Op: &v1.ClientRequest_Close{Close: &v1.CloseSession{SessionId: sid}}}},
		{"decide", &v1.ClientRequest{RequestId: "r-dec", Op: &v1.ClientRequest_Decide{Decide: &v1.DecideApproval{SessionId: sid, EffectId: "c1", Approve: true}}}},
		{"respond_interaction", &v1.ClientRequest{RequestId: "r-ans", Op: &v1.ClientRequest_RespondInteraction{RespondInteraction: &v1.RespondInteraction{SessionId: sid, InteractionId: "q1", ResponseId: "r1", PayloadJson: []byte(`{"text":"ok"}`)}}}},
		{"cancel_effect", &v1.ClientRequest{RequestId: "r-bg", Op: &v1.ClientRequest_CancelEffect{CancelEffect: &v1.CancelEffect{SessionId: sid, EffectId: "b1"}}}},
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
}
