package channel_test

import (
	"context"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestHandlerAllowRequestHook(t *testing.T) {
	h, sid := setup(t)
	allowed := false
	h.AllowRequest = func(_ context.Context, bl, eu string) bool {
		if bl != "bl" || eu != "u" {
			t.Errorf("unexpected identity: %q/%q", bl, eu)
		}
		return allowed
	}
	out := &outbox{}
	conn := h.Open(t.Context(), me, out.send)
	defer conn.Close()

	req := &v1.NodeMessage{Msg: &v1.NodeMessage_Request{Request: &v1.ClientRequest{
		RequestId: "req-1",
		Op:        &v1.ClientRequest_Interrupt{Interrupt: &v1.InterruptExecution{SessionId: sid, ExecId: "exec-1"}},
	}}}
	if !conn.Handle(req) {
		t.Fatal("Handle returned false for NodeMessage_Request")
	}
	if !out.find(func(m *v1.GatewayMessage) bool {
		resp := m.GetResponse()
		return resp.GetRequestId() == "req-1" && resp.GetError().GetCode() == "rate_limited"
	}) {
		t.Fatalf("expected rate_limited response, got %+v", out.msgs)
	}
}
