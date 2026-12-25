package channel_test

import (
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func TestHandlerAllowRequestHook(t *testing.T) {
	h, _, sid := setup(t)
	allowed := false
	h.AllowRequest = func(bl, eu string) bool {
		if bl != "bl" || eu != "u" {
			t.Errorf("unexpected identity: %q/%q", bl, eu)
		}
		return allowed
	}
	out := &outbox{}
	conn := h.Open(t.Context(), me, out.send)
	defer conn.Close()

	req := &v2.NodeMessage{Msg: &v2.NodeMessage_Request{Request: &v2.ClientRequest{
		RequestId: "req-1",
		Op:        &v2.ClientRequest_Interrupt{Interrupt: &v2.InterruptExecution{SessionId: sid, ExecId: "exec-1"}},
	}}}
	if !conn.Handle(req) {
		t.Fatal("Handle returned false for NodeMessage_Request")
	}
	if !out.find(func(m *v2.GatewayMessage) bool {
		resp := m.GetResponse()
		return resp.GetRequestId() == "req-1" && resp.GetError().GetCode() == "rate_limited"
	}) {
		t.Fatalf("expected rate_limited response, got %+v", out.msgs)
	}
}
