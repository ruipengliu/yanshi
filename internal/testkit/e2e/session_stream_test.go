package e2e

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

// 用真实 HTTP 网关重试建会话和输入。第一次消费输入失败，续传必须从上次已确认事件之后开始。
func TestSDKResumesUnconfirmedInput(t *testing.T) {
	t.Parallel()
	server := instance(t, memStores(), 2, true)
	c := kernel.Client{BaseURL: server.URL, HTTP: server.Client(), Token: serviceToken(t)}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	create := kernel.CreateSessionRequest{EndUser: "u", TargetID: "dev", IdempotencyKey: "sdk-session"}
	sid, err := c.CreateSession(ctx, create)
	if err != nil {
		t.Fatal(err)
	}
	if repeated, err := c.CreateSession(ctx, create); err != nil || repeated != sid {
		t.Fatalf("session replay mismatch: %v", err)
	}
	input := kernel.SubmitInputRequest{Text: "hello", InputID: "sdk-input"}
	result, err := c.SubmitInput(ctx, sid, input)
	if err != nil || result.GetExecId() == "" || result.GetDuplicate() {
		t.Fatalf("first input: %v", err)
	}
	if repeated, err := c.SubmitInput(ctx, sid, input); err != nil || repeated.GetExecId() != result.GetExecId() || !repeated.GetDuplicate() {
		t.Fatalf("input replay mismatch: %v", err)
	}
	interrupted := errors.New("stop after observing input")
	var seq uint64
	consume := kernel.StreamHandler{Event: func(e *v1.Event) error {
		if in := e.GetInputAccepted(); in != nil {
			if in.GetInputId() != input.InputID || in.GetExecId() != result.GetExecId() {
				t.Fatal("received input from a different request")
			}
			if seq != 0 && seq != e.GetSeq() {
				t.Fatal("unconfirmed input was replaced")
			}
			seq = e.GetSeq()
			return interrupted
		}
		return nil
	}}
	last, err := c.StreamSession(ctx, sid, 0, consume)
	if !errors.Is(err, interrupted) || last == 0 || last >= seq {
		t.Fatalf("last=%d input=%d err=%v", last, seq, err)
	}
	resumed, err := c.StreamSession(ctx, sid, last, consume)
	if !errors.Is(err, interrupted) || resumed != last {
		t.Fatalf("resumed=%d, last=%d, err=%v", resumed, last, err)
	}
}
