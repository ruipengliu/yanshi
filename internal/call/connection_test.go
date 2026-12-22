package call_test

import (
	"context"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/app"
	"yanshi/internal/channel"
	"yanshi/internal/realtime/fake"
	"yanshi/internal/service"
	"yanshi/internal/session"
)

// 设备可以在收到 Ready 的同一刻发送第一帧，也可以在收到 Ended 时立即拨下一通。
// 在发送回调返回之前交回消息，固定网络来回快于启动或清理协程的顺序。
func TestCallConnectionHandoff(t *testing.T) {
	for _, firstAudio := range []bool{true, false} {
		name := "redial"
		if firstAudio {
			name = "first-audio"
		}
		t.Run(name, func(t *testing.T) {
			core, _, sid := voiceCallCore(t, app.Options{})
			handler := channel.Handler{Service: core.Service, Calls: core.Calls}
			identity := channel.Identity{BusinessLine: "voice", EndUser: "user", DeviceID: "phone"}
			events := make(chan *v1.CallEvent, 32)
			var conn *channel.Conn
			dial := func(id string) {
				conn.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_CallStart{CallStart: &v1.CallStart{SessionId: sid, CallId: id}}})
			}
			conn = handler.Open(t.Context(), identity, func(msg *v1.GatewayMessage) error {
				e := msg.GetCallEvent()
				events <- e
				if e.GetCallId() == "a" {
					if firstAudio && e.GetReady() != nil {
						conn.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_CallAudio{CallAudio: &v1.CallAudio{
							CallId: "a", Pcm: fake.Utterance("你好"),
						}}})
					}
					if !firstAudio && e.GetEnded() != nil {
						dial("b")
					}
				}
				return nil
			})
			defer conn.Close()
			dial("a")
			waitVoiceEvent(t, events, func(e *v1.CallEvent) bool { return e.GetReady() != nil })
			if firstAudio {
				waitVoiceEvent(t, events, func(e *v1.CallEvent) bool {
					return e.GetText().GetFinal() && e.GetText().GetText() == "你说：你好"
				})
				return
			}
			conn.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_CallControl{CallControl: &v1.CallControl{
				CallId: "a", Action: v1.CallAction_CALL_ACTION_HANGUP,
			}}})
			second := waitVoiceEvent(t, events, func(e *v1.CallEvent) bool { return e.GetCallId() == "b" })
			if second.GetReady() == nil {
				t.Fatalf("第二通未接通，错误 %v", second.GetError())
			}
		})
	}
}

type waitingSnapshot struct {
	session.Snapshots
	reading chan struct{}
}

func (s waitingSnapshot) Get(ctx context.Context, _ string) (*v1.SessionSnapshot, error) {
	close(s.reading)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestCallHangupWhileCheckingOwner(t *testing.T) {
	core, provider, sid := voiceCallCore(t, app.Options{})
	reading := make(chan struct{})
	store := core.Service.Store
	store.Snapshots = waitingSnapshot{store.Snapshots, reading}
	handler := channel.Handler{Service: core.Service, Calls: core.Calls}
	events := make(chan *v1.CallEvent, 4)
	conn := handler.Open(t.Context(), channel.Identity{BusinessLine: "voice", EndUser: "user", DeviceID: "phone"}, func(m *v1.GatewayMessage) error {
		events <- m.GetCallEvent()
		return nil
	})
	defer conn.Close()
	conn.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_CallStart{CallStart: &v1.CallStart{SessionId: sid, CallId: "a"}}})
	select {
	case <-reading:
	case <-time.After(2 * time.Second):
		t.Fatal("未开始校验通话归属")
	}
	conn.Handle(&v1.NodeMessage{Msg: &v1.NodeMessage_CallControl{CallControl: &v1.CallControl{
		CallId: "a", Action: v1.CallAction_CALL_ACTION_HANGUP,
	}}})
	select {
	case e := <-events:
		if e.GetEnded().GetReason() != service.CallEndHangup || e.GetCallId() != "a" || len(provider.Sessions()) != 0 {
			t.Fatalf("握手前应只通知挂断，收到 %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("设备挂断后没有收到结束通知")
	}
}
