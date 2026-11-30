package call

import (
	"context"
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/realtime"
)

type responseFixture struct {
	realtime.Session
	events  chan realtime.Event
	cancels int
}

func (r *responseFixture) Events() <-chan realtime.Event { return r.events }
func (r *responseFixture) CancelResponse() error         { r.cancels++; return nil }
func (r *responseFixture) Say(string) error              { return nil }

func TestInterruptedSayBeforeFirstFrameAllowsNextReply(t *testing.T) {
	for name, boundary := range map[string]realtime.Event{
		"speech":     {Kind: realtime.SpeechStarted},
		"transcript": {Kind: realtime.UserTranscript, Text: "换个问题", Final: true},
		"cancelled":  {Kind: realtime.ResponseCancelled, ResponseID: "old"},
	} {
		t.Run(name, func(t *testing.T) {
			rt := &responseFixture{events: make(chan realtime.Event, 8)}
			output := make(chan *v1.CallEvent, 8)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := &Call{m: &Manager{}, ctx: ctx, rt: rt, writes: make(chan func(), 8),
				responseIDs: map[string]struct{}{}, remoteCancels: map[string]*remoteCancel{},
				out: func(e *v1.CallEvent) error { output <- e; return nil }}
			c.speakNow("等待播报")
			c.Control(&v1.CallControl{Action: v1.CallAction_CALL_ACTION_INTERRUPT})
			if rt.cancels != 1 {
				t.Fatalf("待出声的播报取消次数 = %d", rt.cancels)
			}
			rt.events <- boundary
			rt.events <- realtime.Event{Kind: realtime.AssistantText, ResponseID: "next", Text: "新回复", Final: true}
			rt.events <- realtime.Event{Kind: realtime.AssistantAudio, ResponseID: "next", Audio: []byte{1, 2}}
			rt.events <- realtime.Event{Kind: realtime.ResponseDone, ResponseID: "next"}
			c.wg.Add(1)
			go c.listen()
			defer func() { cancel(); c.wg.Wait() }()
			timeLimit := time.NewTimer(300 * time.Millisecond)
			defer timeLimit.Stop()
			var text, audio bool
			for {
				select {
				case e := <-output:
					text = text || e.GetText().GetResponseId() == "next"
					audio = audio || e.GetAudio().GetResponseId() == "next"
					if d := e.GetResponseDone(); d != nil {
						if !text || !audio || d.GetResponseId() != "next" || d.GetTotalChunks() != 1 {
							t.Fatalf("下一轮回复不完整，终帧 %v", d)
						}
						return
					}
				case <-timeLimit.C:
					t.Fatalf("下一轮回复未写出，文本=%t，音频=%t", text, audio)
				}
			}
		})
	}
}

func TestIdleCallInterruptSkipsProvider(t *testing.T) {
	rt := &responseFixture{}
	c := &Call{rt: rt}
	c.Control(&v1.CallControl{Action: v1.CallAction_CALL_ACTION_INTERRUPT})
	if rt.cancels != 0 {
		t.Fatalf("没有回复时仍发出了 %d 次远端取消", rt.cancels)
	}
}
