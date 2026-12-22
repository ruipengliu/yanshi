package call

import (
	"context"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/callorch"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/feed"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/modelgw"
	"yanshi/internal/realtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue/memqueue"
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

type responseProvider struct{ rt *responseFixture }

func (p responseProvider) Open(context.Context, realtime.Config) (realtime.Session, error) {
	return p.rt, nil
}

func (*responseFixture) Audio([]byte) error { return nil }
func (*responseFixture) Close() error       { return nil }

func TestLateFirstFrameOfCancelledSayDoesNotBlockEvidence(t *testing.T) {
	ctx := t.Context()
	clk := clock.Real{}
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any",
		Call: agentdef.CallConfig{Model: "fixture/voice"}})
	if err != nil {
		t.Fatal(err)
	}
	log := memlog.New()
	store := &session.Store{Log: log, Waking: log.Waking(memqueue.New(clk)), IDs: ids.Random(), Clock: clk}
	svc := &service.Service{Store: store, Agents: agents}
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	rt := &responseFixture{events: make(chan realtime.Event, 8)}
	gateway := realtime.NewGateway()
	gateway.Register("fixture", responseProvider{rt})
	output := make(chan *v1.CallEvent, 16)
	m := &Manager{Service: svc, Gateway: &modelgw.Gateway{Realtime: gateway}, Orchestrator: callorch.Orchestrator{Agents: agents}, AllowedRealtimeModels: func(*v1.AgentRef) []string { return []string{"fixture/voice"} },
		Feed: feed.Source{Log: log, Live: live.NewMemBus()}, EvidenceWindow: 10 * time.Millisecond}
	c, err := m.Start(ctx, StartRequest{SessionID: sid, CallID: "call", DeviceID: "phone"}, func(e *v1.CallEvent) error {
		output <- e
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.End(service.CallEndHangup)
		<-c.Done()
	})
	c.speakNow("取消的播报")
	c.Control(&v1.CallControl{Action: v1.CallAction_CALL_ACTION_INTERRUPT})
	rt.events <- realtime.Event{Kind: realtime.AssistantAudio, ResponseID: "old", Audio: []byte{1, 2}}
	rt.events <- realtime.Event{Kind: realtime.AssistantText, ResponseID: "new", Text: "下一轮", Final: true}
	rt.events <- realtime.Event{Kind: realtime.AssistantAudio, ResponseID: "new", Audio: []byte{1, 2}}
	rt.events <- realtime.Event{Kind: realtime.ResponseDone, ResponseID: "new"}

	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		rows, err := eventlog.ReadAll(ctx, log, sid, 0)
		if err != nil {
			t.Fatal(err)
		}
		if last := rows[len(rows)-1].GetCallTranscript(); last != nil {
			final := rows[len(rows)-2].GetStreamEvidenceRecorded()
			if last.GetText() != "下一轮" || last.GetPlayback() != v1.CallTranscript_PLAYBACK_UNVERIFIED ||
				final.GetGeneration() != 1 || final.GetEndReason() != "response_done" {
				t.Fatalf("落盘的证据 = %v，转写 = %v", final, last)
			}
			break
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("取消的播报阻塞了下一轮落盘")
		}
	}
	c.End(service.CallEndHangup)
	select {
	case <-c.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("挂断仍在等待证据排空")
	}
}
