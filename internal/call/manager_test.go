package call_test

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/callhistory"
	"yanshi/internal/agent/callorch"
	"yanshi/internal/app"
	"yanshi/internal/call"
	"yanshi/internal/call/callapi"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/realtime"
	"yanshi/internal/realtime/fake"
	"yanshi/internal/service"
	"yanshi/internal/usage"
)

func newVoiceCall(t *testing.T, opts app.Options) (*app.Core, *fake.Session, string, <-chan *v1.CallEvent) {
	t.Helper()
	core, provider, sid := voiceCallCore(t, opts)
	events := startVoiceCall(t, core, sid)
	return core, provider.Sessions()[0], sid, events
}

func voiceCallCore(t *testing.T, opts app.Options) (*app.Core, *fake.Provider, string) {
	t.Helper()
	clk := clock.Real{}
	agents := opts.Agents
	if agents == nil {
		var err error
		agents, err = agentdef.NewRegistry(&agentdef.Def{Name: "voice", Version: "1", Model: "text/echo",
			Call: agentdef.CallConfig{Model: "fake/voice"}})
		if err != nil {
			t.Fatal(err)
		}
	}
	provider := &fake.Provider{}
	opts.Realtime = realtime.NewGateway()
	opts.Realtime.Register("fake", provider)
	opts.Clock, opts.Agents, opts.Live = clk, agents, live.NewMemBus()
	switch o := opts.CallOrchestrator.(type) {
	case *testOrchestrator:
		o.Agents = agents
	case *captureCallView:
		o.Agents = agents
	}
	core := app.NewCore(app.Memory(clk), opts)
	core.Calls.EvidenceWindow = 5 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "voice", EndUser: "user", Agent: "voice"})
	if err != nil {
		t.Fatal(err)
	}
	return core, provider, sid
}

func startVoiceCall(t *testing.T, core *app.Core, sid string) <-chan *v1.CallEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	events := make(chan *v1.CallEvent, 16)
	voice, err := core.Calls.Start(ctx, call.StartRequest{SessionID: sid, CallID: "fixture", DeviceID: "phone"},
		func(e *v1.CallEvent) error { events <- e; return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { voice.End(service.CallEndHangup); <-voice.Done() })
	return events
}

func TestCallMetersEachRealtimeReportOnce(t *testing.T) {
	uses := usage.NewMem()
	_, raw, _, events := newVoiceCall(t, app.Options{Meter: &usage.Meter{Store: uses, Prices: &usage.PriceList{}}})
	raw.Emit(
		realtime.Event{Kind: realtime.UsageReport, Usage: realtime.Usage{InputAudio: 5, OutputText: 3}},
		realtime.Event{Kind: realtime.UsageReport, Usage: realtime.Usage{InputAudio: 7, OutputText: 1}},
		realtime.Event{Kind: realtime.UserTranscript, Text: "已收到用量"},
	)
	waitVoiceEvent(t, events, func(e *v1.CallEvent) bool { return e.GetText().GetText() == "已收到用量" })
	now := time.Now()
	rows, err := uses.Report(t.Context(), usage.Query{BusinessLine: "voice", GroupBy: usage.ByModel,
		From: now.Add(-time.Hour), To: now.Add(time.Hour)})
	if err != nil || len(rows) != 1 || rows[0].Calls != 2 || rows[0].InputTokens != 12 || rows[0].OutputTokens != 4 {
		t.Fatalf("实时用量 %v，错误 %v", rows, err)
	}
}

type testOrchestrator struct{ callorch.Orchestrator }

const testVoiceTool = "record_marker"

func (o testOrchestrator) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	plan, err := o.Orchestrator.Prepare(view)
	if err != nil {
		return plan, err
	}
	plan.Config.Tools = append(plan.Config.Tools, realtime.Tool{Name: testVoiceTool, ParametersJSON: `{"type":"object"}`})
	return plan, nil
}

func (o testOrchestrator) OnCallFact(fact *v1.StreamToolRequested) callapi.ToolAction {
	if fact.GetToolName() == testVoiceTool {
		return callapi.ToolAction{Input: "通话测试标记"}
	}
	return o.Orchestrator.OnCallFact(fact)
}

func TestCallRejectsRealtimeModelOutsidePinnedBounds(t *testing.T) {
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "voice", Version: "1", Model: "text/echo",
		Call: agentdef.CallConfig{Model: "fake/voice"}})
	if err != nil {
		t.Fatal(err)
	}
	core, provider, sid := voiceCallCore(t, app.Options{Agents: agents})
	def, err := agents.Get(&v1.AgentRef{Name: "voice", Version: "1"})
	if err != nil {
		t.Fatal(err)
	}
	def.Call.Model = "fake/other"
	voice, err := core.Calls.Start(t.Context(), call.StartRequest{SessionID: sid, CallID: "fixture", DeviceID: "phone"},
		func(*v1.CallEvent) error { return nil })
	if voice != nil || !errors.Is(err, call.ErrNotSupported) || len(provider.Sessions()) != 0 {
		t.Fatalf("越权模型打开了通话：%v，错误 %v", voice, err)
	}
}

func TestCallUsesAdditionalOrchestratorTool(t *testing.T) {
	core, raw, sid, events := newVoiceCall(t, app.Options{CallOrchestrator: &testOrchestrator{}})
	if tools := raw.Config.Tools; len(tools) != 2 || tools[0].Name != callorch.RunTask || tools[1].Name != testVoiceTool {
		t.Fatalf("模型收到工具 %v", tools)
	}
	raw.Emit(realtime.Event{Kind: realtime.ToolCall, ResponseID: "reply", CallID: "tool", Name: testVoiceTool, Arguments: `{}`})
	started := waitVoiceEvent(t, events, func(e *v1.CallEvent) bool { return e.GetTask().GetStatus() == "started" })
	history, err := eventlog.ReadAll(t.Context(), core.Stores.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var cause string
	for _, e := range history {
		if fact := e.GetStreamToolRequested(); fact.GetToolName() == testVoiceTool {
			if fact.GetProvenance() != v1.Provenance_PROVENANCE_MODEL_RELAY {
				t.Fatalf("工具事实来源 %v", fact.GetProvenance())
			}
			cause = e.GetId()
		}
		if run := e.GetRunRequested(); cause != "" && run.GetRunId() == started.GetTask().GetRunId() &&
			model.Text(run.GetInput()) == "通话测试标记" && e.GetEnvelope().GetCausalEventId() == cause {
			return
		}
	}
	t.Fatal("未找到第二个工具的事实与因果输入")
}

func waitVoiceEvent(t *testing.T, events <-chan *v1.CallEvent, matches func(*v1.CallEvent) bool) *v1.CallEvent {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case e := <-events:
			if matches(e) {
				return e
			}
		case <-deadline.C:
			t.Fatal("等待通话事件超时")
		}
	}
}

type captureCallView struct {
	callorch.Orchestrator
	view callapi.CallView
}

func (o *captureCallView) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	o.view = view
	return o.Orchestrator.Prepare(view)
}

func TestCallHistoryUsesMinimalProjection(t *testing.T) {
	o := &captureCallView{}
	core, provider, sid := voiceCallCore(t, app.Options{CallOrchestrator: o})
	ctx := t.Context()
	run, err := core.Service.Submit(ctx, sid, model.TextBlocks(" 用户输入 "))
	if err != nil {
		t.Fatal(err)
	}
	st, err := core.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	envelope := &v1.EventEnvelope{BusinessLine: "voice", EndUser: "user"}
	assistant := &v1.AssistantMessage{RunId: run.RunID, Attempt: 1,
		Content:   append(append(model.TextBlocks("助手"), model.TextBlocks("回复")...), &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: &v1.Media{}}}),
		ToolCalls: []*v1.ToolCall{{CallId: "device", Capability: "read_file", ArgumentsJson: `{"path":"private"}`}},
		LoopState: []byte("private"), LoopStateVersion: "private", Reasoning: "private"}
	// 旧证据可能携带受控引用。新证据用于核对播放下界和已确认句段。
	legacy := &v1.StreamEvidenceRecorded{StreamId: "old", TerminalId: "phone", ConfirmedContentRef: "artifact://private"}
	played := &v1.StreamEvidenceRecorded{StreamId: "old", TerminalId: "phone", Generation: 1, EvidenceVersion: 1,
		PlaybackCapability: v1.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED, EndReason: "interrupted",
		PlayedThrough: proto.Uint64(24000), SampleRateHz: 24000}
	withSegment := proto.CloneOf(played)
	withSegment.Generation = 2
	withSegment.HasReliableAlignment = true
	withSegment.ConfirmedSegments = []*v1.ConfirmedStreamSegment{{StartSample: 0, EndSample: 24000, ContentRef: "artifact://private"}}
	if err := core.Store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: run.RunID, Attempt: 1}}},
		&v1.Event{Envelope: envelope, Payload: &v1.Event_AssistantMessage{AssistantMessage: assistant}},
		&v1.Event{Envelope: envelope, Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: legacy}},
		&v1.Event{Envelope: envelope, Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: played}},
		&v1.Event{Envelope: envelope, Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: withSegment}},
	); err != nil {
		t.Fatal(err)
	}
	want := callhistory.RecentTurns(st.History, st.Compaction)
	startVoiceCall(t, core, sid)
	if got := provider.Sessions()[0].Config.History; !reflect.DeepEqual(got, want) {
		t.Fatalf("实时模型初始历史 = %v，预期 %v", got, want)
	}
	for _, e := range o.view.History {
		if e.GetEnvelope() != nil {
			t.Errorf("编排视图含 %T 的信封", e.GetPayload())
		}
		if m := e.GetAssistantMessage(); m != nil &&
			(len(m.GetLoopState()) != 0 || m.GetLoopStateVersion() != "" || len(m.GetToolCalls()) != 0 ||
				m.GetReasoning() != "" || len(m.GetContent()) != 1 || m.GetContent()[0].GetMedia() != nil) {
			t.Error("初始历史暴露了助手正文以外的字段")
		}
		if f := e.GetStreamEvidenceRecorded(); f != nil {
			if f.GetConfirmedContentRef() != "" || f.GetTerminalId() != "" {
				t.Error("初始历史暴露了证据引用或终端 ID")
			}
			for _, segment := range f.GetConfirmedSegments() {
				if segment.GetContentRef() != "" {
					t.Error("初始历史暴露了确认句段的引用")
				}
			}
		}
	}
}

type quotaReadCounter struct {
	usage.Store
	calls atomic.Int32
}

func (q *quotaReadCounter) Spent(ctx context.Context, bl, eu string, from, to time.Time) (int64, error) {
	q.calls.Add(1)
	return q.Store.Spent(ctx, bl, eu, from, to)
}

func TestCallStartChecksQuotaOnce(t *testing.T) {
	uses := &quotaReadCounter{Store: usage.NewMem()}
	core, _, sid := voiceCallCore(t, app.Options{
		Quotas: &usage.Quotas{Store: uses, Limits: map[string]usage.Limits{"voice": {Monthly: 1}}},
	})
	before := uses.calls.Load()
	startVoiceCall(t, core, sid)
	if got := uses.calls.Load() - before; got != 1 {
		t.Fatalf("打开通话检查了 %d 次配额，预期 1 次", got)
	}
}

func TestCallEndsWhenRealtimeExceedsQuota(t *testing.T) {
	uses := usage.NewMem()
	core, raw, sid, events := newVoiceCall(t, app.Options{
		Quotas: &usage.Quotas{Store: uses, Limits: map[string]usage.Limits{"voice": {Monthly: 0.000002}}},
		Meter:  &usage.Meter{Store: uses, Prices: &usage.PriceList{Models: map[string]usage.Price{"fake/voice": {Output: 1}}}},
	})
	raw.Emit(realtime.Event{Kind: realtime.UsageReport, Usage: realtime.Usage{OutputText: 2}})
	ended := waitVoiceEvent(t, events, func(e *v1.CallEvent) bool { return e.GetEnded() != nil })
	if got := ended.GetEnded().GetReason(); got != service.CallEndQuota {
		t.Fatalf("通话结束原因 = %q，预期 %q", got, service.CallEndQuota)
	}
	history, err := eventlog.ReadAll(t.Context(), core.Stores.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := history[len(history)-1].GetCallEnded().GetReason(); got != service.CallEndQuota {
		t.Fatalf("持久化的通话结束原因 = %q，预期 %q", got, service.CallEndQuota)
	}
}
