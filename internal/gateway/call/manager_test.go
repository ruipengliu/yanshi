package call_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/gateway/call/calltask"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/realtime/fake"
)

const defaultTestVoiceTool = "run_task"

type voiceCallEnv struct {
	Kernel       *wiring.Kernel
	Calls        *call.Manager
	Stores       wiring.Stores
	Service      *service.Service
	Store        *session.Store
	ModelGateway *modelgw.Gateway
}

type stubVoiceOrchestrator struct {
	modelName string
}

func (o stubVoiceOrchestrator) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	m := o.modelName
	if m == "" {
		m = "fake/voice"
	}
	var history []realtime.Turn
	for _, e := range view.History {
		switch p := e.GetPayload().(type) {
		case *v2.Event_InputAccepted:
			history = append(history, realtime.Turn{Role: "user", Text: model.Text(p.InputAccepted.GetInput())})
		case *v2.Event_OutputDelivered:
			history = append(history, realtime.Turn{Role: "assistant", Text: p.OutputDelivered.GetSpeechText()})
		case *v2.Event_CallTranscript:
			history = append(history, realtime.Turn{Role: p.CallTranscript.GetRole(), Text: p.CallTranscript.GetText()})
		}
	}
	return callapi.MediaPlan{
		Model: m,
		Config: realtime.Config{
			Tools:   []realtime.Tool{{Name: defaultTestVoiceTool, ParametersJSON: `{"type":"object"}`}},
			History: history,
		},
	}, nil
}

func (o stubVoiceOrchestrator) OnCallFact(req *v2.StreamToolRequested) callapi.ToolAction {
	if req.GetToolName() != defaultTestVoiceTool {
		return callapi.ToolAction{InvalidReply: "unknown tool"}
	}
	var args struct {
		Task string `json:"task"`
	}
	if err := json.Unmarshal(req.GetParams(), &args); err != nil || args.Task == "" {
		return callapi.ToolAction{InvalidReply: "missing task"}
	}
	return callapi.ToolAction{Input: args.Task}
}

func (o stubVoiceOrchestrator) Attach(_ context.Context, _ callapi.ExecSeed, media callapi.Media) callapi.Observer {
	return stubVoiceObserver{media: media}
}

func (o stubVoiceOrchestrator) Replies() callapi.ToolReplies {
	return callapi.ToolReplies{
		Unavailable:       "unavailable",
		InvalidParams:     "invalid",
		TranscriptBlocked: "blocked",
	}
}

type stubVoiceObserver struct{ media callapi.Media }

func (o stubVoiceObserver) OnEvent(*v2.Event) {}
func (o stubVoiceObserver) OnTaskAccepted(toolCallID string, task callapi.TaskAccepted) {
	if task.ExecID != "" {
		o.media.TaskStatus(task.ExecID, "started")
	}
	o.media.ToolResult(toolCallID, "started")
}
func (o stubVoiceObserver) OnTurnIdle() {}

func newVoiceCall(t *testing.T, orch callapi.Orchestrator, limits wiring.LimitOptions) (*voiceCallEnv, *fake.Session, string, <-chan *v2.CallEvent) {
	t.Helper()
	env, provider, sid := voiceCallCore(t, orch, limits)
	events := startVoiceCall(t, env, sid)
	return env, provider.Sessions()[0], sid, events
}

func newVoiceKernel(stores wiring.Stores, opts wiring.Options, orch callapi.ToolPolicy) *wiring.Kernel {
	var k *wiring.Kernel
	opts.RecoverCallTools = func(ctx context.Context, st *session.State, streamID string) (bool, error) {
		return calltask.Recover(ctx, k.Service, st, streamID, orch)
	}
	k = wiring.New(stores, opts)
	return k
}

func voiceCallCore(t *testing.T, orch callapi.Orchestrator, limits wiring.LimitOptions) (*voiceCallEnv, *fake.Provider, string) {
	t.Helper()
	clk := clock.Real{}
	if orch == nil {
		orch = stubVoiceOrchestrator{}
	}
	// 另一条业务线的同名目标排序在前，不能用它的模型清单授权当前通话。
	targets, err := target.NewRegistry(
		&target.Target{
			BusinessLine: "other", ID: "voice", Version: "1",
			AllowedRealtimeModels: []string{"fake/other"},
		},
		&target.Target{
			BusinessLine: "voice", ID: "voice", Version: "1", Default: true,
			Decider:               target.DeciderEndpoint{URL: "https://decider.example"},
			AllowedRealtimeModels: []string{"fake/voice"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	provider := &fake.Provider{}
	rt := realtime.NewGateway()
	rt.Register("fake", provider)
	stores := wiring.Memory(clk)
	k := newVoiceKernel(stores, wiring.Options{
		Clock:         clk,
		Targets:       targets,
		Models:        wiring.ModelOptions{Realtime: rt},
		Limits:        limits,
		Observability: wiring.ObservabilityOptions{Live: live.NewMemBus()},
	}, orch)
	mgr := &call.Manager{
		Service:               k.Service,
		Gateway:               k.ModelGateway,
		Orchestrator:          orch,
		AllowedRealtimeModels: k.AllowedRealtimeModels,
		Feed:                  k.FeedSource(),
		EvidenceWindow:        5 * time.Millisecond,
	}
	env := &voiceCallEnv{
		Kernel:       k,
		Calls:        mgr,
		Stores:       stores,
		Service:      k.Service,
		Store:        k.Store,
		ModelGateway: k.ModelGateway,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sid, err := k.Service.Create(ctx, service.CreateRequest{BusinessLine: "voice", EndUser: "user", TargetID: "voice"})
	if err != nil {
		t.Fatal(err)
	}
	return env, provider, sid
}

func startVoiceCall(t *testing.T, env *voiceCallEnv, sid string) <-chan *v2.CallEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	events := make(chan *v2.CallEvent, 16)
	voice, err := env.Calls.Start(ctx, call.StartRequest{SessionID: sid, CallID: "fixture", DeviceID: "phone"},
		func(e *v2.CallEvent) error { events <- e; return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { voice.End(service.CallEndHangup); <-voice.Done() })
	return events
}

func TestCallMetersEachRealtimeReportOnce(t *testing.T) {
	uses := usage.NewMem()
	_, raw, _, events := newVoiceCall(t, nil, wiring.LimitOptions{Meter: &usage.Meter{Store: uses, Prices: &usage.PriceList{}}})
	raw.Emit(
		realtime.Event{Kind: realtime.UsageReport, Usage: realtime.Usage{InputAudio: 5, OutputText: 3}},
		realtime.Event{Kind: realtime.UsageReport, Usage: realtime.Usage{InputAudio: 7, OutputText: 1}},
		realtime.Event{Kind: realtime.UserTranscript, Text: "已收到用量"},
	)
	waitVoiceEvent(t, events, func(e *v2.CallEvent) bool { return e.GetText().GetText() == "已收到用量" })
	now := time.Now()
	rows, err := uses.Report(t.Context(), usage.Query{BusinessLine: "voice", GroupBy: usage.ByModel,
		From: now.Add(-time.Hour), To: now.Add(time.Hour)})
	if err != nil || len(rows) != 1 || rows[0].Calls != 2 || rows[0].InputTokens != 12 || rows[0].OutputTokens != 4 {
		t.Fatalf("实时用量 %v，错误 %v", rows, err)
	}
}

type testOrchestrator struct{ stubVoiceOrchestrator }

const testVoiceTool = "record_marker"

func (o testOrchestrator) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	plan, err := o.stubVoiceOrchestrator.Prepare(view)
	if err != nil {
		return plan, err
	}
	plan.Config.Tools = append(plan.Config.Tools, realtime.Tool{Name: testVoiceTool, ParametersJSON: `{"type":"object"}`})
	return plan, nil
}

func (o testOrchestrator) OnCallFact(fact *v2.StreamToolRequested) callapi.ToolAction {
	if fact.GetToolName() == testVoiceTool {
		return callapi.ToolAction{Input: "通话测试标记"}
	}
	return o.stubVoiceOrchestrator.OnCallFact(fact)
}

func TestCallRejectsRealtimeModelOutsidePinnedBounds(t *testing.T) {
	env, provider, sid := voiceCallCore(t, stubVoiceOrchestrator{modelName: "fake/other"}, wiring.LimitOptions{})
	voice, err := env.Calls.Start(t.Context(), call.StartRequest{SessionID: sid, CallID: "fixture", DeviceID: "phone"},
		func(*v2.CallEvent) error { return nil })
	if voice != nil || !errors.Is(err, call.ErrNotSupported) || len(provider.Sessions()) != 0 {
		t.Fatalf("越权模型打开了通话：%v，错误 %v", voice, err)
	}
}

func TestCallUsesAdditionalOrchestratorTool(t *testing.T) {
	env, raw, sid, events := newVoiceCall(t, testOrchestrator{}, wiring.LimitOptions{})
	if tools := raw.Config.Tools; len(tools) != 2 || tools[0].Name != defaultTestVoiceTool || tools[1].Name != testVoiceTool {
		t.Fatalf("模型收到工具 %v", tools)
	}
	raw.Emit(realtime.Event{Kind: realtime.ToolCall, ResponseID: "reply", CallID: "tool", Name: testVoiceTool, Arguments: `{}`})
	started := waitVoiceEvent(t, events, func(e *v2.CallEvent) bool { return e.GetTask().GetStatus() == "started" })
	history, err := eventlog.ReadAll(t.Context(), env.Stores.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var cause string
	for _, e := range history {
		if fact := e.GetStreamToolRequested(); fact.GetToolName() == testVoiceTool {
			if fact.GetProvenance() != v2.Provenance_PROVENANCE_MODEL_RELAY {
				t.Fatalf("工具事实来源 %v", fact.GetProvenance())
			}
			cause = e.GetId()
		}
		if in := e.GetInputAccepted(); cause != "" && in.GetExecId() == started.GetTask().GetExecId() &&
			model.Text(in.GetInput()) == "通话测试标记" && e.GetEnvelope().GetCausalEventId() == cause {
			return
		}
	}
	t.Fatal("未找到第二个工具的事实与因果输入")
}

func waitVoiceEvent(t *testing.T, events <-chan *v2.CallEvent, matches func(*v2.CallEvent) bool) *v2.CallEvent {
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
	stubVoiceOrchestrator
	view callapi.CallView
}

func (o *captureCallView) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	o.view = view
	return o.stubVoiceOrchestrator.Prepare(view)
}

func TestCallHistoryUsesMinimalProjection(t *testing.T) {
	o := &captureCallView{}
	env, provider, sid := voiceCallCore(t, o, wiring.LimitOptions{})
	ctx := t.Context()
	exec, err := env.Service.Submit(ctx, sid, model.TextBlocks(" 用户输入 "))
	if err != nil {
		t.Fatal(err)
	}
	st, err := env.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	envelope := &v2.EventEnvelope{BusinessLine: "voice", EndUser: "user"}
	delivered := &v2.OutputDelivered{
		ExecId: exec.ExecID, ProposalId: "prop_1", EffectId: "eff_1",
		SpeechText: "助手回复", ParamsJson: []byte(`{"private":true}`),
	}
	// 旧证据可能携带受控引用。新证据用于核对播放下界和已确认句段。
	legacy := &v2.StreamEvidenceRecorded{StreamId: "old", TerminalId: "phone"}
	played := &v2.StreamEvidenceRecorded{StreamId: "old", TerminalId: "phone", Generation: 1, EvidenceVersion: 1,
		PlaybackCapability: v2.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED, EndReason: "interrupted",
		PlayedThrough: proto.Uint64(24000), SampleRateHz: 24000}
	withSegment := proto.CloneOf(played)
	withSegment.Generation = 2
	withSegment.HasReliableAlignment = true
	withSegment.ConfirmedSegments = []*v2.ConfirmedStreamSegment{{StartSample: 0, EndSample: 24000, ContentRef: "artifact://private"}}
	if err := env.Store.Commit(ctx, st,
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: exec.ExecID, BizVersion: "1", ExecEpoch: 1}}},
		&v2.Event{Envelope: envelope, Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: "eff_1", AdapterId: "output", CapabilityVersion: "1"}}},
		&v2.Event{Envelope: envelope, Payload: &v2.Event_OutputDelivered{OutputDelivered: delivered}},
		&v2.Event{Envelope: envelope, Payload: &v2.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: legacy}},
		&v2.Event{Envelope: envelope, Payload: &v2.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: played}},
		&v2.Event{Envelope: envelope, Payload: &v2.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: withSegment}},
	); err != nil {
		t.Fatal(err)
	}
	startVoiceCall(t, env, sid)
	if got := provider.Sessions()[0].Config.History; len(got) != 2 || got[0].Role != "user" || got[1].Role != "assistant" || got[1].Text != "助手回复" {
		t.Fatalf("实时模型初始历史 = %v", got)
	}
	for _, e := range o.view.History {
		if e.GetEnvelope() != nil {
			t.Errorf("编排视图含 %T 的信封", e.GetPayload())
		}
		if out := e.GetOutputDelivered(); out != nil && (len(out.GetParamsJson()) != 0 || out.GetSpeechText() != "助手回复") {
			t.Errorf("初始历史暴露了输出载荷以外的字段: %v", out)
		}
		if f := e.GetStreamEvidenceRecorded(); f != nil {
			if f.GetTerminalId() != "" {
				t.Error("初始历史暴露了终端 ID")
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
	env, _, sid := voiceCallCore(t, nil, wiring.LimitOptions{
		Quotas: &usage.Quotas{Store: uses, Limits: map[string]usage.Limits{"voice": {Monthly: 1}}},
	})
	before := uses.calls.Load()
	startVoiceCall(t, env, sid)
	if got := uses.calls.Load() - before; got != 1 {
		t.Fatalf("打开通话检查了 %d 次配额，预期 1 次", got)
	}
}

func TestCallEndsWhenRealtimeExceedsQuota(t *testing.T) {
	uses := usage.NewMem()
	env, raw, sid, events := newVoiceCall(t, nil, wiring.LimitOptions{
		Quotas: &usage.Quotas{Store: uses, Limits: map[string]usage.Limits{"voice": {Monthly: 0.000002}}},
		Meter:  &usage.Meter{Store: uses, Prices: &usage.PriceList{Models: map[string]usage.Price{"fake/voice": {Output: 1}}}},
	})
	raw.Emit(realtime.Event{Kind: realtime.UsageReport, Usage: realtime.Usage{OutputText: 2}})
	ended := waitVoiceEvent(t, events, func(e *v2.CallEvent) bool { return e.GetEnded() != nil })
	if got := ended.GetEnded().GetReason(); got != service.CallEndQuota {
		t.Fatalf("通话结束原因 = %q，预期 %q", got, service.CallEndQuota)
	}
	history, err := eventlog.ReadAll(t.Context(), env.Stores.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := history[len(history)-1].GetCallEnded().GetReason(); got != service.CallEndQuota {
		t.Fatalf("持久化的通话结束原因 = %q，预期 %q", got, service.CallEndQuota)
	}
}

// newDoneDeciderServer 启动仅完成当前执行的最小 v2 决策服务，供崩溃恢复与实时通话测试使用。
func newDoneDeciderServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("/negotiate", decider.StandardProfile(decider.TierL0Mediated).HTTPHandler())
	mux.HandleFunc("/decide", func(w http.ResponseWriter, r *http.Request) {
		var req v2.DecideRequest
		buf := make([]byte, 0, 2048)
		tmp := make([]byte, 512)
		for {
			n, err := r.Body.Read(tmp)
			buf = append(buf, tmp[:n]...)
			if err != nil {
				break
			}
		}
		if err := protojson.Unmarshal(buf, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		prop := &v2.Proposal{
			ProposalId:       "prop_done",
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}
		out, err := protojson.Marshal(prop)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}
