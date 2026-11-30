package stdloop_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/l1/stdloop"
	"yanshi/internal/model"
	"yanshi/internal/outbox"
	"yanshi/internal/runtime"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
	"yanshi/internal/workqueue/memqueue"
)

func TestH1ContextMatchesLegacyTranscript(t *testing.T) {
	runID := "active"
	recall := []*v1.RecalledMemory{{BusinessLine: "shared", Id: "memory", Content: "召回事实", RecordedOn: "2026-08-01"}}
	call := func(id string) *v1.ToolCall {
		return &v1.ToolCall{CallId: id, Capability: "lookup", ArgumentsJson: "{}"}
	}
	result := func(id string) *v1.Event {
		return &v1.Event{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{CallId: id, Content: model.TextBlocks(id)}}}
	}
	facts := []*v1.Event{
		{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: runID, Input: model.TextBlocks("原始输入")}}},
		{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{Content: model.TextBlocks("查询"), ToolCalls: []*v1.ToolCall{call("one"), call("two")}}}},
		result("two"),
		{Payload: &v1.Event_Steered{Steered: &v1.Steered{RunId: runID, Input: model.TextBlocks("插话")}}},
		result("one"),
	}
	for i := range facts {
		facts[i].Seq = uint64(i + 2)
	}
	compaction := &v1.ContextCompacted{ThroughSeq: 1, Summary: model.TextBlocks("此前会话")}
	st := &session.State{
		Seq: 6, Created: &v1.SessionCreated{BusinessLine: "own"}, History: facts, Compaction: compaction,
		Runs: []*session.Run{{ID: runID, Status: session.RunRunning, Recall: recall}},
	}
	tools := []model.ToolSpec{{Name: "a", Description: "A", InputSchema: []byte("{}")}, {Name: "z", Description: "Z", InputSchema: []byte("{}")}}
	req := &v1.DecideRequest{ExecId: runID, ExecEpoch: 1, FactsThrough: st.Seq, NewFacts: st.History, AllowedModels: []string{"test/model"}}
	for _, tool := range slices.Backward(tools) {
		req.Capabilities = append(req.Capabilities, &v1.CapabilitySummary{
			CapabilityId: tool.Name, Description: tool.Description, ParamsSchemaJson: tool.InputSchema,
		})
	}
	want := &model.Request{Model: "test/model", System: "AgentDef 指令", Tools: tools, Messages: runtime.Transcript(st, 64)}
	for i := range 8 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			step := decisionstep.Step{Request: req, RunID: runID, BusinessLine: "own", Recall: recall, Compaction: compaction,
				Instructions: want.System, Context: agentdef.Context{Window: 8192, CompactAt: 0.75, MaxToolResult: 64}}
			got, err := (stdloop.Loop{}).PrepareExecution(t.Context(), step)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(h1JSON(t, want), h1JSON(t, got.Request)) {
				t.Fatalf("model prefix changed\nwant %s\ngot %s", h1JSON(t, want), h1JSON(t, got.Request))
			}
		})
	}
}

type countedLog struct {
	eventlog.Log
	reads, commits int
}

func (l *countedLog) Wait(ctx context.Context, _ string, _ uint64) (uint64, error) {
	// 对照中的执行没有接管或中断，避免把观察协程的非确定性调度计作决策的读取。
	<-ctx.Done()
	return 0, ctx.Err()
}

func (l *countedLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	l.reads++
	return l.Log.Read(ctx, sid, after, limit)
}

func (l *countedLog) Append(ctx context.Context, sid string, seq uint64, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	l.commits++
	return l.Log.Append(ctx, sid, seq, envelopes, events...)
}

type localModel struct {
	requests [][]byte
}

func (m *localModel) Generate(_ context.Context, req *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	m.requests = append(m.requests, data)
	if onDelta != nil {
		onDelta(model.Delta{Text: "答"})
	}
	return &model.Response{Content: model.TextBlocks("答")}, nil
}

func TestH1WorkerModelRequestAndStoreOperations(t *testing.T) {
	type measurement struct {
		reads, commits int
	}
	run := func(useStandard bool) ([][]byte, []measurement) {
		t.Helper()
		ctx := t.Context()
		clk := clock.NewFake(time.Unix(1700000000, 0))
		seq := ids.Sequential("h1")
		sid, err := seq.Session("user")
		if err != nil {
			t.Fatal(err)
		}
		log := &countedLog{Log: memlog.New()}
		store := &session.Store{Clock: clk, IDs: seq, Log: log}
		queue := memqueue.New(clk)
		a := &agentdef.Def{Name: "h1", Version: "v1", Model: "test/model", Instructions: "系统指令"}
		agents, err := agentdef.NewRegistry(a)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Commit(ctx, &session.State{SessionID: sid},
			&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user", Agent: a.Ref()}}},
			&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "run", Input: model.TextBlocks("待处理")}}},
		); err != nil {
			t.Fatal(err)
		}
		if err := queue.Enqueue(ctx, sid, workqueue.Class{}); err != nil {
			t.Fatal(err)
		}
		provider := &localModel{}
		cfg := runtime.Config{ID: "h1", Store: store, Queue: queue, Agents: agents, Model: provider,
			Catalog: &capability.Catalog{Local: capability.NewRegistry()}}
		if useStandard {
			cfg.ExecutionDecider = stdloop.Loop{Model: provider}
		} else {
			cfg.Loop = runtime.ModelLoop{Model: provider}
		}
		w := runtime.New(cfg)
		var steps []measurement
		for len(provider.requests) == 0 && len(steps) < 8 {
			before := measurement{log.reads, log.commits}
			if _, err := w.Step(ctx); err != nil {
				t.Fatal(err)
			}
			steps = append(steps, measurement{log.reads - before.reads, log.commits - before.commits})
		}
		if len(provider.requests) != 1 {
			t.Fatalf("unexpected model calls: %d", len(provider.requests))
		}
		return provider.requests, steps
	}
	old, oldSteps := run(false)
	current, currentSteps := run(true)
	if !bytes.Equal(old[0], current[0]) || !slices.Equal(oldSteps, currentSteps) || oldSteps[len(oldSteps)-1].commits == 0 {
		t.Fatalf("model request or store operations changed: old=%v current=%v", oldSteps, currentSteps)
	}
	// 两条路径都直接调用同一个进程内模型替身，一步只到达模型一次，无 HTTP 往返。
}

func h1JSON(t *testing.T, req *model.Request) []byte {
	t.Helper()
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
