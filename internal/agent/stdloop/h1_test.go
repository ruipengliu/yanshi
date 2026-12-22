package stdloop_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/model"
	"yanshi/internal/model/openaicompat"
	"yanshi/internal/modelgw"
	"yanshi/internal/outbox"
	"yanshi/internal/runtime"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/session"
	"yanshi/internal/usage"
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
	messages, err := runtime.Transcript(st, 64)
	if err != nil {
		t.Fatal(err)
	}
	want := &model.Request{Model: "test/model", System: "AgentDef 指令", Tools: tools, Messages: messages}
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

type countedDeletions struct {
	*lifecycle.MemDeletions
	reads atomic.Int64
}

func (d *countedDeletions) Get(ctx context.Context, sid string) (*lifecycle.Tombstone, error) {
	d.reads.Add(1)
	return d.MemDeletions.Get(ctx, sid)
}

func (d *countedDeletions) GetEndUser(ctx context.Context, bl, eu string) (*lifecycle.EndUserTombstone, error) {
	d.reads.Add(1)
	return d.MemDeletions.GetEndUser(ctx, bl, eu)
}

type directLoop struct{ runtime.ModelLoop }

type checkingDecider struct {
	stdloop.Loop
	t        *testing.T
	provider model.Provider
	prepared bool
}

func (d *checkingDecider) PrepareExecution(ctx context.Context, step decisionstep.Step) (decisionstep.Plan, error) {
	d.prepared = true
	return d.Loop.PrepareExecution(ctx, step)
}

func (d *checkingDecider) DecideExecution(ctx context.Context, step decisionstep.Step, plan decisionstep.Plan, onDelta func(model.Delta)) (*decisionstep.Result, error) {
	d.t.Helper()
	if step.Request.GetExecEpoch() == 0 || step.Model == nil {
		d.t.Fatal("缺少 L0 当步句柄")
	}
	d.provider = step.Model
	epoch, allowed := step.Request.ExecEpoch, step.Request.AllowedModels
	step.Request.ExecEpoch = epoch + 1
	step.Request.AllowedModels = []string{"test/unauthorized"}
	forged := *plan.Request
	forged.Model = step.Request.AllowedModels[0]
	if _, err := step.Model.Generate(ctx, &forged, nil); !errors.Is(err, modelgw.ErrDenied) {
		d.t.Fatalf("伪造代次和模型白名单返回 %v", err)
	}
	step.Request.ExecEpoch, step.Request.AllowedModels = epoch, allowed
	result, err := d.Loop.DecideExecution(ctx, step, plan, onDelta)
	if err == nil {
		if _, err := step.Model.Generate(ctx, plan.Request, nil); !errors.Is(err, modelgw.ErrDenied) {
			d.t.Fatalf("重复使用单次句柄返回 %v", err)
		}
	}
	return result, err
}

type failingCandidate struct {
	stdloop.Loop
}

func (failingCandidate) DecideExecution(context.Context, decisionstep.Step, decisionstep.Plan, func(model.Delta)) (*decisionstep.Result, error) {
	return nil, errors.New("candidate decision unavailable")
}

func TestH1WorkerModelRequestAndStoreOperations(t *testing.T) {
	type measurement struct {
		reads, commits int
	}
	run := func(t *testing.T, useStandard bool, binding string) ([]byte, []measurement) {
		t.Helper()
		ctx := t.Context()
		clk := clock.NewFake(time.Unix(1700000000, 0))
		seq := ids.Sequential("h1")
		sid, err := seq.Session("user")
		if err != nil {
			t.Fatal(err)
		}
		log := &countedLog{Log: memlog.New()}
		deletions := &countedDeletions{MemDeletions: lifecycle.NewMemDeletions()}
		store := &session.Store{Clock: clk, IDs: seq, Log: log, Deletions: deletions}
		queue := memqueue.New(clk)
		a := &agentdef.Def{Name: "h1", Version: "v1", Model: "test/model", Instructions: "系统指令"}
		agents, err := agentdef.NewRegistry(a)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Commit(ctx, &session.State{SessionID: sid},
			&v1.Event{Envelope: &v1.EventEnvelope{BizVersion: binding}, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user", Agent: a.Ref()}}},
			&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "run", Input: model.TextBlocks("待处理")}}},
		); err != nil {
			t.Fatal(err)
		}
		if err := queue.Enqueue(ctx, sid, workqueue.Class{}); err != nil {
			t.Fatal(err)
		}
		requests := make(chan []byte, 4)
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil || r.URL.Path != "/chat/completions" {
				t.Errorf("上游请求 %s: %v", r.URL.Path, err)
			}
			requests <- body
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"答\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3}}\n\ndata: [DONE]\n\n")
		}))
		defer upstream.Close()
		provider := model.NewGateway()
		provider.Register("test", &openaicompat.Provider{BaseURL: upstream.URL, Client: upstream.Client()})
		uses := usage.NewMem()
		meter := &usage.Meter{Store: uses, Prices: &usage.PriceList{}, Deletions: deletions}
		gw := &modelgw.Gateway{Model: provider, Clock: clk, Deletions: deletions, Meter: meter}
		cfg := runtime.Config{ID: "h1", Store: store, Queue: queue, Agents: agents, ModelGateway: gw, Meter: meter,
			Catalog: &capability.Catalog{Local: capability.NewRegistry()}}
		decider := &checkingDecider{t: t}
		if useStandard {
			cfg.ExecutionDecider = decider
			if binding == runtime.EntryALegacy {
				cfg.ExecutionDecider = failingCandidate{}
			}
		} else {
			cfg.Loop = directLoop{runtime.ModelLoop{Model: provider}}
		}
		w := runtime.New(cfg)
		var steps []measurement
		for len(requests) == 0 && len(steps) < 8 {
			before := measurement{log.reads, log.commits}
			if _, err := w.Step(ctx); err != nil {
				t.Fatal(err)
			}
			steps = append(steps, measurement{log.reads - before.reads, log.commits - before.commits})
		}
		if len(requests) != 1 {
			t.Fatalf("unexpected model calls: %d", len(requests))
		}
		if useStandard && binding != runtime.EntryALegacy {
			if !decider.prepared {
				t.Fatal("worker did not use the bound request builder")
			}
			if _, err := decider.provider.Generate(context.WithoutCancel(ctx), &model.Request{Model: a.Model}, nil); !errors.Is(err, modelgw.ErrExpired) {
				t.Fatalf("跨步复用句柄返回 %v", err)
			}
		}
		rows, err := uses.Report(ctx, usage.Query{BusinessLine: "biz", GroupBy: usage.ByModel, From: clk.Now().Add(-time.Hour), To: clk.Now().Add(time.Hour)})
		if err != nil || len(rows) != 1 || rows[0].Calls != 1 || rows[0].InputTokens != 3 {
			t.Fatalf("模型调用用量 %v，错误 %v", rows, err)
		}
		if got := deletions.reads.Load(); got != 2 {
			t.Fatalf("墓碑查询 %d 次，预期仅有计量写后查 Session 和 EndUser 各一次", got)
		}
		st, err := store.Load(ctx, sid)
		if err != nil || st.Run("run") == nil || st.Run("run").Status != session.RunCompleted {
			t.Fatalf("run did not complete: %v", err)
		}
		return <-requests, steps
	}
	old, oldSteps := run(t, false, "")
	current, currentSteps := run(t, true, runtime.EntryAStandard)
	t.Run("LegacyCompletesWithFailingCandidate", func(t *testing.T) {
		boundOld, boundOldSteps := run(t, true, runtime.EntryALegacy)
		if !bytes.Equal(old, boundOld) || !slices.Equal(oldSteps, boundOldSteps) {
			t.Fatal("legacy binding changed the request or store operations")
		}
	})
	if !bytes.Equal(old, current) || !slices.Equal(oldSteps, currentSteps) || oldSteps[len(oldSteps)-1].commits == 0 {
		t.Fatalf("model request or store operations changed: old=%v current=%v", oldSteps, currentSteps)
	}
	// 两条路径都只向提供商发送了一次 HTTP 请求。
}

func h1JSON(t *testing.T, req *model.Request) []byte {
	t.Helper()
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
