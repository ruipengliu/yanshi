package runtime

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
	"yanshi/internal/workqueue/memqueue"
)

func TestWorkerGenerationAfterRetryToolAndCompaction(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	q := memqueue.New(clk)
	store := &session.Store{Log: memlog.New(), IDs: ids.Sequential("id"), Clock: clk}
	def := &agentdef.Def{Name: "agent", Version: "1", Model: "fake/model", Capabilities: []string{"note"}}
	agents, err := agentdef.NewRegistry(def)
	if err != nil {
		t.Fatal(err)
	}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Agent: &v1.AgentRef{Name: "agent", Version: "1"}}}},
		&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "run", Input: model.TextBlocks("请求")}}},
	); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	var calls int
	transient := errors.New("暂时失败")
	provider := summaryProvider(func(_ context.Context, req *model.Request, delta func(model.Delta)) (*model.Response, error) {
		if IsSummaryRequest(req) {
			if len(req.Tools) != 0 {
				return &model.Response{}, nil
			}
			return &model.Response{Content: model.TextBlocks("摘要")}, nil
		}
		calls++
		delta(model.Delta{Text: "一"})
		delta(model.Delta{Text: "二"})
		switch calls {
		case 1:
			return nil, transient
		case 2:
			return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "note", ArgumentsJson: "{}"}}}, nil
		default:
			return &model.Response{Content: model.TextBlocks("完成")}, nil
		}
	})
	bus := live.NewMemBus()
	deltas, stop := bus.Subscribe(st.SessionID)
	defer stop()
	w := New(Config{ID: "worker", Store: store, Queue: q, Agents: agents, Model: provider, Loop: ModelLoop{Model: provider},
		Catalog: &capability.Catalog{Local: capability.NewRegistry(namedCap("note"))}, Live: bus})
	var seen []uint64
	step := func() {
		t.Helper()
		if _, err := w.Step(ctx); err != nil && !errors.Is(err, transient) {
			t.Fatal(err)
		}
		for len(deltas) > 0 {
			d := <-deltas
			if d.StreamID != "run" || d.Attempt != 1 || d.Generation>>32 != 1 {
				t.Fatalf("增量标识 = %+v", d)
			}
			if d.Text == "一" {
				if d.ChunkSeq != 1 {
					t.Fatalf("首片 = %+v", d)
				}
				seen = append(seen, d.Generation)
			}
			if d.Text == "二" && d.ChunkSeq != 2 {
				t.Fatalf("次片 = %+v", d)
			}
		}
	}
	for i := 0; i < 8 && calls < 2; i++ {
		step()
	}
	if calls != 2 {
		t.Fatalf("工具轮未开始，调用 %d 次", calls)
	}
	// 压缩必须等工具调用结清，且在下一次模型 Step 开始前完成。
	for i := 0; i < 8 && w.st.Active().PendingCall() != nil; i++ {
		step()
	}
	r := w.st.Active()
	if r.PendingCall() != nil {
		t.Fatal("工具调用未结清")
	}
	// 压缩的前缀与纯文本回退各消耗一个序号，下一轮不能复用任何一个。
	main := &model.Request{Tools: []model.ToolSpec{{Name: "note"}}}
	if err := w.compact(ctx, r, def.View(), w.st, w.st.History[0].GetSeq(), main); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 12 && calls < 3; i++ {
		step()
	}
	want := []uint64{1<<32 | 1, 1<<32 | 2, 1<<32 | 5}
	if !slices.Equal(seen, want) {
		t.Fatalf("代次 = %v，预期 %v", seen, want)
	}
}
