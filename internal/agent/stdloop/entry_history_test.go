package stdloop_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/agentview"
	"yanshi/internal/model"
	"yanshi/internal/runtime"
	"yanshi/internal/session"
)

func TestEntryHistoryMixedPrefix(t *testing.T) {
	media := func(id string) *v1.ContentBlock {
		return &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: &v1.Media{Uri: "artifact://" + id, MimeType: "audio/wav"}}}
	}
	input := append(model.TextBlocks("问题"), media("ok"), media("gone"))
	history := []*v1.Event{
		{Seq: 1, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "old", Input: model.TextBlocks("旧")}}},
		{Seq: 2, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "r", Input: input}}},
		{Seq: 3, Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{Reasoning: "隐藏", ToolCalls: []*v1.ToolCall{{CallId: "a"}, {CallId: "b"}}}}},
		{Seq: 4, Payload: &v1.Event_Steered{Steered: &v1.Steered{Input: model.TextBlocks("插话")}}},
		{Seq: 5, Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{CallId: "b", IsError: true, Content: model.TextBlocks("甲乙丙丁")}}},
	}
	st := &session.State{Seq: 5, History: history, Runs: []*session.Run{{ID: "r", Status: session.RunRunning}}}
	def := &agentview.Definition{Model: "m", Context: agentview.Context{Scope: agentview.ScopeRun, Window: 8192, CompactAt: 0.75, MaxToolResult: 2}}
	read := func(_ context.Context, id string) ([]byte, error) {
		if id == "ok" {
			return []byte("声音"), nil
		}
		return nil, errors.New("gone")
	}
	var legacy *model.Request
	for _, loop := range []runtime.ExecutionPreparer{nil, stdloop.Loop{}} {
		plan, err := runtime.PrepareEntryA(t.Context(), st, def, nil, runtime.HistoryRendering{}, read, false, loop, nil)
		if err != nil {
			t.Fatal(err)
		}
		if legacy != nil && !bytes.Equal(h1JSON(t, legacy), h1JSON(t, plan.Request)) {
			t.Fatal("两条入口的混合消息不同")
		}
		legacy = plan.Request
		msgs := plan.Request.Messages
		if len(msgs) != 5 || msgs[0].Role != model.RoleUser || model.Text(msgs[0].Content) != "问题" ||
			msgs[1].Role != model.RoleAssistant || len(msgs[1].ToolCalls) != 2 || msgs[2].ToolCallID != "a" || msgs[3].ToolCallID != "b" ||
			msgs[4].Role != model.RoleUser || model.Text(msgs[4].Content) != "插话" {
			t.Fatal(msgs)
		}
		if model.Text(msgs[2].Content) != "[error] not executed: the run ended before this call completed" ||
			model.Text(msgs[3].Content) != "[error] 甲乙\n[已截断：原始约 4 tokens]" {
			t.Fatal(msgs)
		}
		if string(msgs[0].Content[1].GetMedia().GetData()) != "声音" || msgs[0].Content[2].GetMedia().GetUri() != "artifact://gone" || len(input[1].GetMedia().GetData()) != 0 {
			t.Fatal("媒体内联或原始历史错误")
		}
	}
}

func BenchmarkEntryHistory(b *testing.B) {
	st := &session.State{Created: &v1.SessionCreated{}, Runs: []*session.Run{{ID: "r", Status: session.RunRunning}}}
	st.History = append(st.History, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "r", Input: model.TextBlocks("go")}}})
	for i := range 64 {
		id := fmt.Sprint(i)
		st.History = append(st.History,
			&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{ToolCalls: []*v1.ToolCall{{CallId: id, Capability: "x"}}}}},
			&v1.Event{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{CallId: id, Content: model.TextBlocks(strings.Repeat("x", 300))}}})
	}
	def := &agentview.Definition{Model: "m", Context: agentview.Context{Window: 65536, CompactAt: 0.75}}
	for name, loop := range map[string]runtime.ExecutionPreparer{"legacy": nil, "standard": stdloop.Loop{}} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := runtime.PrepareEntryA(b.Context(), st, def, nil, runtime.HistoryRendering{}, nil, false, loop, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
