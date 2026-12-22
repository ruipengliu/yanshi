package runtime

import (
	"context"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/agentview"
	"yanshi/internal/model"
	"yanshi/internal/session"
)

type saveAfterSummary struct {
	t        *testing.T
	declined bool
}

func (m saveAfterSummary) Generate(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
	if strings.Contains(redoMessagesText(req.Messages), "原文标记") {
		m.t.Fatal("raw compacted text leaked into model transcript")
	}
	if (len(req.Tools) == 0) != m.declined {
		m.t.Error("tool availability changed after compaction")
	}
	return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "memory_save", ArgumentsJson: `{"category":"preference","content":"热茶"}`}}}, nil
}

func TestCompactionRetainsDeclineWithoutRestoringOriginalText(t *testing.T) {
	for _, tc := range []struct {
		text     string
		declined bool
	}{
		{"原文标记，查一下热茶，不保存任何信息。", true},
		{"原文标记，请记住我喜欢热茶。", false},
	} {
		t.Run(tc.text, func(t *testing.T) {
			b := (&logBuilder{}).
				add(&v1.SessionCreated{BusinessLine: "bl"}).
				add(&v1.RunRequested{RunId: "r", Input: model.TextBlocks(tc.text)}).
				add(&v1.AttemptStarted{RunId: "r", Attempt: 1}).
				add(&v1.Steered{RunId: "r", Input: model.TextBlocks("继续查。")}).
				add(&v1.ContextCompacted{RunId: "r", Attempt: 1, ThroughSeq: 2, Summary: model.TextBlocks("查询热茶")})
			st, err := session.Reduce(b.events)
			if err != nil {
				t.Fatal(err)
			}
			def := &agentview.Definition{Model: "test/model", Context: agentview.Context{Window: 10000, CompactAt: 0.75}}
			w := &Worker{st: st, attempt: 1}
			step := w.executionStep(contextView(st, def), st.Active(), def, []model.ToolSpec{{Name: "memory_save"}})
			loop := stdloop.Loop{Model: saveAfterSummary{t, tc.declined}}
			plan, err := loop.PrepareExecution(t.Context(), step)
			if err != nil {
				t.Fatal(err)
			}
			result, err := loop.DecideExecution(t.Context(), step, plan, nil)
			if err != nil {
				t.Fatal(err)
			}
			calls := result.Response.ToolCalls
			if tc.declined {
				if len(calls) != 0 {
					t.Fatal("save after compaction despite refusal")
				}
			} else if len(calls) != 1 || calls[0].SourceBinding != nil {
				t.Fatal("compacted input must not authorize a source binding or suppress an unrelated proposal")
			}
		})
	}
}
