package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

// 仅从实际收到的上下文生成摘要；独立按已执行次数核对每项事实，不能用外部累计值补漏。
func TestEntryAccumulation(t *testing.T) {
	for _, unified := range []bool{false, true} {
		t.Run(fmt.Sprintf("unified=%t", unified), func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1000, 0))
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any", Instructions: "collect", Capabilities: []string{"read"}, MaxTurns: 24, Context: agentdef.Context{Scope: agentdef.ScopeRun, Window: 8000, KeepRecent: 1500, MaxToolResult: 1500}})
			executionMust(t, err)
			const total = 18
			var steer func(string)
			var previous []model.Message
			reads, summaries, decisions := 0, 0, 0
			record := func(i int) string { return fmt.Sprintf("item-%02d=%d", i, i*17+3) }
			pattern := regexp.MustCompile("item-[0-9]+=[0-9]+|during-read|during-summary")
			provider := parityProvider(func(req *model.Request) *model.Response {
				summary := runtime.IsSummaryRequest(req)
				msgs := req.Messages
				if req.System != "collect" || len(req.Tools) != 1 {
					t.Error("丢失前缀")
				}
				if summary {
					msgs = msgs[:len(msgs)-1]
				}
				if len(previous) > 0 {
					n := min(len(previous), len(msgs))
					before, _ := json.Marshal(previous[:n])
					after, _ := json.Marshal(msgs[:n])
					if !bytes.Equal(before, after) || !summary && len(msgs) < len(previous) {
						t.Errorf("第 %d 轮请求前缀变化，摘要 %t", reads, summary)
					}
				}
				var facts []string
				for i, m := range msgs {
					if m.Role == model.RoleTool && (i == 0 || len(msgs[i-1].ToolCalls) != 1 || msgs[i-1].ToolCalls[0].CallId != m.ToolCallID || m.ToolCallID == "") {
						t.Error("孤立结果")
					}
					if len(m.ToolCalls) != 0 && (i+1 == len(msgs) || msgs[i+1].Role != model.RoleTool) {
						t.Error("调用被截断")
					}
					facts = append(facts, pattern.FindAllString(model.Text(m.Content), -1)...)
				}
				if summary {
					previous = nil
					summaries++
					if summaries == 1 {
						steer("during-summary")
					}
					return &model.Response{Content: model.TextBlocks("covered " + strings.Join(facts, ","))}
				}
				previous = msgs
				decisions++
				joined := strings.Join(facts, ",")
				for i := 1; i <= reads; i++ {
					if strings.Count(joined, record(i)) != 1 {
						t.Errorf("第 %d 轮事实 %d 丢失或重复，收到 %v", reads, i, facts)
					}
				}
				if reads >= 2 && strings.Count(joined, "during-read") != 1 || summaries > 0 && strings.Count(joined, "during-summary") != 1 {
					t.Errorf("插话丢失或重复 %v", facts)
				}
				if reads >= total {
					return &model.Response{Content: model.TextBlocks(joined)}
				}
				return &model.Response{Content: model.TextBlocks("reading"), ToolCalls: []*v1.ToolCall{{Capability: "read", ArgumentsJson: fmt.Sprintf(`{"index":%d}`, reads+1)}}}
			})
			tool := capability.Func{S: capability.Spec{Name: "read", Risk: v1.Risk_RISK_LOW, ReadOnly: true, InputSchema: []byte(`{"type":"object"}`)}, Fn: func(_ context.Context, i capability.Invocation) ([]*v1.ContentBlock, error) {
				reads++
				if i.Arguments != fmt.Sprintf(`{"index":%d}`, reads) {
					t.Error("重复读取或跳项")
				}
				if reads == 2 {
					steer("during-read")
				}
				return model.TextBlocks(record(reads) + " " + strings.Repeat("x", 2600)), nil
			}}
			opts := app.Options{Agents: agents, Model: provider, Clock: clk, IDs: ids.Sequential, Blobs: artifact.NewMemBlobs(), Local: []capability.Capability{tool}}
			if unified {
				opts.UnifiedRead = app.EntryARollout{"biz": 100}
			}
			core := app.NewCore(app.Memory(clk), opts)
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "u", Agent: "a"})
			executionMust(t, err)
			sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("collect"))
			executionMust(t, err)
			steer = func(s string) { _, err := core.Service.Submit(ctx, sid, model.TextBlocks(s)); executionMust(t, err) }
			w := runtime.New(core.WorkerConfig("first", workqueue.Pool{}, nil))
			restarted := false
			did := true
			for i := 0; did && i < 180; i++ {
				did, err = w.Step(ctx)
				executionMust(t, err)
				if reads == 10 && !restarted {
					restarted = true
					clk.Advance(time.Minute)
					w = runtime.New(core.WorkerConfig("next", workqueue.Pool{}, nil))
				}
			}
			st, err := core.Service.Load(ctx, sid)
			executionMust(t, err)
			if st.Run(sub.RunID).Status != session.RunCompleted || reads != total || decisions != total+1 || summaries < 2 || !restarted || st.Run(sub.RunID).Attempt < 2 {
				t.Fatalf("status=%s reads=%d decisions=%d summaries=%d", st.Run(sub.RunID).Status, reads, decisions, summaries)
			}
			if (st.Executions[sub.RunID] != nil) != unified {
				t.Fatal("入口不符")
			}
			events, err := core.Stores.Log.Read(ctx, sid, 0, 512)
			executionMust(t, err)
			var through, consumed uint64
			for _, e := range events {
				if c := e.GetContextCompacted(); c != nil {
					if c.ThroughSeq <= through || c.ThroughSeq >= e.Seq {
						t.Fatal("摘要水位未推进")
					}
					through = c.ThroughSeq
				}
				if p := e.GetProposalAccepted(); p != nil {
					if p.ConsumedSeq <= consumed || p.ConsumedSeq >= e.Seq || strings.Contains(string(p.ExactSnapshot), "covered") {
						t.Fatal("消费水位错误或摘要混入精确恢复")
					}
					consumed = p.ConsumedSeq
				}
			}
		})
	}
}

func TestCumulativeSummaryInstructions(t *testing.T) {
	clk := clock.NewFake(time.Unix(1000, 0))
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, IDs: ids.Sequential})
	render := core.WorkerConfig("summary", workqueue.Pool{}, nil).HistoryRendering
	// 模型只给调用时应按同一套 L1 策略降级，两个请求逐字节核对。
	var requests []*model.Request
	compactor := runtime.ModelCompactor{Model: parityProvider(func(req *model.Request) *model.Response {
		requests = append(requests, req)
		if len(requests) == 1 {
			return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "ignored"}}}
		}
		return &model.Response{Content: model.TextBlocks("摘要")}
	})}
	prefix := &model.Request{System: "fixed", Tools: []model.ToolSpec{{Name: "read"}}}
	_, err := compactor.Summarize(t.Context(), runtime.SummaryInput{HistoryRendering: render, Prefix: prefix, TargetTokens: 320})
	executionMust(t, err)
	if len(requests) != 2 || requests[0].System != prefix.System || len(requests[0].Tools) != 1 || len(requests[0].Messages) != 1 || requests[0].Messages[0].Role != model.RoleUser || len(requests[1].Tools) != 0 {
		t.Fatal("前缀或文本降级请求结构异常")
	}
	got := []string{model.Text(requests[0].Messages[0].Content), requests[1].System}
	want := stdloop.SummaryPrompts(320)
	if got[0] != want.Prefix || got[1] != want.Text {
		t.Fatal("生产指令与标准循环规划的字节不一致")
	}
	for _, instructions := range got {
		for _, term := range []string{"覆盖范围", "分组", "重复计入", "320", "不要调用工具"} {
			if !strings.Contains(instructions, term) {
				t.Errorf("摘要缺少 %q", term)
			}
		}
	}
}
