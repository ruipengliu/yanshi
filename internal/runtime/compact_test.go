package runtime

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/callhistory"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/agentview"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/session"
)

func TestTranscriptStartsWithLatestSummary(t *testing.T) {
	b := (&logBuilder{}).
		add(&v1.SessionCreated{}).
		add(&v1.RunRequested{RunId: "r1", Input: model.TextBlocks("a")}).           // 2
		add(&v1.AttemptStarted{RunId: "r1", Attempt: 1}).                           // 3
		add(&v1.AssistantMessage{RunId: "r1", Attempt: 1, ToolCalls: calls("c1")}). // 4
		add(&v1.RunInterrupted{RunId: "r1"}).                                       // 5：c1 永远不会有结果
		add(&v1.RunRequested{RunId: "r2", Input: model.TextBlocks("b")}).           // 6
		add(&v1.AttemptStarted{RunId: "r2", Attempt: 1}).                           // 7
		add(&v1.AssistantMessage{RunId: "r2", Attempt: 1, ToolCalls: calls("c2")}). // 8
		add(&v1.ToolResult{RunId: "r2", Attempt: 1, CallId: "c2"}).                 // 9
		add(&v1.ContextCompacted{RunId: "r2", Attempt: 1, ThroughSeq: 6, Summary: model.TextBlocks("S")})
	st, err := session.Reduce(b.events)
	if err != nil {
		t.Fatal(err)
	}
	msgs := mustTranscript(t, st, 0)
	if got, want := shape(msgs), "user:"+summaryPrefix+"S assistant[c2] tool:c2"; got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

func TestTranscriptTruncatesLargeToolResult(t *testing.T) {
	big := strings.Repeat("数据", 1000) // 约 2000 tokens
	b := (&logBuilder{}).
		add(&v1.SessionCreated{}).
		add(&v1.RunRequested{RunId: "r1", Input: model.TextBlocks("a")}).
		add(&v1.AttemptStarted{RunId: "r1", Attempt: 1}).
		add(&v1.AssistantMessage{RunId: "r1", Attempt: 1, ToolCalls: calls("c1")}).
		add(&v1.ToolResult{RunId: "r1", Attempt: 1, CallId: "c1", Content: model.TextBlocks(big)})
	st, err := session.Reduce(b.events)
	if err != nil {
		t.Fatal(err)
	}
	got := model.Text(mustTranscript(t, st, 100)[2].Content)
	if n := model.EstimateText(got); n > 120 || !strings.Contains(got, "已截断：原始约 2000 tokens") {
		t.Fatalf("truncated result (%d tokens): %q", n, got)
	}
	if model.Text(mustTranscript(t, st, 0)[2].Content) != big {
		t.Fatal("maxToolResult 0 must not truncate")
	}
}

// longRun 构造一个 Run：每轮一次调用，结果约 size tokens。
func longRun(turns, size int) *session.State {
	b := (&logBuilder{}).
		add(&v1.SessionCreated{}).
		add(&v1.RunRequested{RunId: "r1", Input: model.TextBlocks("go")}).
		add(&v1.AttemptStarted{RunId: "r1", Attempt: 1})
	for i := range turns {
		id := "c" + string(rune('a'+i))
		b.add(&v1.AssistantMessage{RunId: "r1", Attempt: 1, ToolCalls: calls(id)}).
			add(&v1.ToolResult{RunId: "r1", Attempt: 1, CallId: id, Content: model.TextBlocks(strings.Repeat("x", size*3))})
	}
	st, err := session.Reduce(b.events)
	if err != nil {
		panic(err)
	}
	return st
}

func TestPlanCompaction(t *testing.T) {
	cfg := agentview.Context{Window: 1000, CompactAt: 0.75, KeepRecent: 200, MaxToolResult: 200}
	req := func(st *session.State) *model.Request {
		return &model.Request{Messages: mustTranscript(t, st, cfg.MaxToolResult)}
	}

	st := longRun(3, 50)
	if got, _, err := planCompaction(st, req(st), cfg, false); err != nil || got != 0 {
		t.Fatalf("small context compacted through %d", got)
	}
	if got, _, err := planCompaction(st, req(st), cfg, true); err != nil || got == 0 {
		t.Fatal("forced compaction found no cut")
	}

	// 积压远超阈值：每次压缩受摘要请求自身的预算限制，需要多步，但必须收敛到阈值以下，
	// 且始终保留约 KeepRecent 的原文。
	st = longRun(20, 100)
	steps := 0
	for {
		through, _, err := planCompaction(st, req(st), cfg, false)
		if err != nil {
			t.Fatal(err)
		}
		if through == 0 {
			break
		}
		if !st.CanCut(through) || through >= st.History[len(st.History)-1].GetSeq() {
			t.Fatalf("invalid cut %d", through)
		}
		e := &v1.Event{SessionId: "ses_v1_000_000_s", Seq: st.Seq + 1, Payload: &v1.Event_ContextCompacted{ContextCompacted: &v1.ContextCompacted{
			RunId: "r1", Attempt: 1, ThroughSeq: through, Summary: model.TextBlocks(strings.Repeat("s", 60)),
		}}}
		if err := st.Apply(e); err != nil {
			t.Fatal(err)
		}
		if steps++; steps > 10 {
			t.Fatal("compaction does not converge")
		}
	}
	if steps < 2 {
		t.Fatalf("compacted in %d steps, want several", steps)
	}
	if n, err := estimate(st, req(st), cfg.MaxToolResult, HistoryRendering{}); err != nil || n > cfg.Threshold() {
		t.Fatalf("context still %d tokens after compaction", n)
	}
	kept := 0
	for _, e := range st.History {
		size, err := eventTokens(e, cfg.MaxToolResult, nil, HistoryRendering{})
		if err != nil {
			t.Fatal(err)
		}
		kept += size
	}
	if kept < cfg.KeepRecent {
		t.Fatalf("kept only %d tokens of recent history, want >= %d", kept, cfg.KeepRecent)
	}
}

// 只看本轮（context.scope: run，ADR-0012）：之前的 Run 与它们的压缩摘要不进入上下文，当前 Run
// 内的插话、调用与结果照旧；当前 Run 内发生的压缩照常以摘要开头。默认（session）时照旧含整个 Session。
func TestRunScopedContext(t *testing.T) {
	runDef := &agentview.Definition{Context: agentview.Context{Scope: agentview.ScopeRun}}
	sessionDef := &agentview.Definition{Context: agentview.Context{Scope: agentview.ScopeSession}}
	b := (&logBuilder{}).
		add(&v1.SessionCreated{}).
		add(&v1.RunRequested{RunId: "r1", Input: model.TextBlocks("早上")}).                                  // 2
		add(&v1.AttemptStarted{RunId: "r1", Attempt: 1}).                                                   // 3
		add(&v1.AssistantMessage{RunId: "r1", Attempt: 1, ToolCalls: calls("c1")}).                         // 4
		add(&v1.ToolResult{RunId: "r1", Attempt: 1, CallId: "c1"}).                                         // 5
		add(&v1.ContextCompacted{RunId: "r1", Attempt: 1, ThroughSeq: 3, Summary: model.TextBlocks("S1")}). // 6
		add(&v1.AssistantMessage{RunId: "r1", Attempt: 1, Content: model.TextBlocks("好")}).                 // 7
		add(&v1.RunCompleted{RunId: "r1", Attempt: 1}).                                                     // 8
		add(&v1.RunRequested{RunId: "r2", Input: model.TextBlocks("下午")}).                                  // 9
		add(&v1.AttemptStarted{RunId: "r2", Attempt: 1}).                                                   // 10
		add(&v1.AssistantMessage{RunId: "r2", Attempt: 1, ToolCalls: calls("c2")}).                         // 11
		add(&v1.Steered{RunId: "r2", Input: model.TextBlocks("插话")}).                                       // 12
		add(&v1.ToolResult{RunId: "r2", Attempt: 1, CallId: "c2"})                                          // 13
	st, err := session.Reduce(b.events)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := shape(mustTranscript(t, contextView(st, runDef), 0)), "user:下午 assistant[c2] tool:c2 user:插话"; got != want {
		t.Fatalf("run scope:\n got  %s\n want %s", got, want)
	}
	if got := shape(mustTranscript(t, contextView(st, sessionDef), 0)); !strings.HasPrefix(got, "user:"+summaryPrefix+"S1") || !strings.Contains(got, "user:下午") {
		t.Fatalf("session scope: %s", got)
	}

	// 当前 Run 内压缩（把它的输入也收进摘要）之后，上下文以这次的摘要开头。
	b.add(&v1.ContextCompacted{RunId: "r2", Attempt: 1, ThroughSeq: 13, Summary: model.TextBlocks("S2")}). // 14
														add(&v1.AssistantMessage{RunId: "r2", Attempt: 1, ToolCalls: calls("c3")}) // 15
	st, err = session.Reduce(b.events)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := shape(mustTranscript(t, contextView(st, runDef), 0)), "user:"+summaryPrefix+"S2 assistant[c3] tool:c3"; got != want {
		t.Fatalf("run scope after compaction:\n got  %s\n want %s", got, want)
	}
}

func TestEventTokensIncludesRenderedPlaybackEvidence(t *testing.T) {
	e := &v1.Event{Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: &v1.StreamEvidenceRecorded{
		EvidenceVersion: 1, EndReason: "interrupted",
	}}}
	st := &session.State{History: []*v1.Event{e}}
	rendering := HistoryRendering{CallRendering: CallRendering{Evidence: callhistory.EvidenceText}}
	msgs := mustTranscript(t, st, 0, rendering)
	if len(msgs) != 1 {
		t.Fatalf("播放证据渲染为 %d 条消息", len(msgs))
	}
	got, err := eventTokens(e, 0, st, rendering)
	if want := model.EstimateMessage(msgs[0]); err != nil || got != want || got == 0 {
		t.Fatalf("播放证据 token = %d，预期 %d", got, want)
	}
}

func TestDeliveredSummaryPrefix(t *testing.T) {
	history := []*v1.Event{}
	for i, run := range []string{"old", "new"} {
		history = append(history, &v1.Event{Seq: uint64(i + 1), Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{RunId: run, ParamsJson: []byte(`{"text":"` + run + `"}`)}}})
	}
	st := &session.State{History: history, SupersededRuns: map[string]bool{"old": true}}
	in, err := summaryInput(t.Context(), &agentview.Definition{}, st, 2, &model.Request{}, HistoryRendering{DeliveredText: stdloop.DeliveredText}, nil)
	if err != nil {
		t.Fatal(err)
	}
	text, err := renderForSummary(in)
	n, err2 := eventTokens(history[1], 0, st, HistoryRendering{DeliveredText: stdloop.DeliveredText})
	if err != nil || err2 != nil || n == 0 || len(in.Prefix.Messages) != 1 || model.Text(in.Prefix.Messages[0].Content) != "new" || strings.Contains(text, "old") || strings.Count(text, "[助手] new") != 1 {
		t.Fatalf("prefix=%v text=%q tokens=%d", in.Prefix.Messages, text, n)
	}
}

func TestSummaryCompatibility(t *testing.T) {
	// 未装配业务策略时保留旧版提示，包括编号和标点。
	want := []string{"b1cf0a65985713c3055b0ba3a067fb187a88884e4f3fedef603d483ab83bbbe6", "fd577ac75ce87d979beec330274190f0e7ed77cfca3bd3c536cc8e5e542608ec"}
	for i, prefix := range []*model.Request{nil, {System: "fixed"}} {
		req, err := SummaryRequest(SummaryInput{Prefix: prefix, TargetTokens: 320})
		if err != nil {
			t.Fatal(err)
		}
		text := req.System
		if prefix != nil {
			text = model.Text(req.Messages[len(req.Messages)-1].Content)
		}
		if got := fmt.Sprintf("%x", sha256.Sum256([]byte(text))); got != want[i] {
			t.Errorf("兼容摘要指令变化 prefix=%t sha256=%s", prefix != nil, got)
		}
	}
}

func TestSummaryBudgetParity(t *testing.T) {
	h := []*v1.Event{
		{Seq: 1, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "r", Input: model.TextBlocks("first")}}},
		{Seq: 2, Payload: &v1.Event_Steered{Steered: &v1.Steered{RunId: "r", Input: model.TextBlocks("last")}}},
	}
	st := &session.State{History: h, Seq: 2}
	render := HistoryRendering{SummaryPrompts: stdloop.SummaryPrompts}
	cfg := agentview.Context{Window: 4096}
	step := decisionstep.Step{Request: &v1.DecideRequest{NewFacts: h, FactsThrough: 2, AllowedModels: []string{"m"}}, Instructions: "fixed", ForceCompact: true}
	// 同一份历史只允许一个截断点，检查预算从不足到降级再到可使用前缀的两个边界。
	prompts := render.SummaryPrompts(cfg.Window / 16)
	first := model.EstimateMessage(model.Message{Role: model.RoleUser, Content: h[0].GetRunRequested().Input})
	textMin := first + model.EstimateText(prompts.Text)
	prefixMin := first + model.EstimateText(step.Instructions) + model.EstimateMessage(model.Message{Role: model.RoleUser, Content: model.TextBlocks(prompts.Prefix)})
	for _, threshold := range []int{textMin - 1, textMin, prefixMin - 1, prefixMin} {
		cfg.CompactAt = float64(threshold) / float64(cfg.Window)
		step.Context = cfg
		plan, err := (stdloop.Loop{}).PrepareExecution(t.Context(), step)
		if err != nil {
			t.Fatal(err)
		}
		cut, prefix, err := planCompactionBefore(st, func(uint64) bool { return true }, plan.Request, cfg, true, 0, render)
		if err != nil || cut != plan.CompactThrough || prefix != plan.UsePrefix || (cut == 1) != (threshold >= textMin) || prefix != (threshold >= prefixMin) {
			t.Fatalf("预算 %d 下截断不一致 L1=(%d,%t) runtime=(%d,%t) err=%v", threshold, plan.CompactThrough, plan.UsePrefix, cut, prefix, err)
		}
	}
}
