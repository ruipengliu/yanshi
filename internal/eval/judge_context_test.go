package eval

import (
	"context"
	"strings"
	"testing"
	"time"

	"yanshi/internal/agentdef"
	"yanshi/internal/model"
)

// conversationJudge 只有看到同一 Session 的前轮输入与回复才给分；新 Session 则不能带上它们。
type conversationJudge struct{}

func (conversationJudge) Generate(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
	text := model.Text(req.Messages[0].Content)
	hasEarlier := strings.Contains(text, "echo: earlier-round") && strings.Contains(text, "用户输入：earlier-round")
	wantEarlier := strings.Contains(text, "continue-round")
	if hasEarlier == wantEarlier {
		return &model.Response{Content: model.TextBlocks(`{"score":5,"reason":"context available"}`)}, nil
	}
	return &model.Response{Content: model.TextBlocks(`{"score":1,"reason":"wrong conversation context"}`)}, nil
}

func TestJudgeSeesConversationWithinSession(t *testing.T) {
	dir := t.TempDir()
	writeCase(t, dir, "conversation", `name: conversation
trials: 1
turns:
  - input: earlier-round
  - input: continue-round
    expect: {judge: "结合前轮判断"}
  - input: fresh-round
    new_session: true
    expect: {judge: "只判断新 Session"}
`)
	cases, err := LoadSuite(dir)
	if err != nil {
		t.Fatal(err)
	}
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "assistant", Version: "1", Model: "script/any"})
	if err != nil {
		t.Fatal(err)
	}
	gw := model.NewGateway()
	gw.Register("script", script{})
	gw.Register("judge", conversationJudge{})
	rep, err := Run(context.Background(), Config{Agents: agents, Model: gw, Judge: "judge/any", TurnTimeout: 5 * time.Second}, cases)
	if err != nil {
		t.Fatal(err)
	}
	if c := rep.Cases[0]; c.Passed != 1 {
		t.Fatalf("judgement lacked the Session conversation: %+v", c)
	}
}
