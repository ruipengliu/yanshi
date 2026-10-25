package eval

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/model"
)

type questionDelegate struct{}

func (questionDelegate) Generate(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
	if len(req.Messages) > 0 && req.Messages[len(req.Messages)-1].Role == model.RoleTool {
		return &model.Response{Content: model.TextBlocks("已处理")}, nil
	}
	for _, tool := range req.Tools {
		if strings.HasPrefix(tool.Name, "agent__") {
			return &model.Response{ToolCalls: []*v1.ToolCall{{CallId: "delegate", Capability: tool.Name, ArgumentsJson: `{"task":"处理请求"}`}}}, nil
		}
	}
	return &model.Response{ToolCalls: []*v1.ToolCall{{CallId: "question", Capability: "ask_user", ArgumentsJson: `{"question":"目前不能发送短信，要改为提醒吗？"}`}}}, nil
}

func TestDelegatedQuestionWithoutScriptEndsTurn(t *testing.T) {
	testDelegatedQuestion(t, false, false)
}

func TestDelegatedQuestionScriptResumesTurn(t *testing.T) {
	testDelegatedQuestion(t, true, false)
}

func TestNestedDelegatedQuestionEndsTurn(t *testing.T) {
	testDelegatedQuestion(t, false, true)
}

func testDelegatedQuestion(t *testing.T, answer, nested bool) {
	t.Helper()
	dir := t.TempDir()
	writeCase(t, dir, "delegated-question", `name: delegated-question
trials: 1
turns:
  - input: 发短信
    expect:
      status: asked
      calls: ["agent__specialist"]
      questions: {min: 1, max: 1}
      reply_contains: ["不能发送短信"]
`)
	cases, err := LoadSuite(dir)
	if err != nil {
		t.Fatal(err)
	}
	if answer {
		cases[0].Turns[0].Answer = &AnswerScript{Text: "取消发送"}
		cases[0].Turns[0].Expect.Status = "completed"
		cases[0].Turns[0].Expect.ReplyContains = []string{"已处理"}
	}
	defs := []*agentdef.Def{
		&agentdef.Def{Name: "assistant", Version: "1", Model: "question/any", Capabilities: []string{"agent:specialist", "ask_user"}},
		&agentdef.Def{Name: "specialist", Version: "1", Model: "question/any", Capabilities: []string{"ask_user"}},
	}
	if nested {
		defs[0].Capabilities = append(defs[0].Capabilities, "agent:middle")
		defs[0].Delegation.MaxDepth = 3
		defs = append(defs, &agentdef.Def{Name: "middle", Version: "1", Model: "question/any",
			Capabilities: []string{"agent:specialist", "ask_user"}, Delegation: agentdef.DelegationConfig{MaxDepth: 3}})
		cases[0].Turns[0].Expect.Calls = []string{"agent__middle"}
	}
	agents, err := agentdef.NewRegistry(defs...)
	if err != nil {
		t.Fatal(err)
	}
	gw := model.NewGateway()
	gw.Register("question", questionDelegate{})
	logs := t.TempDir()
	rep, err := Run(context.Background(), Config{Agents: agents, Model: gw, TurnTimeout: 3 * time.Second, LogDir: logs}, cases)
	if err != nil {
		t.Fatal(err)
	}
	if c := rep.Cases[0]; c.Passed != 1 || strings.Contains(strings.Join(c.Samples, " "), "did not finish") {
		t.Fatalf("a question visible to the user became an eval timeout: %+v", c)
	}
	data, err := os.ReadFile(filepath.Join(logs, "delegated-question-1.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	sessions := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var event struct {
			SessionID string `json:"sessionId"`
		}
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatal(err)
		}
		sessions[event.SessionID] = true
	}
	wantSessions := 2
	if nested {
		wantSessions = 3
	}
	if len(sessions) != wantSessions {
		t.Fatalf("delegated Session missing from diagnostic log: %d Sessions", len(sessions))
	}
}
