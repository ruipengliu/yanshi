package call

import (
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/call/callapi"
	"yanshi/internal/capability/capname"
	"yanshi/internal/model"
	"yanshi/internal/session"
)

const questionParams = `{"question":"请选择时间"}`

func TestRunSeedOmitsNonQuestionArguments(t *testing.T) {
	st := &session.State{Runs: []*session.Run{{ID: "run", Calls: []*session.Call{
		{NodeID: "device", StartedAttempts: []uint32{1},
			Call: &v1.ToolCall{CallId: "device", Capability: "read_file", ArgumentsJson: `{"path":"private"}`}},
		{NodeID: capname.UserNodeID, StartedAttempts: []uint32{1},
			Call: &v1.ToolCall{CallId: "ask", Capability: capname.AskUserCapability, ArgumentsJson: questionParams}},
		{Approval: &session.Approval{Summary: "待确认"}, Call: &v1.ToolCall{CallId: "approval"}},
	}}}}
	seed := runSeed(st)
	if seed.ID != "run" {
		t.Fatalf("Run ID = %q", seed.ID)
	}
	var question, approval bool
	for _, pending := range seed.Calls {
		switch pending.ID {
		case "ask":
			question = pending.Arguments == questionParams && pending.NodeID == capname.UserNodeID
		case "approval":
			approval = pending.AwaitingApproval && pending.ApprovalSummary == "待确认" && pending.Arguments == ""
		default:
			if pending.Arguments != "" {
				t.Error("Run 初始视图暴露了非提问参数")
			}
		}
	}
	if !question || !approval {
		t.Fatal("Run 初始视图缺少待答问题或审批摘要")
	}
}

type progressCapture struct {
	callapi.Observer
	events []*v1.Event
}

func (o *progressCapture) OnEvent(e *v1.Event) { o.events = append(o.events, e) }

func TestCallObserverReceivesOnlyProgressFields(t *testing.T) {
	o := &progressCapture{}
	c := &Call{observer: o}
	envelope := &v1.EventEnvelope{BusinessLine: "private"}
	asst := &v1.Event{Envelope: envelope, Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{
		RunId: "run", Content: model.TextBlocks("进展"), LoopState: []byte("private"), LoopStateVersion: "private",
		ToolCalls: []*v1.ToolCall{
			{CallId: "device", Capability: "read_file", ArgumentsJson: `{"path":"private"}`},
			{CallId: "ask", Capability: capname.AskUserCapability, ArgumentsJson: questionParams, SourceBoundArgumentsJson: "private"},
		},
	}}}
	// 通话来源的回答可能绕过端侧 feed 的投影，以便 L0 读取因果回执。
	answer := &v1.Event{Envelope: envelope, Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{
		RunId: "run", CallId: "ask", FromCall: "call", Content: model.TextBlocks("private"), DirectAnswerText: []string{"private"},
	}}}
	for _, e := range []*v1.Event{asst, answer} {
		if err := c.observe(e); err != nil {
			t.Fatal(err)
		}
	}
	want := []*v1.Event{
		{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{
			RunId: "run", Content: model.TextBlocks("进展"),
			ToolCalls: []*v1.ToolCall{{CallId: "ask", Capability: capname.AskUserCapability, ArgumentsJson: questionParams}},
		}}},
		{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: "run", CallId: "ask"}}},
	}
	if len(o.events) != len(want) {
		t.Fatalf("收到 %d 个事件，预期 %d 个", len(o.events), len(want))
	}
	for i, e := range o.events {
		if !proto.Equal(e, want[i]) {
			t.Errorf("%T 的进展视图超出所需字段", e.GetPayload())
		}
	}
}
