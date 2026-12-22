// Package callorch 实现入口 A 的实时通话编排。
package callorch

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/callhistory"
	"yanshi/internal/call/callapi"
	"yanshi/internal/metrics"
	"yanshi/internal/moderation"
	"yanshi/internal/realtime"
)

type Orchestrator struct {
	Agents *agentdef.Registry
	// HoldFor 为零时，给前台任务 20 秒，再交给后台跟随。
	HoldFor time.Duration
}

func (o Orchestrator) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	def, err := o.Agents.Get(view.Agent)
	if err != nil {
		return callapi.MediaPlan{}, err
	}
	metrics.RecordLegacyPath(metrics.LegacyAgentDefCall)
	return callapi.MediaPlan{Model: def.Call.Model, Config: realtime.Config{
		Instructions: def.Call.Instructions, Voice: def.Call.Voice,
		Tools: []realtime.Tool{runTaskTool}, History: callhistory.RecentTurns(view.History, view.Compaction),
	}}, nil
}

func (o Orchestrator) Attach(ctx context.Context, seed callapi.RunSeed, media callapi.Media) callapi.Observer {
	hold := o.HoldFor
	if hold == 0 {
		hold = 20 * time.Second
	}
	call := &observer{ctx: ctx, media: media, hold: hold, runs: map[string]*runState{},
		watches: map[string]*watch{}, changed: make(chan struct{})}
	call.seed(seed)
	return call
}

func (o Orchestrator) Replies() callapi.ToolReplies {
	return callapi.ToolReplies{
		Unavailable:       "任务暂时提交不了，请告诉用户稍后再试。",
		InvalidParams:     "参数错误：请检查 task 参数后重试。",
		TranscriptBlocked: moderation.Refusal,
	}
}

// RunTask 是语音模型唯一的工具：把需要能力的工作交给 Session 的 Agent。
const RunTask = "run_task"

// runTaskTool 的说明与各种结果文字都是给模型看的：改动时运行 make eval（evals/call）。
var runTaskTool = realtime.Tool{
	Name: RunTask,
	Description: "把需要实际去做的事交给后台助手：读取或修改用户电脑、手机上的文件和应用，查当前时间或资料、计算、写文档、" +
		"发消息；用户让你记住、记下的事（偏好、健康状况、人际关系、日程）也必须交给它保存，你自己在通话结束后记不住。" +
		"后台助手能使用用户的设备和工具，也能看到通话记录，但 task 里仍要写清楚要做什么、对象是哪个、用户提到的关键细节。" +
		"闲聊、常识问答直接回答，不要调用。" +
		"返回结果后用一两句口语告诉用户；返回\"正在后台进行\"时告诉用户你在处理、完成后会告诉他，不要等待。" +
		"用户回答了后台助手的提问，或要补充、修改、取消正在进行的任务时，也用它转达用户的原话。",
	ParametersJSON: `{"type":"object","properties":{"task":{"type":"string","description":"交给后台助手的任务，写清楚要做什么"}},"required":["task"]}`,
}

func (o Orchestrator) OnCallFact(fact *v1.StreamToolRequested) callapi.ToolAction {
	if fact.GetToolName() != RunTask {
		return callapi.ToolAction{InvalidReply: fmt.Sprintf("没有名为 %s 的工具；需要做事时用 %s。", fact.GetToolName(), RunTask)}
	}
	var args struct {
		Task string `json:"task"`
	}
	if err := json.Unmarshal(fact.GetParams(), &args); err != nil || strings.TrimSpace(args.Task) == "" {
		return callapi.ToolAction{InvalidReply: "参数错误：task 不能为空，请写清楚要做什么。"}
	}
	return callapi.ToolAction{Input: args.Task}
}
