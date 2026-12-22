package callorch

import (
	"context"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/askuser"
	"yanshi/internal/call/callapi"
	"yanshi/internal/model"
	"yanshi/internal/realtime"
)

type observer struct {
	ctx   context.Context
	media callapi.Media
	hold  time.Duration

	mu      sync.Mutex
	runs    map[string]*runState
	watches map[string]*watch
	changed chan struct{}

	speechMu sync.Mutex
	speech   []string
}

func (c *observer) OnTaskAccepted(toolCallID string, task callapi.TaskAccepted) {
	status := "started"
	switch {
	case task.Answered != "":
		status = "answered"
		c.answered(task.RunID, task.Answered)
	case task.Steered:
		status = "steered"
	}
	c.media.TaskStatus(task.RunID, status)
	c.watchRun(task.RunID, toolCallID)
}

func (c *observer) enqueueSpeech(text string) {
	c.speechMu.Lock()
	defer c.speechMu.Unlock()
	c.speech = append(c.speech, text)
	c.flushSpeech()
}

func (c *observer) OnTurnIdle() {
	c.speechMu.Lock()
	defer c.speechMu.Unlock()
	c.flushSpeech()
}

// flushSpeech 只在媒体接下播报后才移出队首。交给模型的背景事实来自 Run 的进展。
func (c *observer) flushSpeech() {
	if len(c.speech) == 0 {
		return
	}
	text := c.speech[0]
	if c.media.TrySay(text, []realtime.Turn{{Role: "user", Text: "（后台任务有了新进展）"}, {Role: "user", Text: text}}) {
		c.speech[0] = ""
		c.speech = c.speech[1:]
	}
}

// 工具结果与播报的文字。
const (
	runningText = "任务已经开始，正在后台进行，完成后会自动告诉用户。请简短告诉用户你正在处理，不用等。"
	mergedText  = "这个任务已并入用户后来的指示，由后续结果一并告知。"
	maxToolText = 1000
	maxSpoken   = 300
)

func clipRunes(s string, n int) string {
	s = strings.TrimSpace(s)
	if utf8.RuneCountInString(s) > n {
		return string([]rune(s)[:n]) + "……"
	}
	return s
}

// runState 是本 Call 开始之后、跟随日志得到的一个 Run 的进展。
type runState struct {
	lastText  string
	status    string
	failure   string
	approvals map[string]string // call_id → 摘要：等待审批的调用
	questions map[string]string // call_id → 问题：等待回答的提问
	asks      map[string]string // call_id → ask_user 参数：模型发出的提问（尚未开始等待）
}

func newRunState() *runState {
	return &runState{approvals: map[string]string{}, questions: map[string]string{}, asks: map[string]string{}}
}

// outcome 是 Run 值得告诉用户的状态。
type outcome struct {
	// key 标识这一状态，同一状态只告知一次。
	key      string
	status   string
	tool     string
	spoken   string
	terminal bool
}

func (r *runState) outcome() *outcome {
	if r == nil {
		return nil
	}
	switch r.status {
	case "completed":
		o := &outcome{key: "completed", status: "completed", terminal: true, tool: "任务完成。", spoken: "后台任务完成了。"}
		if r.lastText != "" {
			o.tool = "任务完成。后台助手的回复：" + clipRunes(r.lastText, maxToolText)
			o.spoken = clipRunes(r.lastText, maxSpoken)
		}
		return o
	case "failed":
		return &outcome{key: "failed", status: "failed", terminal: true,
			tool: "任务没有完成（" + r.failure + "）。请告诉用户。", spoken: "后台任务没有完成。"}
	case "interrupted":
		return &outcome{key: "interrupted", status: "interrupted", terminal: true, tool: "任务已经停止。", spoken: "后台任务已经停止了。"}
	}
	for id, summary := range r.approvals {
		return &outcome{key: "approval:" + id, status: "waiting",
			tool:   "任务需要用户批准才能继续：" + summary + "。请告诉用户在屏幕上确认或拒绝。",
			spoken: "后台任务需要你在屏幕上确认：" + summary}
	}
	for id, q := range r.questions {
		return &outcome{key: "question:" + id, status: "waiting",
			tool:   "后台助手需要用户回答：" + q + "。请问用户，用户回答后用 run_task 转达用户的回答。",
			spoken: "后台助手想问你：" + q}
	}
	return nil
}

// questionText 把 ask_user 的参数呈现为一句可以说出口的问题。
func questionText(args string) string {
	q, err := askuser.Parse(args)
	if err != nil {
		return "（问题无法解析）"
	}
	text := q.Question
	var labels []string
	for _, o := range q.Options {
		labels = append(labels, o.Label)
	}
	if len(labels) > 0 {
		text += "（选项：" + strings.Join(labels, "、") + "）"
	}
	return text
}

// watch 是派生任务所在的一个 Run：holder 是挂起等待结果的工具调用，until 是挂起的截止时间；
// reported 是已告知的状态。由 observer.mu 保护。
type watch struct {
	holder   string
	until    time.Time
	reported string
}

// seed 让开始通话前已经待处理的审批和提问也能播报。
func (c *observer) seed(seed callapi.RunSeed) {
	if seed.ID == "" {
		return
	}
	r := newRunState()
	for _, call := range seed.Calls {
		switch {
		case call.AwaitingApproval:
			r.approvals[call.ID] = call.ApprovalSummary
		case call.NodeID == askuser.NodeID:
			r.questions[call.ID] = questionText(call.Arguments)
		}
	}
	c.runs[seed.ID] = r
}

func (c *observer) OnEvent(e *v1.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	run := func(id string) *runState {
		r := c.runs[id]
		if r == nil {
			r = newRunState()
			c.runs[id] = r
		}
		return r
	}
	switch p := e.GetPayload().(type) {
	case *v1.Event_AttemptStarted:
		run(p.AttemptStarted.GetRunId()).status = "running"
	case *v1.Event_AssistantMessage:
		r := run(p.AssistantMessage.GetRunId())
		if t := model.Text(p.AssistantMessage.GetContent()); strings.TrimSpace(t) != "" {
			r.lastText = t
		}
		for _, tc := range p.AssistantMessage.GetToolCalls() {
			if tc.GetCapability() == askuser.Capability {
				r.asks[tc.GetCallId()] = tc.GetArgumentsJson()
			}
		}
	case *v1.Event_ApprovalRequested:
		run(p.ApprovalRequested.GetRunId()).approvals[p.ApprovalRequested.GetCallId()] = p.ApprovalRequested.GetSummary()
	case *v1.Event_ApprovalDecided:
		delete(run(p.ApprovalDecided.GetRunId()).approvals, p.ApprovalDecided.GetCallId())
	case *v1.Event_ToolCallStarted:
		m := p.ToolCallStarted
		r := run(m.GetRunId())
		delete(r.approvals, m.GetCallId())
		if m.GetNodeId() == askuser.NodeID {
			r.questions[m.GetCallId()] = questionText(r.asks[m.GetCallId()])
		}
	case *v1.Event_ToolResult:
		r := run(p.ToolResult.GetRunId())
		delete(r.questions, p.ToolResult.GetCallId())
		delete(r.approvals, p.ToolResult.GetCallId())
	case *v1.Event_RunCompleted:
		run(p.RunCompleted.GetRunId()).status = "completed"
	case *v1.Event_RunFailed:
		r := run(p.RunFailed.GetRunId())
		r.status, r.failure = "failed", p.RunFailed.GetReason()
	case *v1.Event_RunInterrupted:
		run(p.RunInterrupted.GetRunId()).status = "interrupted"
	default:
		return
	}
	close(c.changed)
	c.changed = make(chan struct{})
	return
}

// watchRun 跟随任务所在的 Run：挂起期间（HoldFor 以内）把第一个值得告知的状态作为工具结果交还模型；
// 超时先回答"在后台进行"；之后的状态（完成、失败、需要审批或回答）在通话空闲时播报。同一 Run 只有一个跟随者：
// 后来的任务并入同一 Run 时，由它接管挂起。
func (c *observer) watchRun(runID, toolCallID string) {
	c.mu.Lock()
	if w := c.watches[runID]; w != nil {
		prev := w.holder
		w.holder, w.until = toolCallID, time.Now().Add(c.hold)
		close(c.changed)
		c.changed = make(chan struct{})
		c.mu.Unlock()
		if prev != "" {
			c.media.ToolResult(prev, mergedText)
		}
		return
	}
	w := &watch{holder: toolCallID, until: time.Now().Add(c.hold)}
	c.watches[runID] = w
	c.mu.Unlock()
	for {
		c.mu.Lock()
		o := c.runs[runID].outcome()
		changed := c.changed
		var holder, reply, speak, status string
		done := false
		if o != nil && o.key != w.reported {
			w.reported, status, done = o.key, o.status, o.terminal
			if w.holder != "" {
				holder, reply, w.holder = w.holder, o.tool, ""
			} else {
				speak = o.spoken
			}
		} else if w.holder != "" && !time.Now().Before(w.until) {
			holder, reply, w.holder = w.holder, runningText, ""
		}
		if done {
			delete(c.watches, runID)
		}
		wait := time.Hour
		if w.holder != "" {
			wait = time.Until(w.until)
		}
		c.mu.Unlock()
		if holder != "" {
			c.media.ToolResult(holder, reply)
		}
		if speak != "" {
			c.enqueueSpeech(speak)
		}
		if status != "" {
			c.media.TaskStatus(runID, status)
		}
		if done {
			return
		}
		t := time.NewTimer(wait)
		select {
		case <-changed:
		case <-t.C:
		case <-c.ctx.Done():
			t.Stop()
			return
		}
		t.Stop()
	}
}

// answered 记下任务回答了 Run 的提问：日志中的结果可能稍后才跟随到，期间不应再把这个提问当作待回答。
func (c *observer) answered(runID, callID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r := c.runs[runID]; r != nil {
		delete(r.questions, callID)
	}
}
