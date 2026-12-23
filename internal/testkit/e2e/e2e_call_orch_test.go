package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

const e2eRunTaskTool = "run_task"

type e2eCallOrchestrator struct {
	holdFor time.Duration
}

func (o e2eCallOrchestrator) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	return callapi.MediaPlan{
		Model: "fake/voice",
		Config: realtime.Config{
			Instructions: "你是语音助手",
			Voice:        "v1",
			Tools: []realtime.Tool{{
				Name:           e2eRunTaskTool,
				Description:    "Delegate work to the session execution target.",
				ParametersJSON: `{"type":"object","properties":{"task":{"type":"string"}},"required":["task"]}`,
			}},
			History: e2eRecentTurns(view.History),
		},
	}, nil
}

func (o e2eCallOrchestrator) Attach(ctx context.Context, seed callapi.ExecSeed, media callapi.Media) callapi.Observer {
	hold := o.holdFor
	if hold == 0 {
		hold = 20 * time.Second
	}
	obs := &e2eCallObserver{
		ctx:        ctx,
		media:      media,
		hold:       hold,
		execs:      map[string]*e2eExecState{},
		effectExec: map[string]string{},
		watches:    map[string]*e2eCallWatch{},
		changed:    make(chan struct{}),
	}
	if seed.ID != "" {
		st := newE2EExecState()
		for _, eff := range seed.Effects {
			if eff.AwaitingApproval {
				st.approvals[eff.ID] = eff.ApprovalSummary
			}
		}
		obs.execs[seed.ID] = st
	}
	return obs
}

func (o e2eCallOrchestrator) Replies() callapi.ToolReplies {
	return callapi.ToolReplies{
		Unavailable:       "任务暂时提交不了，请告诉用户稍后再试。",
		InvalidParams:     "参数错误：请检查 task 参数后重试。",
		TranscriptBlocked: moderation.Refusal,
	}
}

func (o e2eCallOrchestrator) OnCallFact(fact *v2.StreamToolRequested) callapi.ToolAction {
	if fact.GetToolName() != e2eRunTaskTool {
		return callapi.ToolAction{InvalidReply: fmt.Sprintf("没有名为 %s 的工具；需要做事时用 %s。", fact.GetToolName(), e2eRunTaskTool)}
	}
	var args struct {
		Task string `json:"task"`
	}
	if err := json.Unmarshal(fact.GetParams(), &args); err != nil || strings.TrimSpace(args.Task) == "" {
		return callapi.ToolAction{InvalidReply: "参数错误：task 不能为空，请写清楚要做什么。"}
	}
	return callapi.ToolAction{Input: args.Task}
}

type e2eCallObserver struct {
	ctx        context.Context
	media      callapi.Media
	hold       time.Duration
	mu         sync.Mutex
	execs      map[string]*e2eExecState
	effectExec map[string]string
	watches    map[string]*e2eCallWatch
	changed    chan struct{}
	speechMu   sync.Mutex
	speech     []string
}

type e2eExecState struct {
	lastText       string
	status         string
	failure        string
	doneAccepted   bool
	pendingEffects map[string]bool
	settledEffects map[string]bool
	approvals      map[string]string
	questions      map[string]string
}

func newE2EExecState() *e2eExecState {
	return &e2eExecState{
		pendingEffects: map[string]bool{},
		settledEffects: map[string]bool{},
		approvals:      map[string]string{},
		questions:      map[string]string{},
	}
}

type e2eCallWatch struct {
	holder   string
	until    time.Time
	reported string
}

func (c *e2eCallObserver) OnTaskAccepted(toolCallID string, task callapi.TaskAccepted) {
	status := "started"
	if task.Steered {
		status = "steered"
	}
	c.media.TaskStatus(task.ExecID, status)
	c.watchExec(task.ExecID, toolCallID)
}

func (c *e2eCallObserver) OnTurnIdle() {
	c.speechMu.Lock()
	defer c.speechMu.Unlock()
	c.flushSpeech()
}

func (c *e2eCallObserver) enqueueSpeech(text string) {
	c.speechMu.Lock()
	defer c.speechMu.Unlock()
	c.speech = append(c.speech, text)
	c.flushSpeech()
}

func (c *e2eCallObserver) flushSpeech() {
	if len(c.speech) == 0 {
		return
	}
	text := c.speech[0]
	if c.media.TrySay(text, []realtime.Turn{{Role: "user", Text: "（后台任务有了新进展）"}, {Role: "user", Text: text}}) {
		c.speech[0] = ""
		c.speech = c.speech[1:]
	}
}

func (c *e2eCallObserver) settleEffect(execID, effectID string) {
	if effectID == "" {
		return
	}
	if execID == "" {
		execID = c.effectExec[effectID]
	}
	if execID == "" {
		return
	}
	st := c.execs[execID]
	if st == nil {
		st = newE2EExecState()
		c.execs[execID] = st
	}
	st.settledEffects[effectID] = true
	delete(st.pendingEffects, effectID)
	if st.doneAccepted && len(st.pendingEffects) == 0 && st.status != "failed" && st.status != "interrupted" {
		st.status = "completed"
	}
}

func (c *e2eCallObserver) OnEvent(e *v2.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	exec := func(id string) *e2eExecState {
		st := c.execs[id]
		if st == nil {
			st = newE2EExecState()
			c.execs[id] = st
		}
		return st
	}
	switch p := e.GetPayload().(type) {
	case *v2.Event_ExecutionStarted:
		exec(p.ExecutionStarted.GetExecId()).status = "running"
	case *v2.Event_OutputDelivered:
		m := p.OutputDelivered
		if t := outputDeliveredText(m); strings.TrimSpace(t) != "" {
			exec(m.GetExecId()).lastText = t
		}
		c.settleEffect(m.GetExecId(), m.GetEffectId())
	case *v2.Event_OutputBlocked:
		m := p.OutputBlocked
		c.settleEffect(m.GetExecId(), m.GetEffectId())
	case *v2.Event_EffectEvidenceRecorded:
		m := p.EffectEvidenceRecorded
		if m.GetOutcomeKnowledge() != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
			c.settleEffect("", m.GetEffectId())
		}
	case *v2.Event_ApprovalRequested:
		m := p.ApprovalRequested
		exec(m.GetExecId()).approvals[m.GetEffectId()] = m.GetSummary()
	case *v2.Event_ApprovalDecided:
		m := p.ApprovalDecided
		delete(exec(m.GetExecId()).approvals, m.GetEffectId())
	case *v2.Event_InteractionOpened:
		m := p.InteractionOpened
		exec(m.GetExecId()).questions[m.GetInteractionId()] = m.GetKind()
	case *v2.Event_InteractionResponded:
		m := p.InteractionResponded
		for _, es := range c.execs {
			delete(es.questions, m.GetInteractionId())
		}
	case *v2.Event_ProposalAccepted:
		m := p.ProposalAccepted
		st := exec(m.GetExecId())
		for _, id := range m.GetEffectIds() {
			c.effectExec[id] = m.GetExecId()
		}
		switch m.GetControlKind() {
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
			st.doneAccepted = true
			for _, id := range m.GetEffectIds() {
				if !st.settledEffects[id] {
					st.pendingEffects[id] = true
				}
			}
			if len(st.pendingEffects) == 0 {
				st.status = "completed"
			}
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
			st.status, st.failure = "failed", m.GetFailureCode()
		}
	case *v2.Event_ExecutionInterrupted:
		exec(p.ExecutionInterrupted.GetExecId()).status = "interrupted"
	default:
		return
	}
	close(c.changed)
	c.changed = make(chan struct{})
}

type e2eOutcome struct {
	key, status, tool, spoken string
	terminal                  bool
}

func (r *e2eExecState) outcome() *e2eOutcome {
	if r == nil {
		return nil
	}
	switch r.status {
	case "completed":
		o := &e2eOutcome{key: "completed", status: "completed", terminal: true, tool: "任务完成。", spoken: "后台任务完成了。"}
		if r.lastText != "" {
			o.tool = "任务完成。后台助手的回复：" + clipE2E(r.lastText, 1000)
			o.spoken = clipE2E(r.lastText, 300)
		}
		return o
	case "failed":
		return &e2eOutcome{key: "failed", status: "failed", terminal: true,
			tool: "任务没有完成（" + r.failure + "）。请告诉用户。", spoken: "后台任务没有完成。"}
	case "interrupted":
		return &e2eOutcome{key: "interrupted", status: "interrupted", terminal: true,
			tool: "任务已经停止。", spoken: "后台任务已经停止了。"}
	}
	for id, summary := range r.approvals {
		return &e2eOutcome{key: "approval:" + id, status: "waiting",
			tool:   "任务需要用户批准才能继续：" + summary + "。请告诉用户在屏幕上确认或拒绝。",
			spoken: "后台任务需要你在屏幕上确认：" + summary}
	}
	for id, q := range r.questions {
		return &e2eOutcome{key: "question:" + id, status: "waiting",
			tool:   "后台助手需要用户回答：" + q + "。请问用户，用户回答后用 run_task 转达用户的回答。",
			spoken: "后台助手想问你：" + q}
	}
	return nil
}

func (c *e2eCallObserver) watchExec(execID, toolCallID string) {
	c.mu.Lock()
	if w := c.watches[execID]; w != nil {
		prev := w.holder
		w.holder, w.until = toolCallID, time.Now().Add(c.hold)
		close(c.changed)
		c.changed = make(chan struct{})
		c.mu.Unlock()
		if prev != "" {
			c.media.ToolResult(prev, "这个任务已并入用户后来的指示，由后续结果一并告知。")
		}
		return
	}
	w := &e2eCallWatch{holder: toolCallID, until: time.Now().Add(c.hold)}
	c.watches[execID] = w
	c.mu.Unlock()
	for {
		c.mu.Lock()
		o := c.execs[execID].outcome()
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
			holder, reply, w.holder = w.holder, "任务已经开始，正在后台进行，完成后会自动告诉用户。请简短告诉用户你正在处理，不用等。", ""
		}
		if done {
			delete(c.watches, execID)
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
			c.media.TaskStatus(execID, status)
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

func e2eRecentTurns(events []*v2.Event) []realtime.Turn {
	var turns []realtime.Turn
	add := func(role, text string) {
		if text = clipE2E(text, 300); text != "" {
			turns = append(turns, realtime.Turn{Role: role, Text: text})
		}
	}
	for _, e := range events {
		switch p := e.GetPayload().(type) {
		case *v2.Event_InputAccepted:
			add("user", model.Text(p.InputAccepted.GetInput()))
		case *v2.Event_OutputDelivered:
			add("assistant", outputDeliveredText(p.OutputDelivered))
		case *v2.Event_CallTranscript:
			add(p.CallTranscript.GetRole(), e2eCallPlaybackLabel(p.CallTranscript)+p.CallTranscript.GetText())
		}
	}
	if len(turns) > 20 {
		turns = turns[len(turns)-20:]
	}
	return turns
}

func e2eCallPlaybackLabel(t *v2.CallTranscript) string {
	if t.GetRole() != "assistant" {
		return ""
	}
	switch t.GetPlayback() {
	case v2.CallTranscript_PLAYBACK_CONFIRMED:
		return "（播放已确认）"
	case v2.CallTranscript_PLAYBACK_UNVERIFIED:
		return "（播放未确认）"
	}
	return ""
}

func e2eHistoryText(events []*v2.Event) string {
	var parts []string
	for _, e := range events {
		switch p := e.GetPayload().(type) {
		case *v2.Event_InputAccepted:
			if t := model.Text(p.InputAccepted.GetInput()); t != "" {
				parts = append(parts, t)
			}
		case *v2.Event_CallTranscript:
			ct := p.CallTranscript
			who := "用户"
			if ct.GetRole() == "assistant" {
				who = "语音助手"
			}
			text := ct.GetText()
			if ct.GetInterrupted() {
				text += "……（被用户打断）"
			}
			parts = append(parts, fmt.Sprintf("[语音通话] %s%s：%s", who, e2eCallPlaybackLabel(ct), text))
		case *v2.Event_StreamEvidenceRecorded:
			f := p.StreamEvidenceRecorded
			if f.GetEvidenceVersion() == 1 && len(f.GetConfirmedSegments()) == 0 && (f.GetEndReason() == "interrupted" || f.GetEndReason() == "speech_started") {
				if !f.GetUpperUnknown() && f.PlayedThrough != nil && f.GetSampleRateHz() > 0 {
					sec := float64(f.GetPlayedThrough()) / float64(f.GetSampleRateHz())
					parts = append(parts, fmt.Sprintf("（语音回复被用户打断，已确认播放约 %.1f 秒，未播出的内容不计入对话）", sec))
				} else {
					parts = append(parts, "（语音回复被用户打断，未播出的内容不计入对话）")
				}
			}
		}
	}
	return strings.Join(parts, "\n")
}

func outputDeliveredText(m *v2.OutputDelivered) string {
	if m == nil {
		return ""
	}
	if m.GetSpeechText() != "" {
		return m.GetSpeechText()
	}
	if texts := m.GetSafetyProjection().GetTexts(); len(texts) > 0 {
		return texts[0]
	}
	if raw := m.GetParamsJson(); len(raw) > 0 {
		var body struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(raw, &body) == nil && body.Text != "" {
			return body.Text
		}
	}
	return ""
}

func clipE2E(s string, n int) string {
	s = strings.TrimSpace(s)
	if utf8.RuneCountInString(s) > n {
		return string([]rune(s)[:n]) + "……"
	}
	return s
}
