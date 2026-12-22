package sim

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
	"yanshi/internal/agent/card"
	"yanshi/internal/capability/capname"
	"yanshi/internal/delegation"
	"yanshi/internal/eventlog"
	"yanshi/internal/feed"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/outbox"
	"yanshi/internal/runtime"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/schedule"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

type simRunCall struct{ run, call string }

// simSessionCache 缓存单个 Session 已校验的日志前缀与投影状态，避免 CheckInvariants 每 tick 重复全量回放。
// 收敛时 quiesce 会清空 w.invCache，保证每个种子结束前仍执行一次无缓存的 seq=0 全量核对。
type simSessionCache struct {
	syncedGen  uint64
	changedGen uint64
	seq        uint64
	events     []*v1.Event
	state      session.State

	expectedEnvelopes map[string]outbox.Envelope
	workerOf          map[string]string
	requestedRuns     int
	inputs            map[string]*v1.Event
	badArgs           map[simRunCall]bool
	badPrecheck       map[simRunCall]bool
	unapprovedMem     map[string]bool

	endUser          string
	businessLine     string
	committedTokens  uint64
	questions        map[string]bool
	pendingModerated *v1.Event

	bg          map[string]bool
	bgSettled   map[string]bool
	bgDeadlines map[string]time.Time

	schedPlans        map[string]*schedule.Plan
	schedNext         map[string]time.Time
	schedInputs       map[string]bool
	schedActive       bool
	schedClosed       bool
	pendingSchedFired *v1.Event

	loopTurns   map[string]int
	loopBlocked map[string]bool
	loopEnded   map[string]bool
}

func newSimSessionCache() *simSessionCache {
	return &simSessionCache{
		expectedEnvelopes: map[string]outbox.Envelope{},
		workerOf:          map[string]string{},
		inputs:            map[string]*v1.Event{},
		badArgs:           map[simRunCall]bool{},
		badPrecheck:       map[simRunCall]bool{},
		unapprovedMem:     map[string]bool{},
		questions:         map[string]bool{},
		bg:                map[string]bool{},
		bgSettled:         map[string]bool{},
		bgDeadlines:       map[string]time.Time{},
		schedPlans:        map[string]*schedule.Plan{},
		schedNext:         map[string]time.Time{},
		schedInputs:       map[string]bool{},
		loopTurns:         map[string]int{},
		loopBlocked:       map[string]bool{},
		loopEnded:         map[string]bool{},
	}
}

// syncSessionCache 将 sid 的缓存推进到最新日志尾部，并在单遍遍历中完成全部只依赖日志的事件级不变量检查。
// 当 w.invGen > 0 且本轮已完成同步时直接命中缓存，避免同一 CheckInvariants 内重复读日志。
func (w *World) syncSessionCache(ctx context.Context, sid string) (*simSessionCache, error) {
	if w.invCache == nil {
		w.invCache = map[string]*simSessionCache{}
	}
	c := w.invCache[sid]
	if c != nil && w.invSyncing && c.syncedGen == w.invGen {
		return c, nil
	}

	var delta []*v1.Event
	var err error
	if c == nil || c.seq == 0 {
		delta, err = eventlog.ReadAll(ctx, w.log, sid, 0)
		if err != nil {
			return nil, err
		}
		if len(delta) == 0 {
			if c == nil {
				c = newSimSessionCache()
				w.invCache[sid] = c
			}
			c.syncedGen = w.invGen
			return c, nil
		}
		c = newSimSessionCache()
		w.invCache[sid] = c
	} else {
		// 用 seq-1 做 O(1) 探测：若日志已被 Janitor 删除或重建，首元素不再等于 c.seq。
		tail, err := eventlog.ReadAll(ctx, w.log, sid, c.seq-1)
		if err != nil {
			return nil, err
		}
		if len(tail) == 0 || tail[0].GetSeq() != c.seq {
			delete(w.invCache, sid)
			delta, err = eventlog.ReadAll(ctx, w.log, sid, 0)
			if err != nil {
				return nil, err
			}
			c = newSimSessionCache()
			w.invCache[sid] = c
			if len(delta) == 0 {
				c.syncedGen = w.invGen
				return c, nil
			}
		} else if len(tail) == 1 {
			c.syncedGen = w.invGen
			return c, nil
		} else {
			delta = tail[1:]
		}
	}

	if err := w.applyInvariantDelta(sid, c, delta); err != nil {
		// 中途失败时丢弃可能处于半更新状态的缓存，避免后续调用复用脏状态。
		delete(w.invCache, sid)
		return nil, err
	}
	c.syncedGen = w.invGen
	c.changedGen = w.invGen
	return c, nil
}

func (w *World) applyInvariantDelta(sid string, c *simSessionCache, delta []*v1.Event) error {
	for _, e := range delta {
		c.events = append(c.events, e)

		// Apply 前检查：依赖事件应用前的投影状态。
		if env := session.SelectEnvelope(&c.state, e); env != nil {
			c.expectedEnvelopes[env.EnvelopeID] = *env
		}
		if err := c.checkInteractiveWorkerEvent(e); err != nil {
			return fmt.Errorf("invariant: %s: %w", sid, err)
		}
		if w.opts.Redo {
			if err := c.checkRedoEvent(e); err != nil {
				return fmt.Errorf("invariant: %s: %w", sid, err)
			}
		}
		if err := c.checkMemorySourceBindingEvent(e); err != nil {
			return fmt.Errorf("%s: %w", sid, err)
		}

		// 投影推进。
		if err := c.state.Apply(e); err != nil {
			return fmt.Errorf("invariant: log of %s is invalid: %w", sid, err)
		}
		c.seq = e.GetSeq()

		// Apply 后检查。
		if termID := e.GetRunCompleted().GetRunId() + e.GetRunFailed().GetRunId() + e.GetRunInterrupted().GetRunId(); termID != "" {
			if r := c.state.Run(termID); r != nil && r.Status == session.RunCompleted && r.PendingCall() != nil {
				return fmt.Errorf("invariant: run %s completed with pending call", r.ID)
			}
		}
		if nodeID := e.GetToolCallStarted().GetNodeId(); delegation.IsNode(nodeID) {
			child := delegation.ChildSession(nodeID)
			if _, ok := w.parentOf[child]; !ok {
				w.parentOf[child] = sid
				w.children = append(w.children, child)
			}
		}
		if e.GetRunRequested() != nil {
			c.requestedRuns++
		}
		if d := e.GetDecisionMade(); d != nil && !d.GetShadow() {
			return fmt.Errorf("invariant: decision %s/%s in %s is not in shadow mode", d.GetKind(), d.GetSubject(), sid)
		}
		if e.GetRunFailed().GetReason() == errDirectoryDown.Error() {
			return fmt.Errorf("invariant: run %s failed on a transient directory error", e.GetRunFailed().GetRunId())
		}
		inputID := e.GetRunRequested().GetInputId() + e.GetSteered().GetInputId() + e.GetToolResult().GetInputId()
		if inputID != "" {
			if c.inputs[inputID] != nil {
				return fmt.Errorf("invariant: input %s applied twice in %s", inputID, sid)
			}
			c.inputs[inputID] = e
		}
		if a := nodesdk.CardActionOf(e); a != nil {
			if inputID != card.InputID(a) || a.GetLabel() == "" {
				return fmt.Errorf("invariant: card action %s/%s at seq %d in %s has input id %q, label %q", a.GetCallId(), a.GetAction(), e.GetSeq(), sid, inputID, a.GetLabel())
			}
		}
		if err := c.checkInvalidArgsEvent(sid, e); err != nil {
			return err
		}
		if err := c.checkMemoryPrecheckEvent(sid, e); err != nil {
			return err
		}
		c.recordUsageEvent(e)
		if err := w.checkModerationEvent(sid, c, e); err != nil {
			return err
		}
		if err := c.checkBackgroundEvent(sid, e); err != nil {
			return err
		}
		if err := c.checkScheduleEvent(sid, e); err != nil {
			return err
		}
		if w.opts.ExternalLoop {
			if err := c.checkLoopEvent(sid, e); err != nil {
				return err
			}
		}
	}

	if c.pendingSchedFired != nil {
		return fmt.Errorf("invariant: invalid firing %s/%s", sid, c.pendingSchedFired.GetScheduleFired().GetScheduleId())
	}
	if c.pendingModerated != nil {
		return fmt.Errorf("invariant: ContentModerated in %s at seq %d is not followed by the refusal", sid, c.pendingModerated.GetSeq())
	}
	if a := c.state.Active(); a != nil && a.Status == session.RunCompleted && a.PendingCall() != nil {
		return fmt.Errorf("invariant: run %s completed with pending call", a.ID)
	}
	if len(c.state.Runs) > session.KeepRuns+1 {
		return fmt.Errorf("invariant: %s keeps %d runs in full, limit %d", sid, len(c.state.Runs), session.KeepRuns+1)
	}
	if len(c.state.Summaries()) != c.requestedRuns {
		return fmt.Errorf("invariant: %s summarizes %d runs, log has %d", sid, len(c.state.Summaries()), c.requestedRuns)
	}
	for id, due := range c.schedNext {
		if !c.state.Schedules[id].NextDue.Equal(due) {
			return fmt.Errorf("invariant: schedule projection %s/%s", sid, id)
		}
	}
	if previous := w.observedRuns[sid]; c.requestedRuns > previous {
		if w.observedRuns == nil {
			w.observedRuns = map[string]int{}
		}
		w.Stats.Runs += c.requestedRuns - previous
		w.observedRuns[sid] = c.requestedRuns
	}
	return nil
}

func (c *simSessionCache) checkInteractiveWorkerEvent(e *v1.Event) error {
	var runID string
	var attempt uint32
	switch p := e.GetPayload().(type) {
	case *v1.Event_AttemptStarted:
		c.workerOf[attemptKey(p.AttemptStarted.GetRunId(), p.AttemptStarted.GetAttempt())] = p.AttemptStarted.GetWorkerId()
	case *v1.Event_AssistantMessage:
		runID, attempt = p.AssistantMessage.GetRunId(), p.AssistantMessage.GetAttempt()
	case *v1.Event_ContextCompacted:
		runID, attempt = p.ContextCompacted.GetRunId(), p.ContextCompacted.GetAttempt()
	}
	if wk := c.workerOf[attemptKey(runID, attempt)]; runID != "" && strings.HasPrefix(wk, interactiveWorker) &&
		c.state.WorkClass().Priority < workqueue.Interactive {
		return fmt.Errorf("interactive worker %s called the model for long run %s (seq %d)", wk, runID, e.GetSeq())
	}
	return nil
}

func (c *simSessionCache) checkRedoEvent(e *v1.Event) error {
	if m := e.GetRunRequested(); m.GetRedoOf() != "" {
		if reason := c.state.RedoBlocker(m.GetRedoOf()); reason != "" {
			return fmt.Errorf("redo %s accepted despite %s", m.GetRunId(), reason)
		}
	}
	if a := nodesdk.CardActionOf(e); a != nil && c.state.SupersededCardCalls[a.GetCallId()] {
		return fmt.Errorf("superseded card action accepted at %d", e.GetSeq())
	}
	for _, b := range e.GetToolResult().GetContent() {
		if a := b.GetCardAction(); a != nil && c.state.SupersededCardCalls[a.GetCallId()] {
			return fmt.Errorf("superseded card action in answer at %d", e.GetSeq())
		}
	}
	return nil
}

func (c *simSessionCache) checkMemorySourceBindingEvent(e *v1.Event) error {
	for _, call := range e.GetAssistantMessage().GetToolCalls() {
		if call.GetCapability() == capname.MemorySaveCapability {
			c.unapprovedMem[call.GetCallId()] = true
		}
	}
	delete(c.unapprovedMem, e.GetApprovalRequested().GetCallId())
	started := e.GetToolCallStarted()
	if started == nil || !c.unapprovedMem[started.GetCallId()] || started.GetNodeId() != "" || !c.state.MemoryWriteTainted() {
		return nil
	}
	r := c.state.Run(started.GetRunId())
	if r == nil {
		return fmt.Errorf("invariant: unknown run for memory write %s", started.GetCallId())
	}
	pc := r.PendingCall()
	if pc == nil || pc.Call.GetCallId() != started.GetCallId() || started.GetSourceBindingSha256() == "" {
		return fmt.Errorf("invariant: unapproved tainted memory write %s has no binding", started.GetCallId())
	}
	binding := pc.Call.GetSourceBinding()
	seq := binding.GetEventSeq()
	if seq == 0 || seq >= e.GetSeq() || seq > pc.SourceConsumedSeq || binding.GetRuleVersion() != decisionstep.SourceRuleVersion {
		return fmt.Errorf("invariant: unapproved memory write %s has invalid source or watermark", started.GetCallId())
	}
	delegated := ""
	if p := c.state.Created.GetParent(); p != nil {
		delegated = session.DelegatedInputID(p.GetCallId())
	}
	source, _ := decisionstep.DirectSourceText(c.events[seq-1], r.ID, delegated)
	params, ok := decisionstep.ParseSourceWriteParams([]byte(pc.Call.GetSourceBoundArgumentsJson()))
	original, originalOK := decisionstep.ParseSourceWriteParams([]byte(pc.Call.GetArgumentsJson()))
	if !ok || !originalOK || params.Category != original.Category || !slices.ContainsFunc(source, func(s decisionstep.SourceText) bool {
		return s.Selector == binding.GetSelector() && s.Text == params.Content &&
			fmt.Sprintf("%x", sha256.Sum256([]byte(s.Text))) == binding.GetSourceSha256()
	}) {
		return fmt.Errorf("invariant: unapproved memory write %s has different source or parameters", started.GetCallId())
	}
	return nil
}

func (c *simSessionCache) checkInvalidArgsEvent(sid string, e *v1.Event) error {
	if m := e.GetAssistantMessage(); m != nil {
		for _, tc := range m.GetToolCalls() {
			if !validObject(tc.GetArgumentsJson()) {
				c.badArgs[simRunCall{m.GetRunId(), tc.GetCallId()}] = true
			}
		}
	}
	switch {
	case c.badArgs[simRunCall{e.GetApprovalRequested().GetRunId(), e.GetApprovalRequested().GetCallId()}]:
		return fmt.Errorf("invariant: %s requested approval for call %s with invalid arguments", sid, e.GetApprovalRequested().GetCallId())
	case c.badArgs[simRunCall{e.GetToolCallStarted().GetRunId(), e.GetToolCallStarted().GetCallId()}]:
		return fmt.Errorf("invariant: %s started call %s with invalid arguments", sid, e.GetToolCallStarted().GetCallId())
	case c.badArgs[simRunCall{e.GetToolResult().GetRunId(), e.GetToolResult().GetCallId()}] && !e.GetToolResult().GetIsError():
		return fmt.Errorf("invariant: %s call %s with invalid arguments has a successful result", sid, e.GetToolResult().GetCallId())
	}
	return nil
}

func (c *simSessionCache) checkMemoryPrecheckEvent(sid string, e *v1.Event) error {
	if m := e.GetAssistantMessage(); m != nil {
		for _, tc := range m.GetToolCalls() {
			if memoryPrecheckCall(tc) {
				c.badPrecheck[simRunCall{m.GetRunId(), tc.GetCallId()}] = true
			}
		}
	}
	switch {
	case c.badPrecheck[simRunCall{e.GetApprovalRequested().GetRunId(), e.GetApprovalRequested().GetCallId()}]:
		return fmt.Errorf("invariant: %s requested approval for memory call %s rejected by precheck", sid, e.GetApprovalRequested().GetCallId())
	case c.badPrecheck[simRunCall{e.GetToolCallStarted().GetRunId(), e.GetToolCallStarted().GetCallId()}]:
		return fmt.Errorf("invariant: %s started memory call %s rejected by precheck", sid, e.GetToolCallStarted().GetCallId())
	case c.badPrecheck[simRunCall{e.GetToolResult().GetRunId(), e.GetToolResult().GetCallId()}] && !e.GetToolResult().GetIsError():
		return fmt.Errorf("invariant: %s memory call %s rejected by precheck has a successful result", sid, e.GetToolResult().GetCallId())
	}
	return nil
}

func (c *simSessionCache) recordUsageEvent(e *v1.Event) {
	var u *v1.Usage
	switch p := e.GetPayload().(type) {
	case *v1.Event_SessionCreated:
		c.endUser = p.SessionCreated.GetEndUser()
	case *v1.Event_AssistantMessage:
		u = p.AssistantMessage.GetUsage()
	case *v1.Event_ContextCompacted:
		u = p.ContextCompacted.GetUsage()
	}
	c.committedTokens += u.GetInputTokens() + u.GetOutputTokens()
}

func (w *World) checkModerationEvent(sid string, c *simSessionCache, e *v1.Event) error {
	if c.pendingModerated != nil {
		next := e.GetAssistantMessage()
		if next == nil || model.Text(next.GetContent()) != moderation.Refusal || len(next.GetToolCalls()) > 0 {
			return fmt.Errorf("invariant: ContentModerated in %s at seq %d is not followed by the refusal", sid, c.pendingModerated.GetSeq())
		}
		c.pendingModerated = nil
	}
	switch p := e.GetPayload().(type) {
	case *v1.Event_SessionCreated:
		c.businessLine = p.SessionCreated.GetBusinessLine()
	case *v1.Event_ScheduleCreated:
		if w.blocked(moderation.ForInput(c.businessLine, sid, p.ScheduleCreated.GetInput()).Text) {
			return fmt.Errorf("invariant: blocked schedule reached log of %s at seq %d", sid, e.GetSeq())
		}
	case *v1.Event_RunRequested:
		if w.blocked(moderation.ForInput(c.businessLine, sid, p.RunRequested.GetInput()).Text) {
			return fmt.Errorf("invariant: blocked input reached the log of %s at seq %d", sid, e.GetSeq())
		}
	case *v1.Event_Steered:
		if w.blocked(moderation.ForInput(c.businessLine, sid, p.Steered.GetInput()).Text) {
			return fmt.Errorf("invariant: blocked steer reached the log of %s at seq %d", sid, e.GetSeq())
		}
	case *v1.Event_AssistantMessage:
		for _, call := range p.AssistantMessage.GetToolCalls() {
			if call.GetCapability() == capname.AskUserCapability {
				c.questions[call.GetCallId()] = true
			}
		}
		if w.blocked(runtime.ModerationText(p.AssistantMessage)) {
			return fmt.Errorf("invariant: blocked output reached the log of %s at seq %d", sid, e.GetSeq())
		}
	case *v1.Event_CallTranscript:
		if w.blocked(p.CallTranscript.GetText()) {
			return fmt.Errorf("invariant: blocked call transcript reached the log of %s at seq %d", sid, e.GetSeq())
		}
	case *v1.Event_ToolResult:
		r := p.ToolResult
		if content := r.GetContent(); c.questions[r.GetCallId()] && r.GetAttempt() == 0 && !r.GetIsError() && len(content) != 0 {
			req := moderation.ForAnswerOutput(c.businessLine, sid, content[0].GetText().GetText())
			if w.blocked(req.Text) {
				return fmt.Errorf("invariant: blocked answer reached log of %s at seq %d", sid, e.GetSeq())
			}
		}
		if r.GetAttested() {
			if err := w.checkAttested(sid, e); err != nil {
				return err
			}
		}
	case *v1.Event_ContentModerated:
		c.pendingModerated = e
	}
	return nil
}

func (c *simSessionCache) checkBackgroundEvent(sid string, e *v1.Event) error {
	if s := e.GetToolCallStarted(); s.GetNodeId() != "" && s.GetDeadline() != nil {
		c.bgDeadlines[s.GetCallId()] = s.GetDeadline().AsTime()
	}
	if r := e.GetToolResult(); r != nil {
		if c.bg[r.GetCallId()] {
			return fmt.Errorf("invariant: call %s in %s has a result after it went to the background (seq %d)", r.GetCallId(), sid, e.GetSeq())
		}
		if b := r.GetBackgrounded(); b != nil {
			if c.state.Created.GetParent() != nil {
				return fmt.Errorf("invariant: delegated session %s backgrounded call %s", sid, r.GetCallId())
			}
			if delegation.IsNode(b.GetNodeId()) && !b.GetDeadline().AsTime().Equal(c.bgDeadlines[r.GetCallId()]) {
				return fmt.Errorf("invariant: background delegation %s in %s moved its deadline from %s to %s", r.GetCallId(), sid,
					c.bgDeadlines[r.GetCallId()], b.GetDeadline().AsTime())
			}
			c.bg[r.GetCallId()] = true
		}
	}
	id := ""
	if r := nodesdk.BackgroundResultOf(e); r != nil {
		id = r.GetCallId()
	}
	if cancel := e.GetBackgroundCancelled(); cancel != nil {
		id = cancel.GetCallId()
	}
	if id == "" {
		return nil
	}
	if !c.bg[id] || c.bgSettled[id] {
		return fmt.Errorf("invariant: background call %s in %s settled twice or without going to the background (seq %d)", id, sid, e.GetSeq())
	}
	c.bgSettled[id] = true
	return nil
}

func (c *simSessionCache) checkScheduleEvent(sid string, e *v1.Event) error {
	if c.pendingSchedFired != nil {
		m := c.pendingSchedFired.GetScheduleFired()
		id, due := m.GetScheduleId(), m.GetDueAt().AsTime()
		r := e.GetRunRequested()
		inputID := session.ScheduleInputID(id, due)
		if r.GetSchedule().GetScheduleId() != id || !r.GetSchedule().GetDueAt().AsTime().Equal(due) || r.GetRunId() != m.GetRunId() || r.GetInputId() != inputID || c.schedInputs[inputID] {
			return fmt.Errorf("invariant: unpaired or duplicate schedule %s/%s", sid, id)
		}
		c.schedInputs[inputID] = true
		c.schedNext[id], _ = c.schedPlans[id].Next(due)
		if !c.schedNext[id].Equal(simScheduleTime(m.GetNextDue())) {
			return fmt.Errorf("invariant: firing next_due %s/%s", sid, id)
		}
		c.pendingSchedFired = nil
	}
	if m := e.GetScheduleCreated(); m != nil {
		p, err := schedule.Compile(schedule.Spec{At: m.GetAt(), RRule: m.GetRrule(), TimeZone: m.GetTimeZone(), Until: simScheduleTime(m.GetUntil())}, m.GetStart().AsTime())
		if err != nil {
			return err
		}
		c.schedPlans[m.GetScheduleId()] = p
		c.schedNext[m.GetScheduleId()], _ = p.Next(p.Start())
	}
	if m := e.GetScheduleCancelled(); m != nil {
		c.schedNext[m.GetScheduleId()] = time.Time{}
	}
	if m := e.GetScheduleFired(); m != nil {
		id, due := m.GetScheduleId(), m.GetDueAt().AsTime()
		if c.schedClosed || c.schedActive || c.schedNext[id].IsZero() || !c.schedNext[id].Equal(due) {
			return fmt.Errorf("invariant: invalid firing %s/%s", sid, id)
		}
		c.pendingSchedFired = e
	}
	if m := e.GetScheduleSkipped(); m != nil {
		id := m.GetScheduleId()
		if c.schedNext[id].IsZero() || !c.schedNext[id].Equal(m.GetFirstDue().AsTime()) || m.GetCount() == 0 {
			return fmt.Errorf("invariant: skipped gap %s/%s", sid, id)
		}
		last := time.Time{}
		for n := uint32(0); n < m.GetCount(); n++ {
			last = c.schedNext[id]
			if last.IsZero() || last.After(e.GetTime().AsTime()) {
				return fmt.Errorf("invariant: skipped future occurrence %s/%s", sid, id)
			}
			c.schedNext[id], _ = c.schedPlans[id].Next(last)
		}
		if !last.Equal(m.GetLastDue().AsTime()) || (c.schedClosed != (m.GetReason() == "closed")) {
			return fmt.Errorf("invariant: skipped range %s/%s", sid, id)
		}
		if c.schedClosed {
			c.schedNext[id] = time.Time{}
		}
		if !c.schedNext[id].Equal(simScheduleTime(m.GetNextDue())) {
			return fmt.Errorf("invariant: skipped next_due %s/%s", sid, id)
		}
	}
	if e.GetRunRequested() != nil {
		c.schedActive = true
	}
	if e.GetRunCompleted() != nil || e.GetRunFailed() != nil || e.GetRunInterrupted() != nil {
		c.schedActive = false
	}
	if e.GetSessionClosed() != nil {
		c.schedClosed = true
	}
	return nil
}

func (c *simSessionCache) checkLoopEvent(sid string, e *v1.Event) error {
	if pm := feed.Public(e).GetAssistantMessage(); len(pm.GetLoopState()) > 0 || pm.GetLoopStateVersion() != "" {
		return fmt.Errorf("invariant: %s: loop state of seq %d in the public feed", sid, e.GetSeq())
	}
	if cm := e.GetContentModerated(); cm != nil && cm.GetStage() == string(moderation.Output) {
		c.loopBlocked[cm.GetRunId()] = true
		return nil
	}
	m := e.GetAssistantMessage()
	if m == nil {
		return nil
	}
	run := m.GetRunId()
	if m.GetModel() != simLoopModel {
		return fmt.Errorf("invariant: %s: reply at %d recorded as %q", sid, e.GetSeq(), m.GetModel())
	}
	if c.loopEnded[run] {
		return fmt.Errorf("invariant: %s: run %s has a reply at %d after a blocked one", sid, run, e.GetSeq())
	}
	if c.loopBlocked[run] {
		if len(m.GetLoopState()) > 0 || m.GetLoopStateVersion() != "" || len(m.GetToolCalls()) > 0 {
			return fmt.Errorf("invariant: %s: blocked reply at %d kept loop state or calls", sid, e.GetSeq())
		}
		c.loopEnded[run] = true
		return nil
	}
	c.loopTurns[run]++
	got, k, ok := parseLoopState(m.GetLoopState())
	if !ok || got != run || k != c.loopTurns[run] || m.GetLoopStateVersion() != fmt.Sprintf("v%d", k) {
		return fmt.Errorf("invariant: %s: reply %d of run %s at seq %d carries state %.40q/%s",
			sid, c.loopTurns[run], run, e.GetSeq(), m.GetLoopState(), m.GetLoopStateVersion())
	}
	return nil
}
