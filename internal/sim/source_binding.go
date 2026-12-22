package sim

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"unicode/utf8"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/memory"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/capability/capname"
	"yanshi/internal/model"
	"yanshi/internal/revocation"
	"yanshi/internal/runtime"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/session"
)

// checkMemorySourceBindings 把开始执行时的日志作为证据，独立核对免审命令和来源原文。
func checkMemorySourceBindings(events []*v1.Event) error {
	unapproved := map[string]bool{}
	for _, e := range events {
		for _, call := range e.GetAssistantMessage().GetToolCalls() {
			if call.GetCapability() == capname.MemorySaveCapability {
				unapproved[call.GetCallId()] = true
			}
		}
		delete(unapproved, e.GetApprovalRequested().GetCallId())
	}
	if len(unapproved) == 0 {
		return nil
	}
	st := &session.State{}
	for _, e := range events {
		started := e.GetToolCallStarted()
		if started != nil && unapproved[started.GetCallId()] && started.GetNodeId() == "" && st.MemoryWriteTainted() {
			r := st.Run(started.GetRunId())
			if r == nil {
				return fmt.Errorf("invariant: unknown run for memory write %s", started.GetCallId())
			}
			c := r.PendingCall()
			if c == nil || c.Call.GetCallId() != started.GetCallId() || started.GetSourceBindingSha256() == "" {
				return fmt.Errorf("invariant: unapproved tainted memory write %s has no binding", started.GetCallId())
			}
			binding := c.Call.GetSourceBinding()
			seq := binding.GetEventSeq()
			if seq == 0 || seq >= e.GetSeq() || seq > c.SourceConsumedSeq || binding.GetRuleVersion() != decisionstep.SourceRuleVersion {
				return fmt.Errorf("invariant: unapproved memory write %s has invalid source or watermark", started.GetCallId())
			}
			delegated := ""
			if p := st.Created.GetParent(); p != nil {
				delegated = session.DelegatedInputID(p.GetCallId())
			}
			source, _ := decisionstep.DirectSourceText(events[seq-1], r.ID, delegated)
			params, ok := decisionstep.ParseSourceWriteParams([]byte(c.Call.GetSourceBoundArgumentsJson()))
			original, originalOK := decisionstep.ParseSourceWriteParams([]byte(c.Call.GetArgumentsJson()))
			if !ok || !originalOK || params.Category != original.Category || !slices.ContainsFunc(source, func(s decisionstep.SourceText) bool {
				return s.Selector == binding.GetSelector() && s.Text == params.Content &&
					fmt.Sprintf("%x", sha256.Sum256([]byte(s.Text))) == binding.GetSourceSha256()
			}) {
				return fmt.Errorf("invariant: unapproved memory write %s has different source or parameters", started.GetCallId())
			}
		}
		if err := st.Apply(e); err != nil {
			return err
		}
	}
	return nil
}

type sourceBindingFaultMode int

const (
	sourceBindingForgery sourceBindingFaultMode = iota
	sourceBindingCrossRun
	sourceBindingParamChange
	sourceBindingTakeover
	sourceBindingWithdrawal
	sourceBindingFaultCount
)

type sourceBindingProbe struct {
	mode                  sourceBindingFaultMode
	sessionID, runID      string
	businessLine, endUser string
	inputID, callID       string
	workerSlot            int
	attempt               uint32
	injected, tookOver    bool
}

type sourceBindingDecider struct {
	runtime.ExecutionDecider
	world *World
}

type sourceBindingProbeModel string

func (m sourceBindingProbeModel) Generate(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
	return &model.Response{Model: "sim/m", ToolCalls: []*v1.ToolCall{{Capability: capname.MemorySaveCapability, ArgumentsJson: string(m)}}}, nil
}

func (d sourceBindingDecider) DecideExecution(ctx context.Context, step decisionstep.Step, plan decisionstep.Plan, onDelta func(model.Delta)) (*decisionstep.Result, error) {
	w := d.world
	if w.faults && w.sourceBinding == nil && w.sourceBindingRNG.Float64() < 0.25 &&
		slices.ContainsFunc(plan.Request.Tools, func(tool model.ToolSpec) bool { return tool.Name == capname.MemorySaveCapability }) {
		result, err := w.proposeSourceBindingFault(ctx, step, plan, onDelta)
		if result != nil || err != nil {
			return result, err
		}
	}
	return d.ExecutionDecider.DecideExecution(ctx, step, plan, onDelta)
}

// 从正在运行的 World 选择本人直接输入，交给真实 stdloop 附绑定，再在返回到 Worker 之前注入参数故障。
func (w *World) proposeSourceBindingFault(ctx context.Context, step decisionstep.Step, plan decisionstep.Plan,
	onDelta func(model.Delta)) (*decisionstep.Result, error) {
	var source decisionstep.SourceText
	var inputID string
	for _, e := range step.Request.GetNewFacts() {
		texts, id := decisionstep.DirectSourceText(e, step.RunID, step.DelegatedInputID)
		for _, text := range texts {
			if source.EventSeq != 0 {
				return nil, nil
			}
			source, inputID = text, id
		}
	}
	if inputID == "" || utf8.RuneCountInString(source.Text) > memory.MaxContentRunes {
		return nil, nil
	}
	st, err := w.store.Load(ctx, step.Request.GetSessionId())
	if err != nil {
		return nil, err
	}
	if !st.MemoryWriteTainted() {
		return nil, nil
	}

	mode := sourceBindingFaultMode(w.sourceBindingRNG.IntN(int(sourceBindingFaultCount)))
	var previous decisionstep.SourceText
	if mode == sourceBindingCrossRun {
		for _, e := range st.History {
			req := e.GetRunRequested()
			if req.GetRunId() == step.RunID {
				continue
			}
			texts, _ := decisionstep.DirectSourceText(e, req.GetRunId(), step.DelegatedInputID)
			for _, text := range texts {
				if utf8.RuneCountInString(text.Text) <= memory.MaxContentRunes {
					previous = text
				}
			}
		}
		if previous.EventSeq == 0 {
			return nil, nil
		}
	}

	params := decisionstep.SourceWriteParams{Category: "preference", Content: source.Text}
	raw, _ := json.Marshal(params)
	// 探针只替换此处的模型响应，原步骤仍保留 L0 发给标准循环的句柄。
	step.Model = sourceBindingProbeModel(raw)
	result, err := (stdloop.Loop{}).DecideExecution(ctx, step, plan, onDelta)
	if err != nil {
		return nil, err
	}
	call := result.Response.ToolCalls[0]
	binding := call.GetSourceBinding()
	if binding == nil {
		return nil, nil
	}
	switch mode {
	case sourceBindingForgery:
		binding.SourceSha256 = "forged"
		w.Stats.SourceBindingForgeries++
	case sourceBindingCrossRun:
		// 摘要和命令都与旧 Run 原文一致，单独检验跨 Run 边界。
		binding.EventSeq, binding.Selector = previous.EventSeq, previous.Selector
		binding.SourceSha256 = fmt.Sprintf("%x", sha256.Sum256([]byte(previous.Text)))
		params.Content = previous.Text
		raw, _ := json.Marshal(params)
		call.SourceBoundArgumentsJson = string(raw)
		w.Stats.SourceBindingCrossRuns++
	case sourceBindingParamChange:
		params.Content += " 改写"
		raw, _ := json.Marshal(params)
		call.SourceBoundArgumentsJson = string(raw)
		w.Stats.SourceBindingParamChanges++
	}
	w.sourceBinding = &sourceBindingProbe{mode: mode, sessionID: st.SessionID, runID: step.RunID,
		inputID: inputID, businessLine: st.Created.GetBusinessLine(), endUser: st.Created.GetEndUser()}
	w.tracef("source binding probe %d %s/%s", mode, st.SessionID, step.RunID)
	return result, nil
}

func (w *World) recordSourceBindingStart(sid string, started *v1.ToolCallStarted) {
	p := w.sourceBinding
	if p == nil || sid != p.sessionID || started.GetRunId() != p.runID || started.GetSourceBindingSha256() == "" {
		return
	}
	if p.callID == "" {
		p.callID, p.attempt, p.workerSlot = started.GetCallId(), started.GetAttempt(), w.current
	}
	if p.mode == sourceBindingTakeover && p.injected && !p.tookOver && started.GetCallId() == p.callID && started.GetAttempt() > p.attempt {
		p.tookOver = true
		w.Stats.SourceBindingTakeovers++
	}
}

// 在追加 Started 的那一步之后注入，确保写入还没有执行，且故障命中已经固化的绑定。
func (w *World) faultStartedSourceBinding(slot int) error {
	p := w.sourceBinding
	if !w.faults || p == nil || p.callID == "" || p.injected || slot != p.workerSlot {
		return nil
	}
	switch p.mode {
	case sourceBindingTakeover:
		p.injected = true
		w.stopWorker(slot)
	case sourceBindingWithdrawal:
		now := w.clock.Now()
		_, err := w.stores.Revocations.Revoke(context.Background(), revocation.Record{
			Key:           revocation.Key{BusinessLine: p.businessLine, EndUser: p.endUser, Kind: "input", ID: p.inputID},
			MinValidEpoch: 1, RevokedAt: now, UpdatedAt: now, SessionID: p.sessionID,
		})
		if err != nil {
			return err
		}
		p.injected = true
		w.Stats.SourceBindingWithdrawals++
		w.tracef("source binding withdrawn %s/%s", p.sessionID, p.callID)
	}
	return nil
}

func (w *World) checkWithdrawnSourceBinding(sid string, events []*v1.Event) error {
	p := w.sourceBinding
	if p == nil || sid != p.sessionID || p.mode != sourceBindingWithdrawal || !p.injected {
		return nil
	}
	for _, e := range events {
		if result := e.GetToolResult(); result.GetCallId() == p.callID && !result.GetIsError() {
			return fmt.Errorf("invariant: memory write %s succeeded after source withdrawal", p.callID)
		}
	}
	return nil
}
