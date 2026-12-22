package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/callhistory"
	"yanshi/internal/agent/capture"
	"yanshi/internal/agent/card"
	"yanshi/internal/capability"
	"yanshi/internal/effect"
	"yanshi/internal/feed"
	"yanshi/internal/inputindex"
	"yanshi/internal/model"
	"yanshi/internal/model/openaicompat"
	"yanshi/internal/replay"
	"yanshi/internal/runtime"
	"yanshi/internal/session"
)

type replayObservation struct {
	InputReceipts, Waiting, Invalidated, EffectAxes, PublicFeed, ModelRequest []byte
	OutboxIDs                                                                 []string
	Dispatch                                                                  map[string]string
	Incomparable                                                              []replay.Difference
}

func (o replayObservation) bytes() map[replay.Difference][]byte {
	// 长度前缀使任意 ID 序列均可无歧义比较。
	var ids []byte
	for _, id := range o.OutboxIDs {
		ids = binary.AppendUvarint(ids, uint64(len(id)))
		ids = append(ids, id...)
	}
	return map[replay.Difference][]byte{
		replay.InputReceipts: o.InputReceipts, replay.Waiting: o.Waiting, replay.Invalidated: o.Invalidated,
		replay.EffectAxes: o.EffectAxes, replay.PublicFeed: o.PublicFeed, replay.ModelRequest: o.ModelRequest, replay.OutboxIDs: ids,
	}
}

// ledgerFacts 是在同一日志水位采集的可选只读证据。
type ledgerFacts struct {
	ThroughSeq uint64                  `json:"through_seq"`
	Effects    map[string]ledgerEffect `json:"effects"`
}

type ledgerEffect struct {
	Plan           *dispatchPlanFacts `json:"plan,omitempty"`
	Approval       string             `json:"approval,omitempty"`
	ReconcileUntil time.Time          `json:"reconcile_until,omitempty"`
}

// 布尔字段缺失表示无法推导，区别于显式的 false。
type dispatchPlanFacts struct {
	Bound                *bool `json:"bound"`
	AllowWithoutApproval *bool `json:"allow_without_approval"`
	RequiresApproval     *bool `json:"requires_approval"`
}

func (f ledgerEffect) stage(initial func(effect.DispatchPlan) effect.DispatchStage) (effect.DispatchStage, error) {
	if f.Approval != "" && f.Approval != "none" && f.Approval != "verified" {
		return "", errors.New("invalid recorded approval evidence")
	}
	p := f.Plan
	if p == nil || p.Bound == nil || p.AllowWithoutApproval == nil || p.RequiresApproval == nil || f.Approval == "" {
		return "", nil
	}
	stage := initial(effect.DispatchPlan{
		Bound: *p.Bound, AllowWithoutApproval: *p.AllowWithoutApproval, RequiresApproval: *p.RequiresApproval,
	})
	if f.Approval == "verified" {
		// 证据在采集时已核验，按本构建的状态机判断是否还需推进审批。
		if next, err := effect.ApproveDispatchStage(stage); err == nil {
			stage = next
		}
	}
	return stage, nil
}

func validStage(stage string) bool {
	switch effect.DispatchStage(stage) {
	case effect.Planned, effect.AwaitingApproval, effect.Ready, effect.DispatchStarted:
		return true
	default:
		return false
	}
}

type waitingEntry struct {
	Kind      string
	Reason    string
	Deadline  time.Time
	EffectIDs []string
}

type invalidatedEntries struct {
	Runs, CardCalls, Schedules, Summaries map[string]bool
	Interactions                          map[string]string
}

func observeProjection(st *session.State, events []*v1.Event, ledger *ledgerFacts, initialStage func(effect.DispatchPlan) effect.DispatchStage) (replayObservation, error) {
	var out replayObservation
	var effectFacts map[string]ledgerEffect
	if ledger != nil {
		if ledger.ThroughSeq != st.Seq {
			return out, errors.New("ledger facts are from another cut")
		}
		effectFacts = ledger.Effects
	}
	// 与在线索引共用回执提取规则，保留近期投影供旧观察产物比较。
	_, receipts, err := inputindex.ApplyPage(inputindex.IndexState{}, st.SessionID, 0, events)
	if err != nil {
		return out, err
	}

	type inputReceipts struct {
		Indexed              []inputindex.Acceptance
		Recent               []session.InputRef
		InteractionResponses map[string]string
	}
	inputs := inputReceipts{Indexed: receipts, Recent: st.Inputs, InteractionResponses: map[string]string{}}

	waiting := map[string]waitingEntry{}
	invalidated := invalidatedEntries{
		Runs: st.SupersededRuns, CardCalls: st.SupersededCardCalls, Schedules: map[string]bool{}, Summaries: map[string]bool{},
		Interactions: map[string]string{},
	}
	for _, r := range st.Runs {
		if r.Status == session.RunSuspended {
			waiting["run/"+r.ID] = waitingEntry{Kind: "run", Reason: r.SuspendReason, Deadline: r.SuspendedUntil}
		}
		if r.Status.Terminal() {
			continue
		}
		for _, c := range r.Calls {
			switch {
			case c.AwaitingApproval():
				waiting["call/"+c.Call.GetCallId()] = waitingEntry{Kind: "approval", Deadline: c.Approval.Deadline}
			case c.Dispatched():
				waiting["call/"+c.Call.GetCallId()] = waitingEntry{Kind: "call", Deadline: c.Deadline}
			}
		}
	}
	for id, bg := range st.Background {
		waiting["background/"+id] = waitingEntry{Kind: "background", Deadline: bg.Deadline}
	}
	for id, schedule := range st.Schedules {
		if !schedule.NextDue.IsZero() {
			waiting["schedule/"+id] = waitingEntry{Kind: "schedule", Deadline: schedule.NextDue}
		}
	}
	for id, exec := range st.Executions {
		if exec.Active && exec.Status == session.ExecutionWaiting {
			ids := slices.Clone(exec.WaitEffectIDs)
			slices.Sort(ids)
			waiting["execution/"+id] = waitingEntry{Kind: exec.ControlKind.String(), Deadline: exec.ResumeAt, EffectIDs: ids}
		}
	}
	for _, req := range st.PendingCallToolRequests("") {
		m := req.GetStreamToolRequested()
		waiting[fmt.Sprintf("stream/%q/%d/%q", m.GetStreamId(), m.GetGeneration(), m.GetProviderToolCallId())] = waitingEntry{Kind: "stream_tool"}
	}
	interactions := map[string]*v1.InteractionOpened{}
	for _, e := range events {
		switch {
		case e.GetInteractionOpened() != nil:
			opened := e.GetInteractionOpened()
			interactions[opened.GetInteractionId()] = opened
		case e.GetInteractionResponded() != nil:
			response := e.GetInteractionResponded()
			delete(interactions, response.GetInteractionId())
			inputs.InteractionResponses[response.GetInteractionId()] = response.GetResponseId()
		case e.GetScheduleCancelled() != nil:
			invalidated.Schedules[e.GetScheduleCancelled().GetScheduleId()] = true
		case e.GetScheduleSkipped() != nil && e.GetScheduleSkipped().GetNextDue() == nil:
			invalidated.Schedules[e.GetScheduleSkipped().GetScheduleId()] = true
		case e.GetSummaryCheckpointInvalidated() != nil:
			invalidated.Summaries[e.GetSummaryCheckpointInvalidated().GetSummaryId()] = true
		}
		if pub, ok := feed.Project(e, feed.AudienceEndUser); ok {
			wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(pub)
			if err != nil {
				return out, err
			}
			out.PublicFeed = binary.AppendUvarint(out.PublicFeed, uint64(len(wire)))
			out.PublicFeed = append(out.PublicFeed, wire...)
		}
	}
	if st.Closed != nil {
		for key, entry := range waiting {
			if entry.Kind != "schedule" {
				delete(waiting, key)
			}
		}
	}
	recordedAt := events[len(events)-1].GetTime()
	missingWaitEvidence := false
	for id, opened := range interactions {
		track, known := st.EffectStates[id]
		exec := st.Executions[opened.GetExecId()]
		switch {
		case known && track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE:
			invalidated.Interactions[id] = "cancelled"
		case known && track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING:
			// 已结算的交互不再等待。
		case st.Closed != nil:
			invalidated.Interactions[id] = "closed"
		case exec != nil && st.SupersededRuns[exec.SourceRunID]:
			invalidated.Interactions[id] = "redo"
		default:
			deadline := effectFacts[id].ReconcileUntil
			if opened.GetDeadline() != nil {
				deadline = opened.GetDeadline().AsTime()
			}
			switch {
			case deadline.IsZero() || recordedAt == nil || recordedAt.CheckValid() != nil:
				missingWaitEvidence = true
			case !recordedAt.AsTime().Before(deadline):
				invalidated.Interactions[id] = "expired"
			default:
				waiting["interaction/"+id] = waitingEntry{Kind: opened.GetKind(), Deadline: deadline}
			}
		}
	}
	if missingWaitEvidence {
		out.Incomparable = []replay.Difference{replay.Waiting, replay.Invalidated}
	}

	if out.InputReceipts, err = json.Marshal(inputs); err != nil {
		return out, err
	}
	if out.Waiting, err = json.Marshal(waiting); err != nil {
		return out, err
	}
	if out.Invalidated, err = json.Marshal(invalidated); err != nil {
		return out, err
	}
	type axes struct {
		Dispatched bool
		session.EffectTrack
	}
	effects := make(map[string]axes, len(st.EffectStates))
	out.Dispatch = make(map[string]string, len(effects))
	for id, track := range st.EffectStates {
		dispatched := st.DispatchedEffects[id]
		effects[id] = axes{dispatched, track}
		if dispatched {
			out.Dispatch[id] = string(effect.DispatchStarted)
			continue
		}
		stage, err := effectFacts[id].stage(initialStage)
		if err != nil {
			return out, err
		}
		out.Dispatch[id] = string(stage)
	}
	if out.EffectAxes, err = json.Marshal(effects); err != nil {
		return out, err
	}
	out.OutboxIDs, err = session.ReplayOutboxIDs(events)
	return out, err
}

func observeEntryA(ctx context.Context, st *session.State, c shadowCase, agents *agentdef.Registry, decider runtime.ExecutionPreparer, modelExit model.Provider) ([]byte, error) {
	r := st.Active()
	if st.Closed != nil || r == nil {
		return nil, nil
	}
	def, err := runtime.ResolveRunAgent(agents, st)
	if err != nil {
		return nil, replay.ErrVersionIncompatible
	}
	if r.Status != session.RunRunning || r.PendingCall() != nil || def.Loop != nil || r.Turns >= def.MaxTurns {
		return nil, nil
	}
	if def.Memory.Recall > 0 && r.Turns == 0 && !r.Recalled {
		return nil, replay.ErrOriginalUnavailable
	}
	render := runtime.HistoryRendering{
		CaptureText:    capture.CaptureText,
		CardActionText: card.ActionText,
		CallRendering: runtime.CallRendering{Transcript: callhistory.CallTranscriptText, Evidence: callhistory.EvidenceText,
			InputNote: callhistory.FromCallNote, Speaker: callhistory.FromCallSpeaker},
	}
	var materialUnavailable bool
	read := func(_ context.Context, id string) ([]byte, error) {
		data, ok := c.Media[id]
		if !ok {
			materialUnavailable = true
			return nil, replay.ErrOriginalUnavailable
		}
		return slices.Clone(data), nil
	}
	tools, err := c.Catalog.tools(ctx, st, def, agents)
	if errors.Is(err, capability.ErrConfig) {
		return nil, replay.ErrVersionIncompatible
	}
	if err != nil {
		return nil, err
	}
	plan, err := runtime.PrepareEntryA(ctx, st, def, tools, render, read, c.ForceCompact, decider, modelExit)
	if err != nil {
		return nil, err
	}
	req := plan.Request
	if plan.CompactThrough > 0 {
		in, err := runtime.PrepareEntryASummary(ctx, st, def, plan, render, read)
		if err != nil {
			return nil, err
		}
		req, err = runtime.SummaryRequest(in)
		if err != nil {
			return nil, err
		}
	}
	if materialUnavailable {
		return nil, replay.ErrOriginalUnavailable
	}
	provider, name, err := model.SplitRef(req.Model)
	if err != nil {
		return nil, err
	}
	var data []byte
	switch provider {
	case "ark", "tokenhub", "local":
		wire := *req
		wire.Model = name
		data, err = openaicompat.EncodeRequest(&wire)
	default:
		data, err = json.Marshal(req)
	}
	// 模型全名和摘要截断点影响请求去向与后续投影，也参与字节比较。
	return append(fmt.Appendf(nil, "%q:%d\n", req.Model, plan.CompactThrough), data...), err
}
