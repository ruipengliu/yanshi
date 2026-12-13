package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/effect"
	"yanshi/internal/jcs"
	"yanshi/internal/moderation"
	"yanshi/internal/policy"
	"yanshi/internal/session"
	"yanshi/internal/usage"
)

// DeliverPendingOutput 尝试派发当前 Execution 名下一个处于 pending 的内置 OUTPUT 效果。
// 返回 handled=true 表示本步已处理（完成派发、已拦截、或同步了并发冲突后的新状态）。
func (s *Service) DeliverPendingOutput(ctx context.Context, st *session.State, execID, runID string, attempt uint32) (bool, error) {
	if s == nil || s.Effects == nil || s.Store == nil || st == nil {
		return false, nil
	}
	exec := st.Executions[execID]
	if exec == nil {
		return false, nil
	}
	for _, effectID := range exec.PendingEffectIDs(st) {
		row, err := s.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effectID})
		if errors.Is(err, effect.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		if row.AdapterID != effect.OutputAdapterID {
			continue
		}
		beforeSeq := st.Seq
		err = s.DeliverOutputEffect(ctx, st.SessionID, effectID, runID, attempt)
		if errors.Is(err, ErrConflict) {
			if syncErr := s.Store.Sync(ctx, st); syncErr != nil {
				return false, syncErr
			}
			if st.Seq > beforeSeq {
				return true, nil
			}
		}
		return err == nil, err
	}
	return false, nil
}

// DeliverOutputEffect 对 EFFECT_KIND_OUTPUT 执行写前安全投影校验、披露撤回复查与内容安全审核；
// 审核通过后同事务原子提交 OutputDelivered（及在 Execution 已完成且无剩余待结算效果时提交 RunCompleted）。
// 审核拦截时严禁改写原文，直接阻断派发并原子落盘 OutputBlocked + RunFailed。
func (s *Service) DeliverOutputEffect(ctx context.Context, sid, effectID, runID string, attempt uint32) error {
	if s == nil || s.Store == nil || s.Effects == nil || s.ExecutionTransaction == nil {
		return ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return err
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return err
	}
	r := st.Run(runID)
	if st.Closed != nil || r == nil || r.Status != session.RunRunning || r.Attempt != attempt || st.DispatchedEffects[effectID] {
		return nil
	}
	key := effect.Key{SessionID: sid, EffectID: effectID}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	if row.AdapterID != effect.OutputAdapterID || row.OutcomeKnowledge != effect.Pending || row.CancelDisposition != effect.CancelNone {
		return nil
	}

	var proj *v1.SafetyProjection
	if len(row.SafetyProjectionProto) > 0 {
		proj = &v1.SafetyProjection{}
		if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), proj); err != nil {
			proj = nil
		}
	}
	if len(row.ParamsJSON) == 0 || proj == nil || len(proj.GetTexts()) == 0 {
		return s.blockOutputEffect(ctx, sid, effectID, row.ExecID, runID, attempt, row.ProposalID, "invalid_safety_projection", nil)
	}
	payloadSHA, err := jcs.ParamsSHA256([]byte(row.ParamsJSON))
	if err != nil || payloadSHA != proj.GetPayloadSha256() {
		return s.blockOutputEffect(ctx, sid, effectID, row.ExecID, runID, attempt, row.ProposalID, "invalid_safety_projection", nil)
	}
	payloadTexts, payloadRefs, ok := extractOutputDeliverable([]byte(row.ParamsJSON))
	if !ok || !safetyProjectionCoversDeliverable(proj, payloadTexts, payloadRefs) {
		return s.blockOutputEffect(ctx, sid, effectID, row.ExecID, runID, attempt, row.ProposalID, "invalid_safety_projection", nil)
	}
	command := effect.ApprovalInput{
		ApprovalTarget: approvalTarget(st, row, "", 0),
		ParamsJSON:     []byte(row.ParamsJSON),
		Projection:     proj,
	}
	binding, err := s.EffectApproval.Bind(ctx, command)
	if err != nil || binding.ParamsSHA256 != row.ParamsSHA256 || binding.ProjectionSHA256 != row.ProjectionSHA256 {
		return s.blockOutputEffect(ctx, sid, effectID, row.ExecID, runID, attempt, row.ProposalID, "invalid_safety_projection", nil)
	}

	// 派发前在事务外执行披露与权威撤回复查（遵守单键分片约束）。
	checkedAt, err := s.checkEffectDisclosure(ctx, key, effect.OutputAdapterID, command, nil)
	if err != nil {
		if errors.Is(err, policy.ErrDenied) || errors.Is(err, ErrSourceErased) {
			return s.blockOutputEffect(ctx, sid, effectID, row.ExecID, runID, attempt, row.ProposalID, "source_revoked", nil)
		}
		return err
	}

	// 按已校验的真实交付载荷（而非单独信任 SafetyProjection）组装写前审核请求。
	modReq, err := s.outputModerationRequest(ctx, st.Created.GetBusinessLine(), sid, proj, payloadTexts, payloadRefs)
	if err != nil {
		if errors.Is(err, ErrInvalid) {
			return s.blockOutputEffect(ctx, sid, effectID, row.ExecID, runID, attempt, row.ProposalID, "invalid_safety_projection", nil)
		}
		return err
	}
	// 写前审核真实交付内容：不可用时返回 ErrUnavailable 供 Worker 退避重投；命中违禁时只拦不改。
	verdict, merr := moderation.Check(ctx, s.Moderator, modReq)
	if merr != nil {
		return merr
	}
	if verdict.Block {
		return s.blockOutputEffect(ctx, sid, effectID, row.ExecID, runID, attempt, row.ProposalID, "moderation_blocked", verdict.Labels)
	}

	// 内容安全审核返回后、写事件前再次复查来源撤回与披露授权，关掉审核窗口期的竞态缝隙。
	recheckedAt, recheckErr := s.checkEffectDisclosure(ctx, key, effect.OutputAdapterID, command, nil)
	if recheckErr != nil {
		if errors.Is(recheckErr, policy.ErrDenied) || errors.Is(recheckErr, ErrSourceErased) {
			return s.blockOutputEffect(ctx, sid, effectID, row.ExecID, runID, attempt, row.ProposalID, "source_revoked", nil)
		}
		return recheckErr
	}
	checkedAt = recheckedAt

	var budget usage.BudgetKey
	if isBudgetedEffect(effectID) {
		if exec := st.Executions[row.ExecID]; exec != nil && s.Budgets != nil {
			budget = executionBudgetKey(st, exec)
		}
	}
	var committed effect.Effect
	err = s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		committed = effect.Effect{}
		curRun := st.Run(runID)
		if st.Closed != nil || st.Seq != checkedAt || st.DispatchedEffects[effectID] ||
			curRun == nil || curRun.Status != session.RunRunning || curRun.Attempt != attempt {
			return session.Decision{}, ErrConflict
		}
		track, ok := st.EffectStates[effectID]
		if !ok || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return session.Decision{}, ErrConflict
		}
		curRow, err := stores.Effects.Get(ctx, key)
		if err != nil {
			return session.Decision{}, err
		}
		if curRow.AdapterID != effect.OutputAdapterID || curRow.ProposalID == "" || len(curRow.ParamsJSON) == 0 {
			return session.Decision{}, ErrInvalid
		}
		command.ApprovalTarget = approvalTarget(st, curRow, curRow.ApprovalApprover, curRow.ApprovalRevocationEpoch)
		verified, err := s.authorizeEffectDispatch(ctx, stores.Effects, curRow, command, ApprovalProofFromEffect(curRow))
		if err != nil {
			return session.Decision{}, err
		}
		sent, err := stores.Effects.MarkDispatchStarted(ctx, key, effect.Dispatch{
			Proof: verified, ReconcileAt: stores.Store.Clock.Now().Add(effectCallTimeout),
		})
		if err != nil {
			return session.Decision{}, err
		}
		ev := effect.Evidence{
			Key:               key,
			AdapterID:         effect.OutputAdapterID,
			Recipient:         curRow.Recipient,
			ParamsSHA256:      curRow.ParamsSHA256,
			DispatchEpoch:     sent.DispatchEpoch,
			ReceiverReceiptID: "output:" + effectID,
			Outcome:           effect.Succeeded,
		}
		settled, _, err := stores.Effects.RecordEvidence(ctx, ev)
		if err != nil {
			return session.Decision{}, err
		}
		committed = settled

		exec := st.Executions[curRow.ExecID]
		env := executionEnvelope(st, exec)
		factID, err := executionID("fact", sid, effectID, ev.ReceiverReceiptID)
		if err != nil {
			return session.Decision{}, err
		}
		events := []*v1.Event{
			{
				Envelope: env,
				Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
					EffectId: sent.EffectID, AdapterId: sent.AdapterID, CapabilityVersion: sent.CapabilityVersion,
					DeliveryNo: uint64(sent.DeliveryNo), DispatchEpoch: uint64(sent.DispatchEpoch),
					ParamsSha256: sent.ParamsSHA256, ApprovalProofId: sent.ApprovalProofID, Recipient: sent.Recipient,
				}},
			},
			{
				Envelope: env,
				Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
					EffectId: effectID, FactId: factID, ReceiverReceiptId: ev.ReceiverReceiptID,
					DispatchEpoch: uint64(sent.DispatchEpoch), OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
					CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
				}},
			},
			{
				Envelope: env,
				Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
					RunId: runID, ProposalId: curRow.ProposalID, EffectId: effectID, ParamsJson: []byte(curRow.ParamsJSON),
				}},
			},
		}
		if exec != nil && exec.Status == session.ExecutionDone && len(exec.UnhandledFailedEffects(st)) == 0 {
			remainingPending := false
			for _, id := range exec.PendingEffectIDs(st) {
				if id != effectID {
					remainingPending = true
					break
				}
			}
			if !remainingPending {
				events = append(events, &v1.Event{
					Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: runID, Attempt: attempt}},
				})
			}
		}
		return session.Decision{Events: events}, nil
	})
	if err != nil {
		return err
	}
	if budget.Valid() {
		return s.reconcileEffectBudget(context.WithoutCancel(ctx), budget, committed, effect.Succeeded)
	}
	return nil
}

func (s *Service) blockOutputEffect(ctx context.Context, sid, effectID, execID, runID string, attempt uint32, proposalID, reason string, labels []string) error {
	return s.rejectPendingEffect(ctx, sid, effectID, execID, runID, attempt, proposalID, reason, labels, effect.OutputAdapterID)
}

// RejectPendingRead 将派发前拒绝与同轮未派发调用的取消原子提交。
// 若原调用已经开始，拒绝不得伪造未派发证据，仍由效果账本对账。
func (s *Service) RejectPendingRead(ctx context.Context, row effect.Effect, runID string, attempt uint32) error {
	return s.rejectPendingEffect(ctx, row.SessionID, row.EffectID, row.ExecID, runID, attempt, row.ProposalID, "read_denied", nil, effect.CapabilityAdapterID)
}

func (s *Service) rejectPendingEffect(ctx context.Context, sid, effectID, execID, runID string, attempt uint32, proposalID, reason string, labels []string, adapter string) error {
	key := effect.Key{SessionID: sid, EffectID: effectID}
	var cancelled []string
	err := s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		cancelled = nil
		curRun := st.Run(runID)
		if st.Closed != nil || curRun == nil || curRun.Status != session.RunRunning || curRun.Attempt != attempt || st.DispatchedEffects[effectID] {
			return session.Decision{}, ErrConflict
		}
		track, ok := st.EffectStates[effectID]
		if !ok || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return session.Decision{}, ErrConflict
		}
		row, err := stores.Effects.RequestCancel(ctx, key)
		if err != nil {
			return session.Decision{}, err
		}
		if row.CancelDisposition != effect.CancelledBeforeDispatch || row.OutcomeKnowledge != effect.FailedConfirmed {
			return session.Decision{}, ErrConflict
		}
		if row.ExecID != execID || row.ProposalID != proposalID || row.AdapterID != adapter {
			return session.Decision{}, ErrConflict
		}
		exec := st.Executions[execID]
		if adapter == effect.CapabilityAdapterID && (exec == nil || !exec.Active || exec.SourceRunID != runID) {
			return session.Decision{}, ErrConflict
		}
		env := executionEnvelope(st, exec)
		cancelled = append(cancelled, effectID)
		// 混合正文和工具的提案若在交付时被拒绝，不能留下仍可派发的兄弟调用。
		for _, id := range exec.PendingEffectIDs(st) {
			if id == effectID || st.DispatchedEffects[id] {
				continue
			}
			siblingKey := effect.Key{SessionID: sid, EffectID: id}
			sibling, err := stores.Effects.Get(ctx, siblingKey)
			if err != nil {
				return session.Decision{}, err
			}
			if sibling.ProposalID != proposalID || sibling.AdapterID != effect.CapabilityAdapterID {
				continue
			}
			stopped, err := stores.Effects.RequestCancel(ctx, siblingKey)
			if err != nil {
				return session.Decision{}, err
			}
			if stopped.CancelDisposition != effect.CancelledBeforeDispatch {
				return session.Decision{}, ErrConflict
			}
			cancelled = append(cancelled, id)
		}
		var events []*v1.Event
		for _, id := range cancelled {
			events = append(events, &v1.Event{Envelope: env, Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: id, Reason: reason}}})
		}
		if exec != nil && exec.Active {
			events = append(events, &v1.Event{
				Envelope: env,
				Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId:      exec.ExecID,
					ExecEpoch:   exec.ExecEpoch,
					ProposalId:  "sys:" + reason + ":" + runID + ":" + strconv.FormatUint(exec.StateRev, 10),
					StateRev:    exec.StateRev + 1,
					ConsumedSeq: exec.ConsumedSeq,
					ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
					FailureCode: reason,
				}},
			})
		}
		if adapter == effect.OutputAdapterID {
			events = append(events, &v1.Event{Envelope: env, Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
				RunId: runID, Attempt: attempt, ProposalId: proposalID, EffectId: effectID, Reason: reason, Labels: labels,
			}}})
		}
		events = append(events, &v1.Event{Payload: &v1.Event_RunFailed{RunFailed: &v1.RunFailed{RunId: runID, Attempt: attempt, Reason: reason}}})
		return session.Decision{Events: events}, nil
	})
	if err == nil {
		// 复用取消重放路径补做跨分片释放。
		for _, id := range cancelled {
			if isBudgetedEffect(id) {
				err = errors.Join(err, s.CancelEffect(context.WithoutCancel(ctx), sid, id))
			}
		}
	}
	return err
}

func extractOutputDeliverable(paramsJSON []byte) (texts []string, refs []string, ok bool) {
	if len(paramsJSON) == 0 {
		return nil, nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(paramsJSON))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, nil, false
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, nil, false
	}
	if len(bytes.TrimSpace(paramsJSON)) == 0 {
		return nil, nil, false
	}
	collectOutputValues(root, &texts, &refs)
	return texts, refs, true
}

func collectOutputValues(v any, texts *[]string, refs *[]string) {
	switch x := v.(type) {
	case string:
		if x == "" {
			return
		}
		if strings.HasPrefix(x, "artifact://") {
			*refs = append(*refs, x)
			return
		}
		*texts = append(*texts, x)
	case []any:
		for _, item := range x {
			collectOutputValues(item, texts, refs)
		}
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			collectOutputValues(x[k], texts, refs)
		}
	}
}

func safetyProjectionCoversDeliverable(proj *v1.SafetyProjection, payloadTexts, payloadRefs []string) bool {
	if proj == nil {
		return false
	}
	projTexts := make(map[string]bool, len(proj.GetTexts()))
	for _, t := range proj.GetTexts() {
		projTexts[t] = true
	}
	joinedProj := strings.Join(proj.GetTexts(), "\n")
	for _, t := range payloadTexts {
		if !projTexts[t] && !strings.Contains(joinedProj, t) {
			return false
		}
	}
	projRefs := make(map[string]bool, len(proj.GetArtifactRefs()))
	for _, ref := range proj.GetArtifactRefs() {
		projRefs[ref] = true
	}
	for _, ref := range payloadRefs {
		if !projRefs[ref] {
			return false
		}
	}
	return true
}

func (s *Service) outputModerationRequest(ctx context.Context, bl, sid string, proj *v1.SafetyProjection, payloadTexts, payloadRefs []string) (moderation.Request, error) {
	seen := make(map[string]bool, len(payloadTexts)+len(proj.GetTexts()))
	texts := make([]string, 0, len(payloadTexts)+len(proj.GetTexts()))
	addText := func(t string) {
		if t == "" || seen[t] {
			return
		}
		seen[t] = true
		texts = append(texts, t)
	}
	for _, t := range payloadTexts {
		addText(t)
	}
	for _, t := range proj.GetTexts() {
		addText(t)
	}
	req := moderation.ForOutput(bl, sid, strings.Join(texts, "\n"))
	refSeen := make(map[string]bool, len(payloadRefs)+len(proj.GetArtifactRefs()))
	for _, ref := range append(slices.Clone(payloadRefs), proj.GetArtifactRefs()...) {
		if ref == "" || refSeen[ref] {
			continue
		}
		refSeen[ref] = true
		meta, err := s.executionArtifact(ctx, sid, ref)
		if err != nil {
			if errors.Is(err, session.ErrGone) {
				return moderation.Request{}, err
			}
			return moderation.Request{}, ErrInvalid
		}
		switch {
		case strings.HasPrefix(meta.MimeType, "image/"):
			req.Images = append(req.Images, moderation.Image{ArtifactID: meta.ID, MimeType: meta.MimeType})
		case strings.HasPrefix(meta.MimeType, "audio/"):
			req.Audio = append(req.Audio, moderation.Audio{ArtifactID: meta.ID, MimeType: meta.MimeType})
		}
	}
	return req, nil
}
