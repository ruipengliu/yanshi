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

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func executionAborted(s session.ExecutionStatus) bool {
	switch s {
	case session.ExecutionFailed, session.ExecutionInterrupted, session.ExecutionClosed:
		return true
	}
	return false
}

// DeliverPendingOutput 尝试派发当前 Execution 名下一个处于 pending 的内置 OUTPUT 效果。
// 返回 handled=true 表示本步已处理（完成派发、已拦截、或同步了并发冲突后的新状态）。
func (s *Service) DeliverPendingOutput(ctx context.Context, st *session.State, execID string) (bool, error) {
	if s == nil || s.Effects == nil || s.Store == nil || st == nil {
		return false, nil
	}
	exec := st.Executions.Get(execID)
	if exec == nil {
		return false, nil
	}
	for _, effectID := range exec.PendingEffectIDs(st) {
		var row effect.Effect
		if cached, ok := st.TakeReadyEffect(effectID); ok {
			if e, ok := cached.(effect.Effect); ok && e.SessionID == st.SessionID && e.EffectID == effectID {
				row = e
			}
		}
		if row.EffectID == "" {
			var err error
			row, err = s.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effectID})
			if errors.Is(err, effect.ErrNotFound) {
				continue
			}
			if err != nil {
				return false, err
			}
		}
		if row.AdapterID != effect.OutputAdapterID {
			continue
		}
		beforeSeq := st.Seq
		_, err := s.DeliverOutputWithState(ctx, st, row)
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
// 审核通过后同事务原子提交 OutputDelivered（携带 SafetyProjection 与可选 speech_text）。
// 审核拦截时严禁改写原文，直接阻断派发并原子落盘 OutputBlocked + Execution FAIL ProposalAccepted。
func (s *Service) DeliverOutputEffect(ctx context.Context, sid, effectID string) error {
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
	key := effect.Key{SessionID: sid, EffectID: effectID}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	_, err = s.DeliverOutputWithState(ctx, st, row)
	return err
}

// DeliverOutputWithState 复用已读取的会话投影和效果记录避免多次重载与重复 Get，并返回提交的事件。
func (s *Service) DeliverOutputWithState(ctx context.Context, st *session.State, row effect.Effect) ([]*v2.Event, error) {
	if s == nil || s.Store == nil || s.Effects == nil || s.ExecutionTransaction == nil {
		return nil, ErrExecutionConfiguration
	}
	if st == nil || st.Created == nil || row.SessionID != st.SessionID || row.EffectID == "" {
		return nil, ErrInvalid
	}
	sid, effectID := st.SessionID, row.EffectID
	key := effect.Key{SessionID: sid, EffectID: effectID}
	if row.Key != key {
		return nil, ErrInvalid
	}
	exec := st.Executions.Get(row.ExecID)
	if st.Closed != nil || exec == nil || executionAborted(exec.Status) || st.EffectStates.Get(effectID).Dispatched {
		return nil, nil
	}
	if row.AdapterID != effect.OutputAdapterID || row.OutcomeKnowledge != effect.Pending || row.CancelDisposition != effect.CancelNone {
		return nil, nil
	}

	var proj *v2.SafetyProjection
	if len(row.SafetyProjectionProto) > 0 {
		proj = &v2.SafetyProjection{}
		if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), proj); err != nil {
			proj = nil
		}
	}
	if len(row.ParamsJSON) == 0 || proj == nil || len(proj.GetTexts()) == 0 {
		return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
	}
	payloadSHA, err := jcs.ParamsSHA256([]byte(row.ParamsJSON))
	if err != nil || payloadSHA != proj.GetPayloadSha256() {
		return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
	}
	payloadTexts, payloadRefs, ok := extractOutputDeliverable([]byte(row.ParamsJSON))
	if !ok || !safetyProjectionCoversDeliverable(proj, payloadTexts, payloadRefs) {
		return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
	}
	command := effect.ApprovalInput{
		ApprovalTarget: approvalTarget(st, row, "", 0),
		ParamsJSON:     []byte(row.ParamsJSON),
		Projection:     proj,
	}
	binding, err := s.EffectApproval.Bind(ctx, command)
	if err != nil || binding.ParamsSHA256 != row.ParamsSHA256 || binding.ProjectionSHA256 != row.ProjectionSHA256 {
		return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
	}

	// 派发前在事务外执行披露与权威撤回复查（遵守单键分片约束），复用已读取投影与效果行。
	checkedAt, err := s.checkEffectDisclosureWith(ctx, st, row, effect.OutputAdapterID, command, nil)
	if err != nil {
		if errors.Is(err, policy.ErrDenied) || errors.Is(err, ErrSourceErased) {
			return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "source_revoked", nil)
		}
		return nil, err
	}

	// 按已校验的真实交付载荷（而非单独信任 SafetyProjection）组装写前审核请求。
	modReq, err := s.outputModerationRequest(ctx, st.Created.GetBusinessLine(), sid, proj, payloadTexts, payloadRefs)
	if err != nil {
		if errors.Is(err, ErrInvalid) {
			return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
		}
		return nil, err
	}
	// 写前审核真实交付内容：不可用时返回 ErrUnavailable 供 Worker 退避重投；命中违禁时只拦不改。
	verdict, merr := moderation.Check(ctx, s.Moderator, modReq)
	if merr != nil {
		return nil, merr
	}
	if verdict.Block {
		return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "moderation_blocked", verdict.Labels)
	}

	// 若经过外部内容审核则重新读取会话与账本；未配置审核器时直接复用刚校验过的投影与行，提交事务内仍按 seq 核验。
	latest := st
	skipInitialDisclosureRecheck := s.Moderator == nil
	if s.Moderator != nil {
		var current effect.Effect
		latest, current, err = s.loadForEffectCheck(ctx, key, true)
		if err != nil {
			return nil, err
		}
		if current != row {
			return nil, ErrConflict
		}
	}
	var budget effectSettlement
	if isBudgetedEffect(effectID) && s.Budgets != nil {
		budget.key = executionBudgetKey(st, exec)
	}
	for attempt := 0; ; attempt++ {
		if latest.Created.GetBusinessLine() != st.Created.GetBusinessLine() || latest.Created.GetEndUser() != st.Created.GetEndUser() {
			return nil, ErrConflict
		}
		if !skipInitialDisclosureRecheck || attempt > 0 {
			checkedAt, err = s.checkEffectDisclosureWith(ctx, latest, row, effect.OutputAdapterID, command, nil)
			if err != nil {
				if errors.Is(err, policy.ErrDenied) || errors.Is(err, ErrSourceErased) {
					return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "source_revoked", nil)
				}
				return nil, err
			}
		}
		advanced, committedSt, committedEvents, err := s.commitReviewedOutputWithState(ctx, latest, row, command, checkedAt, &budget)
		if err != nil || advanced == nil {
			settleErr := s.settleCommitted(ctx, &budget, err)
			if settleErr == nil && committedSt != nil {
				*st = *committedSt
			}
			return committedEvents, settleErr
		}
		// 仅对内容固定的纯文本在本次调用内再试一次。附件需要重新解析元数据，
		// 或持续有写入时，把重试交还 Worker，避免占住其他会话的时间。
		if attempt != 0 || len(payloadRefs) != 0 || len(proj.GetArtifactRefs()) != 0 {
			return nil, ErrConflict
		}
		latest = advanced
	}
}

// commitReviewedOutputWithState 返回非空 advanced 时没有写入。调用者必须在事务外按新投影重新核对披露权限。
func (s *Service) commitReviewedOutputWithState(ctx context.Context, knownSt *session.State, row effect.Effect, command effect.ApprovalInput, checkedAt uint64, budget *effectSettlement) (*session.State, *session.State, []*v2.Event, error) {
	sid, effectID := row.SessionID, row.EffectID
	var advanced *session.State
	updatedSt, committedEvents, err := s.updateExecutionWithState(ctx, sid, knownSt, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		advanced = nil
		budget.row = effect.Effect{}
		curExec := st.Executions.Get(row.ExecID)
		if st.Closed != nil || st.Seq < checkedAt || curExec == nil || executionAborted(curExec.Status) {
			return session.Decision{}, ErrConflict
		}
		track, ok := st.EffectStates.Lookup(effectID)
		if !ok || track.Dispatched || track.OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			track.CancelDisposition != v2.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return session.Decision{}, ErrConflict
		}
		if st.Seq > checkedAt {
			advanced = st
			return session.Decision{}, nil
		}
		if row.ProposalID == "" || row.DispatchStage != effect.Ready {
			return session.Decision{}, ErrInvalid
		}
		command.ApprovalTarget = approvalTarget(st, row, row.ApprovalApprover, row.ApprovalRevocationEpoch)
		verified, err := s.authorizeEffectDispatch(ctx, stores.Effects, row, command, ApprovalProofFromEffect(row))
		if err != nil {
			return session.Decision{}, err
		}
		receiptID := "output:" + effectID
		sent, err := stores.Effects.CompleteOutput(ctx, row, verified, receiptID)
		if errors.Is(err, effect.ErrConflict) {
			return session.Decision{}, ErrConflict
		}
		if err != nil {
			return session.Decision{}, err
		}
		budget.row = sent

		env := executionEnvelope(st, curExec)
		factID, err := executionID("fact", sid, effectID, receiptID)
		if err != nil {
			return session.Decision{}, err
		}
		if sent.DeliveryNo < 0 || sent.DispatchEpoch < 0 {
			return session.Decision{}, effect.ErrInvalid
		}
		events := []*v2.Event{
			{
				Envelope: env,
				Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
					EffectId: sent.EffectID, AdapterId: sent.AdapterID, CapabilityVersion: sent.CapabilityVersion,
					DeliveryNo: uint64(sent.DeliveryNo), DispatchEpoch: uint64(sent.DispatchEpoch),
					ParamsSha256: sent.ParamsSHA256, ApprovalProofId: sent.ApprovalProofID, Recipient: sent.Recipient,
				}},
			},
			{
				Envelope: env,
				Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
					EffectId: effectID, FactId: factID, ReceiverReceiptId: receiptID,
					DispatchEpoch: uint64(sent.DispatchEpoch), OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
					CancelDisposition: v2.CancelDisposition_CANCEL_DISPOSITION_NONE,
				}},
			},
			{
				Envelope: env,
				Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
					ExecId: row.ExecID, ProposalId: row.ProposalID, EffectId: effectID,
					ParamsJson: []byte(row.ParamsJSON), SafetyProjection: command.Projection, SpeechText: extractSpeechText([]byte(row.ParamsJSON)),
				}},
			},
		}
		return session.Decision{Events: events}, nil
	})
	return advanced, updatedSt, committedEvents, err
}

func (s *Service) blockOutputEffect(ctx context.Context, sid, effectID, execID, proposalID, reason string, labels []string) error {
	return s.rejectPendingEffect(ctx, sid, effectID, execID, proposalID, reason, labels, effect.OutputAdapterID)
}

// RejectPendingRead 将派发前拒绝与同轮未派发调用的取消原子提交。
// 若原调用已经开始，拒绝不得伪造未派发证据，仍由效果账本对账。
func (s *Service) RejectPendingRead(ctx context.Context, row effect.Effect) error {
	return s.rejectPendingEffect(ctx, row.SessionID, row.EffectID, row.ExecID, row.ProposalID, "read_denied", nil, effect.CapabilityAdapterID)
}

func (s *Service) rejectPendingEffect(ctx context.Context, sid, effectID, execID, proposalID, reason string, labels []string, adapter string) error {
	key := effect.Key{SessionID: sid, EffectID: effectID}
	var cancelled []string
	err := s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		cancelled = nil
		exec := st.Executions.Get(execID)
		if st.Closed != nil || exec == nil || executionAborted(exec.Status) {
			return session.Decision{}, ErrConflict
		}
		track, ok := st.EffectStates.Lookup(effectID)
		if !ok || track.Dispatched || track.OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			track.CancelDisposition != v2.CancelDisposition_CANCEL_DISPOSITION_NONE {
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
		env := executionEnvelope(st, exec)
		cancelled = append(cancelled, effectID)
		// 混合正文和工具的提案若在交付时被拒绝，不能留下仍可派发的兄弟调用。
		for _, id := range exec.PendingEffectIDs(st) {
			if id == effectID || st.EffectStates.Get(id).Dispatched {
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
		var events []*v2.Event
		for _, id := range cancelled {
			events = append(events, &v2.Event{Envelope: env, Payload: &v2.Event_EffectCancelRequested{EffectCancelRequested: &v2.EffectCancelRequested{EffectId: id, Reason: reason}}})
		}
		if exec.Active || exec.Status == session.ExecutionDone {
			events = append(events, &v2.Event{
				Envelope: env,
				Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
					ExecId:      exec.ExecID,
					ExecEpoch:   exec.ExecEpoch,
					ProposalId:  "sys:" + reason + ":" + exec.ExecID + ":" + strconv.FormatUint(exec.StateRev, 10),
					StateRev:    exec.StateRev + 1,
					ConsumedSeq: exec.ConsumedSeq,
					ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
					FailureCode: reason,
				}},
			})
		}
		if adapter == effect.OutputAdapterID {
			events = append(events, &v2.Event{Envelope: env, Payload: &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{
				ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, ProposalId: proposalID, EffectId: effectID, Reason: reason, Labels: labels,
			}}})
		}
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

func extractSpeechText(paramsJSON []byte) string {
	var body map[string]json.RawMessage
	var speech string
	if json.Unmarshal(paramsJSON, &body) != nil || json.Unmarshal(body["speech_text"], &speech) != nil {
		return ""
	}
	return speech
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

func safetyProjectionCoversDeliverable(proj *v2.SafetyProjection, payloadTexts, payloadRefs []string) bool {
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

func (s *Service) outputModerationRequest(ctx context.Context, bl, sid string, proj *v2.SafetyProjection, payloadTexts, payloadRefs []string) (moderation.Request, error) {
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
