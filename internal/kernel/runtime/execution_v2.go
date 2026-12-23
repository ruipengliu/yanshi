package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
)

// ExecutionLoop 是单个外部 v2 Decider 的调用契约。
type ExecutionLoop interface {
	Decide(ctx context.Context, req *v2.DecideRequest) (*v2.Proposal, error)
	Timeout() time.Duration
	MaxBarrierRetries() int
	Debounce() time.Duration
}

// ExecutionStreamingLoop 是支持 application/x-ndjson 草稿流式返回的外部 v2 Decider 可选扩展。
type ExecutionStreamingLoop interface {
	ExecutionLoop
	DecideStream(ctx context.Context, req *v2.DecideRequest, onDelta func(decider.DraftDelta)) (*v2.Proposal, error)
}

// ExecutionLoops 按业务线和会话锁定的目标名称、版本解析 v2 外部循环。
type ExecutionLoops interface {
	ExecutionLoop(businessLine, name, version string) (ExecutionLoop, bool, error)
}

// ExecutionService 是 Worker 驱动 v2 执行所需的 L0 服务子集。
type ExecutionService interface {
	ExecutionRoot(context.Context, *session.State, string) (string, *v2.ExecutionCallBudget, error)
	BuildDecideRequest(ctx context.Context, st *session.State, execID string) (*v2.DecideRequest, error)
	SubmitProposal(ctx context.Context, sid string, p *v2.Proposal) (*v2.SubmitProposalResponse, error)
	DispatchPendingEffect(ctx context.Context, st *session.State, execID string) (bool, error)
}

func (w *Worker) advanceExecution(ctx context.Context, exec *session.Execution) error {
	if w.cfg.ExecutionService == nil || w.cfg.ExecutionLoops == nil {
		return w.failExecution(ctx, exec, "config_error", "execution service or loops not configured")
	}
	if stopped, err := w.suspendOverQuota(ctx); err != nil || stopped {
		return err
	}
	if w.st.Created.GetParent() != nil && w.cfg.Delegation != nil {
		if stopped, err := w.cfg.Delegation.Reconcile(ctx, w.st); err != nil || stopped {
			return err
		}
	}
	if d := w.cfg.Store.Deletions; d != nil {
		gone, err := lifecycle.Deleted(ctx, d, w.st.SessionID)
		if err != nil {
			return err
		}
		if gone {
			w.drop()
			return nil
		}
	}
	var tgt *target.Target
	if w.cfg.Targets != nil && w.st.Target != nil {
		var err error
		tgt, err = w.cfg.Targets.Resolve(w.st.Created.GetBusinessLine(), w.st.Target.GetTargetId(), w.st.Target.GetVersion())
		if err != nil {
			return w.failExecution(ctx, exec, "target_not_found", err.Error())
		}
	}
	loop, ok, err := w.cfg.ExecutionLoops.ExecutionLoop(w.st.Created.GetBusinessLine(), w.st.Target.GetTargetId(), w.st.Target.GetVersion())
	if err != nil {
		return w.failExecution(ctx, exec, "target_error", err.Error())
	}
	if !ok || loop == nil {
		return w.failExecution(ctx, exec, "target_not_found", "no execution loop registered for target")
	}
	if len(exec.PendingEffectIDs(w.st)) > 0 {
		handled, err := w.dispatchPendingEffect(ctx, exec.ExecID)
		if handled || err != nil {
			return err
		}
	}
	if exec.Status == session.ExecutionWaiting {
		ready, parkUntil := exec.ReadyToResume(w.st, w.now())
		if !ready {
			if parkUntil.IsZero() {
				parkUntil = w.now().Add(w.cfg.ApprovalTimeout)
			}
			return w.parkExecution(ctx, exec, parkUntil)
		}
	}
	if tgt != nil && tgt.MaxRevisions > 0 && exec.StateRev >= tgt.MaxRevisions {
		return w.failExecution(ctx, exec, "max_revisions_exceeded", fmt.Sprintf("exceeded %d revisions", tgt.MaxRevisions))
	}

	req, err := w.cfg.ExecutionService.BuildDecideRequest(ctx, w.st, exec.ExecID)
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if err != nil {
		return err
	}
	if err := w.authorizeV2Disclosure(ctx, tgt, req); err != nil {
		if errors.Is(err, policy.ErrDenied) {
			return w.failExecution(ctx, exec, "disclosure_denied", policy.ErrDenied.Error())
		}
		return err
	}

	debouncing := w.barrierExecID == exec.ExecID && w.barrierStateRev == exec.StateRev && w.barrierRetries > 0 && loop.Debounce() > 0
	streamingLoop, canStream := loop.(ExecutionStreamingLoop)
	_, discardLive := w.cfg.Live.(live.Discard)
	var draft, end live.Delta
	var hasGeneration bool
	// 仅在真正发出过至少一个增量后才发布 End 帧，避免空流污染订阅端状态。
	endDraft := func() {
		if hasGeneration && end.End && draft.ChunkSeq > 0 {
			w.cfg.Live.Publish(end)
			end.End = false
		}
	}
	if canStream && !discardLive {
		var genErr error
		draft, genErr = w.nextGeneration()
		if genErr != nil {
			return w.failExecution(ctx, exec, "generation_exhausted", genErr.Error())
		}
		end = draft
		end.End, end.ChunkSeq = true, 1
		hasGeneration = true
		defer endDraft()
	}

	var proposal *v2.Proposal
	err = w.during(ctx, exec, func(opCtx context.Context) error {
		if hasGeneration {
			stream := draft
			defer watchGeneration(opCtx, func() { w.cancelGeneration(stream, "interrupted") })()
		}
		if debouncing {
			timer := time.NewTimer(loop.Debounce())
			select {
			case <-opCtx.Done():
				timer.Stop()
				return opCtx.Err()
			case <-timer.C:
			}
			if !w.upToDate() {
				if err := w.cfg.Store.Sync(opCtx, w.st); err != nil {
					return err
				}
				if updated := w.st.Executions[exec.ExecID]; updated == nil || !updated.Active || updated.StateRev != exec.StateRev || updated.ExecEpoch != exec.ExecEpoch {
					return nil
				}
				rebuilt, err := w.cfg.ExecutionService.BuildDecideRequest(opCtx, w.st, exec.ExecID)
				if err != nil {
					return err
				}
				req = rebuilt
			}
			if err := w.authorizeV2Disclosure(opCtx, tgt, req); err != nil {
				return err
			}
		}
		if err := opCtx.Err(); err != nil {
			return err
		}
		if d := w.cfg.Store.Deletions; d != nil {
			gone, err := lifecycle.Deleted(opCtx, d, w.st.SessionID)
			if err != nil {
				return err
			}
			if gone {
				return session.ErrGone
			}
		}
		callCtx := opCtx
		if timeout := loop.Timeout(); timeout > 0 {
			var cancel context.CancelFunc
			callCtx, cancel = context.WithTimeout(opCtx, timeout)
			defer cancel()
		}
		if !hasGeneration {
			var callErr error
			proposal, callErr = loop.Decide(callCtx, req)
			return callErr
		}
		replyPolicy := w.st.DisclosureRequest(policy.ExitReplyArtifact, w.st.Created.GetEndUser())
		replyPolicy.Local = true
		buffered := w.cfg.Policy != nil && needsStreamBuffer(replyPolicy.Labels)
		streamCtx, cancelStream := context.WithCancel(callCtx)
		defer cancelStream()
		var disclosureErr error
		onDelta := func(d decider.DraftDelta) {
			if buffered || disclosureErr != nil || streamCtx.Err() != nil {
				return
			}
			if w.cfg.Policy != nil && replyPolicy.Restricted() {
				decision, dErr := w.disclosureEvaluator().AuthorizeDisclosure(streamCtx, replyPolicy)
				if dErr != nil || decision.Decision != policy.Allow {
					disclosureErr = errors.Join(policy.ErrDenied, dErr)
					w.cancelGeneration(draft, "disclosure")
					cancelStream()
					return
				}
				if needsStreamBuffer(decision.Labels) {
					buffered = true
					return
				}
			}
			draft.ChunkSeq++
			end.ChunkSeq = draft.ChunkSeq + 1
			draft.Text, draft.Reasoning = d.Text, d.Reasoning
			w.cfg.Live.Publish(draft)
		}
		var callErr error
		proposal, callErr = streamingLoop.DecideStream(streamCtx, req, onDelta)
		if disclosureErr != nil {
			return disclosureErr
		}
		return callErr
	})
	if errors.Is(err, errSuperseded) {
		return nil
	}
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if errors.Is(err, policy.ErrDenied) {
		return w.failExecution(ctx, exec, "disclosure_denied", policy.ErrDenied.Error())
	}
	if err != nil {
		w.modelErrors++
		w.backoffExecutionV2(ctx)
		if w.modelErrors >= w.cfg.MaxModelErrors {
			return w.failExecution(ctx, exec, "decider_failed", sanitizeV2Error(err).Error())
		}
		return sanitizeV2Error(err)
	}
	if proposal == nil {
		return nil
	}

	if w.cfg.Meter != nil {
		bl := w.st.Created.GetBusinessLine()
		label := w.st.Target.GetTargetId()
		if w.st.Target.GetVersion() != "" {
			label += "@" + w.st.Target.GetVersion()
		}
		w.cfg.Meter.Loop(ctx, w.usageScope(), "use_"+w.cfg.Store.IDs(), label, bl+"/"+w.st.Target.GetTargetId(), w.now())
	}
	endDraft()
	return w.commitDecision(ctx, exec, proposal, loop.MaxBarrierRetries())
}

func (w *Worker) commitDecision(ctx context.Context, exec *session.Execution, proposal *v2.Proposal, retries int) error {
	resp, err := w.cfg.ExecutionService.SubmitProposal(ctx, w.st.SessionID, proposal)
	if errors.Is(err, usage.ErrBudgetExceeded) {
		return w.failExecution(ctx, exec, "budget_exceeded", usage.ErrBudgetExceeded.Error())
	}
	if resp != nil && resp.GetStatus() == v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT &&
		resp.GetRejectionCode() == "unconsumed_facts" {
		if w.barrierExecID != exec.ExecID || w.barrierStateRev != exec.StateRev {
			w.barrierExecID, w.barrierStateRev, w.barrierRetries = exec.ExecID, exec.StateRev, 0
		}
		w.barrierRetries++
		if w.barrierRetries <= retries {
			return w.cfg.Store.Sync(ctx, w.st)
		}
		return w.exhaustBarrier(ctx, exec)
	}
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if errors.Is(err, policy.ErrDenied) {
		return w.failExecution(ctx, exec, "disclosure_denied", err.Error())
	}
	if err != nil {
		if syncErr := w.cfg.Store.Sync(ctx, w.st); syncErr != nil {
			return syncErr
		}
		if cur := w.st.Executions[exec.ExecID]; cur == nil || !cur.Active || cur.StateRev != proposal.ExpectedStateRev || cur.ExecEpoch != proposal.ExecEpoch {
			return nil
		}
		w.modelErrors++
		if w.modelErrors >= w.cfg.MaxModelErrors {
			return w.failExecution(ctx, exec, "decider_failed", sanitizeV2Error(err).Error())
		}
		return sanitizeV2Error(err)
	}
	if resp.GetStatus() != v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		return w.failExecution(ctx, exec, "proposal_rejected", fmt.Sprintf("proposal rejected (%s)", resp.GetRejectionCode()))
	}
	w.modelErrors = 0
	w.barrierExecID, w.barrierStateRev, w.barrierRetries = "", 0, 0
	prevSeq := w.st.Seq
	if err := w.cfg.Store.Sync(ctx, w.st); err != nil {
		return err
	}
	w.notifyRange(ctx, prevSeq, w.st.Seq)
	w.observeAttempt()
	if updated := w.st.Executions[exec.ExecID]; updated != nil {
		if updated.Status == session.ExecutionWaiting && len(updated.PendingEffectIDs(w.st)) > 0 {
			handled, err := w.dispatchPendingEffect(ctx, updated.ExecID)
			if handled || err != nil {
				return err
			}
		}
		if updated.Status == session.ExecutionDone {
			if len(updated.PendingEffectIDs(w.st)) > 0 {
				handled, err := w.dispatchPendingEffect(ctx, updated.ExecID)
				if handled || err != nil {
					return err
				}
				return w.parkExecution(ctx, updated, w.now().Add(w.cfg.ApprovalTimeout))
			}
			if len(updated.UnhandledFailedEffects(w.st)) > 0 {
				return w.failPostDoneExecution(ctx, updated, updated.UnhandledFailedEffectReason(w.st), "effect failed after done")
			}
		}
	}
	return nil
}

func pendingDoneExecution(st *session.State) *session.Execution {
	if st == nil || st.Closed != nil {
		return nil
	}
	var best *session.Execution
	for _, exec := range st.Executions {
		if exec == nil || exec.Status != session.ExecutionDone || len(exec.PendingEffectIDs(st)) == 0 {
			continue
		}
		if best == nil || exec.ExecID < best.ExecID {
			best = exec
		}
	}
	return best
}

func unhandledFailedDoneExecution(st *session.State) *session.Execution {
	if st == nil || st.Closed != nil {
		return nil
	}
	var best *session.Execution
	for _, exec := range st.Executions {
		if exec == nil || exec.Status != session.ExecutionDone || len(exec.PendingEffectIDs(st)) > 0 || len(exec.UnhandledFailedEffects(st)) == 0 {
			continue
		}
		if best == nil || exec.ExecID < best.ExecID {
			best = exec
		}
	}
	return best
}

func (w *Worker) dispatchPendingEffect(ctx context.Context, execID string) (bool, error) {
	handled, err := w.cfg.ExecutionService.DispatchPendingEffect(ctx, w.st, execID)
	if errors.Is(err, moderation.ErrUnavailable) {
		return true, w.park(ctx, w.now().Add(w.cfg.ModerationRetry))
	}
	if err != nil {
		return handled, err
	}
	if handled {
		prevSeq := w.st.Seq
		if syncErr := w.cfg.Store.Sync(ctx, w.st); syncErr != nil {
			return true, syncErr
		}
		w.notifyRange(ctx, prevSeq, w.st.Seq)
		w.observeAttempt()
		return true, nil
	}
	return false, nil
}

func (w *Worker) exhaustBarrier(ctx context.Context, exec *session.Execution) error {
	nextExecID := "exec_" + w.cfg.Store.IDs()
	var committed bool
	err := w.cfg.Store.Update(ctx, w.st, func(st *session.State) (session.Decision, error) {
		committed = false
		cur := st.Executions[exec.ExecID]
		if cur == nil || !w.owns(cur) || cur.StateRev != exec.StateRev {
			return session.Decision{}, nil
		}
		eventsAfter, err := eventlog.ReadAll(ctx, w.cfg.Store.Log, st.SessionID, cur.ConsumedSeq)
		if err != nil {
			return session.Decision{}, err
		}
		var pendingBlocks []*v2.ContentBlock
		for _, e := range eventsAfter {
			if e.GetSeq() > st.Seq {
				break
			}
			if in := e.GetInputAccepted(); in != nil && in.GetSteered() && in.GetExecId() == exec.ExecID {
				pendingBlocks = append(pendingBlocks, in.GetInput()...)
			}
		}
		env := w.executionEnvelope(cur.ExecID, cur.ExecEpoch, cur.BizVersion)
		events := []*v2.Event{
			{
				Envelope: env,
				Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
					ExecId:      cur.ExecID,
					ExecEpoch:   cur.ExecEpoch,
					ProposalId:  "sys:barrier_exhausted:" + cur.ExecID + ":" + strconv.FormatUint(cur.StateRev, 10),
					StateRev:    cur.StateRev + 1,
					ConsumedSeq: cur.ConsumedSeq,
					ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
					FailureCode: "barrier_exhausted",
				}},
			},
			{
				Envelope: env,
				Payload: &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{
					ExecId: cur.ExecID, ExecEpoch: cur.ExecEpoch, Reason: "barrier_exhausted",
				}},
			},
		}
		if len(pendingBlocks) > 0 {
			events = append(events, &v2.Event{
				Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
					ExecId: nextExecID, Input: pendingBlocks,
				}},
			})
		}
		committed = true
		return session.Decision{Events: events}, nil
	})
	w.barrierExecID, w.barrierStateRev, w.barrierRetries = "", 0, 0
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if err != nil {
		return err
	}
	if committed {
		w.observeAttempt()
	}
	return nil
}

func (w *Worker) executionEnvelope(execID string, epoch uint64, bizVersion string) *v2.EventEnvelope {
	return &v2.EventEnvelope{
		ExecId:       execID,
		ExecEpoch:    epoch,
		BizVersion:   bizVersion,
		BusinessLine: w.st.Created.GetBusinessLine(),
		EndUser:      w.st.Created.GetEndUser(),
		Provenance:   v2.Provenance_PROVENANCE_PLATFORM_SYSTEM,
	}
}

func (w *Worker) backoffExecutionV2(ctx context.Context) {
	base := w.cfg.ExecutionBackoff
	if base <= 0 {
		return
	}
	shift := min(w.modelErrors, 5)
	delay := min(base<<shift, 5*time.Second)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (w *Worker) disclosureEvaluator() *policy.Evaluator {
	if w.cfg.Policy != nil {
		return w.cfg.Policy
	}
	e := &policy.Evaluator{Clock: w.cfg.Store.Clock}
	if w.cfg.Store.Deletions != nil {
		e.Revocations = revocation.Checker{Deletions: w.cfg.Store.Deletions}
	}
	return e
}

func needsStreamBuffer(labels []string) bool {
	return slices.ContainsFunc(labels, func(l string) bool { return l != policy.UntrustedExternal && l != policy.NoThirdPartyA2A })
}

func (w *Worker) authorizeV2Disclosure(ctx context.Context, tgt *target.Target, req *v2.DecideRequest) error {
	if w.st == nil || tgt == nil || tgt.Decider.URL == "" {
		return nil
	}
	if w.cfg.Policy == nil && !w.st.HasDisclosureConstraints() {
		return nil
	}
	bl := w.st.Created.GetBusinessLine()
	dest := bl + "/" + tgt.ID
	base := w.st.DisclosureRequest(policy.ExitExternalLoop, dest)
	if w.cfg.AcceptRelay != nil && w.cfg.AcceptRelay(bl, dest) {
		base.AllowUntrusted = true
		base.AllowedLabels = []string{policy.UntrustedExternal}
	}
	for _, fact := range w.st.History {
		base.ArtifactRefs = append(base.ArtifactRefs, session.EventArtifactRefs(fact)...)
	}
	if req != nil && req.GetExactSnapshotArtifactRef() != "" {
		base.ArtifactRefs = append(base.ArtifactRefs, req.GetExactSnapshotArtifactRef())
	}
	if d, err := w.disclosureEvaluator().AuthorizeDisclosure(ctx, base); err != nil {
		return err
	} else if d.Decision != policy.Allow {
		return policy.ErrDenied
	}
	if req == nil {
		return nil
	}
	for _, view := range req.GetEffectResults() {
		if view == nil || view.InlineBody == nil || view.GetEvidenceRef() == "" {
			continue
		}
		checkReq := base
		checkReq.ArtifactRefs = append(append([]string(nil), base.ArtifactRefs...), view.GetEvidenceRef())
		if d, err := w.disclosureEvaluator().AuthorizeDisclosure(ctx, checkReq); err != nil || d.Decision != policy.Allow {
			view.InlineBody = nil
			view.InlineOmitted = true
		}
	}
	return nil
}

func sanitizeV2Error(err error) error {
	if err == nil {
		return nil
	}
	for _, sentinel := range []error{
		context.Canceled, context.DeadlineExceeded, policy.ErrDenied,
		moderation.ErrUnavailable, session.ErrGone, session.ErrInvalid,
	} {
		if errors.Is(err, sentinel) {
			return sentinel
		}
	}
	var contract *v2.ContractDecodeError
	if errors.As(err, &contract) {
		return errors.New("execution loop returned invalid proposal")
	}
	msg := err.Error()
	if strings.HasPrefix(msg, "execution loop returned invalid proposal") {
		return errors.New("execution loop returned invalid proposal")
	}
	if strings.HasPrefix(msg, "execution endpoint returned status ") ||
		msg == "execution endpoint request failed" ||
		msg == "invalid execution response size" {
		return err
	}
	if len(msg) > 96 || strings.ContainsAny(msg, "{}\"\n\r") ||
		strings.Contains(msg, "proto") || strings.Contains(msg, "json") || strings.Contains(msg, "unmarshal") {
		return errors.New("external execution loop step failed")
	}
	return err
}

func (w *Worker) parkExecution(ctx context.Context, exec *session.Execution, until time.Time) error {
	for _, id := range exec.PendingEffectIDs(w.st) {
		tr := w.st.EffectStates[id]
		if a := tr.Approval; a != nil && tr.Decision == nil && a.Deadline.AsTime().Before(until) {
			until = a.Deadline.AsTime()
		}
	}
	return w.park(ctx, until)
}
