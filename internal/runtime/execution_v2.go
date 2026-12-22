package runtime

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agentview"
	"yanshi/internal/decider"
	"yanshi/internal/eventlog"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	"yanshi/internal/moderation"
	"yanshi/internal/policy"
	"yanshi/internal/session"
	"yanshi/internal/usage"
)

// ExecutionLoop 是单个外部 v2 Decider 的调用契约。
type ExecutionLoop interface {
	Decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error)
	Timeout() time.Duration
	MaxBarrierRetries() int
	Debounce() time.Duration
}

// ExecutionStreamingLoop 是支持 application/x-ndjson 草稿流式返回的外部 v2 Decider 可选扩展。
// Worker 仍独占流代次、披露门禁与 StreamCancelled（ADR-0013、0076）。
type ExecutionStreamingLoop interface {
	ExecutionLoop
	DecideStream(ctx context.Context, req *v1.DecideRequest, onDelta func(decider.DraftDelta)) (*v1.Proposal, error)
}

// ExecutionLoops 按 (业务线, 名称) 解析 v2 外部循环。
// 返回 (nil, false, nil) 表示该登记不是 v2（应走 v1 路径或由 v1 报告未登记）。
type ExecutionLoops interface {
	ExecutionLoop(businessLine, name string) (ExecutionLoop, bool, error)
}

// ExecutionService 是 Worker 驱动 v2 执行所需的 L0 服务子集。
type ExecutionService interface {
	ExecutionRoot(context.Context, *session.State, string) (string, *v1.ExecutionCallBudget, error)
	BuildDecideRequest(ctx context.Context, st *session.State, execID string) (*v1.DecideRequest, error)
	SubmitProposal(ctx context.Context, sid string, p *v1.Proposal) (*v1.SubmitProposalResponse, error)
	DispatchPendingEffect(ctx context.Context, st *session.State, execID, runID string, attempt uint32) (bool, error)
}

func (w *Worker) advanceExecutionV2(ctx context.Context, r *session.Run, def *agentview.Definition, loop ExecutionLoop) error {
	if w.cfg.ExecutionService == nil {
		return w.fail(ctx, r, "execution service is not configured")
	}
	if w.st.Closed != nil {
		return nil
	}
	if stopped, err := w.suspendOverQuota(ctx, r); err != nil || stopped {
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

	execID := r.ID
	exec := w.st.Executions[execID]
	if exec == nil || exec.Active && exec.ExecEpoch < uint64(w.attempt) {
		started := &v1.ExecutionStarted{ExecId: execID, ExecEpoch: uint64(w.attempt), RunId: r.ID}
		if exec == nil {
			root, budget, err := w.cfg.ExecutionService.ExecutionRoot(ctx, w.st, execID)
			if err != nil {
				return err
			}
			started.RootExecId, started.CallBudget = root, budget
			started.StartSeq, started.BizVersion = r.RequestedSeq, def.Version
			if started.BizVersion == "" {
				started.BizVersion = "1"
			}
		} else {
			// 接管只更换代次，不按当前配置重算根执行、预算或起点。
			started.RootExecId, started.CallBudget = exec.RootExecID, exec.CallBudget
			started.StartSeq, started.BizVersion = exec.StartSeq, exec.BizVersion
		}
		_, err := w.tryCommit(ctx, &v1.Event{
			Envelope: w.executionEnvelope(execID, started.ExecEpoch, started.BizVersion),
			Payload:  &v1.Event_ExecutionStarted{ExecutionStarted: started},
		})
		return err
	}
	if !exec.Active {
		return w.settleExecutionV2State(ctx, r, exec)
	}
	if len(exec.PendingEffectIDs(w.st)) > 0 {
		handled, err := w.dispatchPendingEffect(ctx, r, exec.ExecID)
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
			return w.suspendExecution(ctx, r, exec, parkUntil)
		}
	}
	if def.MaxTurns > 0 && exec.StateRev >= uint64(def.MaxTurns) {
		return w.failExecutionV2(ctx, r, exec, "max_turns_exceeded", fmt.Sprintf("exceeded %d turns", def.MaxTurns))
	}

	req, err := w.cfg.ExecutionService.BuildDecideRequest(ctx, w.st, execID)
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if err != nil {
		return err
	}
	if loop == nil {
		// 进程内入口沿用本机模型准入、流式草稿与用量归属。
		path := standardModelPath
		if def.Loop != nil {
			path = externalModelPath
		}
		return w.callModel(ctx, r, def, path, req)
	}
	if err := w.authorizeV2Disclosure(ctx, def, req); err != nil {
		if errors.Is(err, policy.ErrDenied) {
			return w.fail(ctx, r, policy.ErrDenied.Error())
		}
		return err
	}

	debouncing := w.barrierRunID == r.ID && w.barrierStateRev == exec.StateRev && w.barrierRetries > 0 && loop.Debounce() > 0
	streamingLoop, canStream := loop.(ExecutionStreamingLoop)
	_, discardLive := w.cfg.Live.(live.Discard)
	var draft live.Delta
	var end live.Delta
	var hasGeneration bool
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
			return w.fail(ctx, r, genErr.Error())
		}
		end = draft
		end.End, end.ChunkSeq = true, 1
		hasGeneration = true
		defer endDraft()
	}

	var proposal *v1.Proposal
	err = w.during(ctx, r, func(opCtx context.Context) error {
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
				if updated := w.st.Executions[execID]; updated == nil || !updated.Active || updated.StateRev != exec.StateRev || updated.ExecEpoch != exec.ExecEpoch {
					return nil
				}
				rebuilt, err := w.cfg.ExecutionService.BuildDecideRequest(opCtx, w.st, execID)
				if err != nil {
					return err
				}
				req = rebuilt
			}
			if err := w.authorizeV2Disclosure(opCtx, def, req); err != nil {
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
		timeout := loop.Timeout()
		var cancel context.CancelFunc
		callCtx := opCtx
		if timeout > 0 {
			callCtx, cancel = context.WithTimeout(opCtx, timeout)
			defer cancel()
		}
		if !hasGeneration {
			var callErr error
			proposal, callErr = loop.Decide(callCtx, req)
			return callErr
		}
		replyPolicy := w.st.DisclosureRequest(policy.ExitReplyArtifact, w.st.Created.GetBusinessLine())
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
		return w.fail(ctx, r, policy.ErrDenied.Error())
	}
	if err != nil {
		w.backoffExecutionV2(ctx)
		return w.modelFailed(ctx, r, "loop", sanitizeV2Error(err))
	}
	if proposal == nil {
		// 防抖同步后发现投影已推进到新状态，直接进入下一步重算。
		return nil
	}

	bl := w.st.Created.GetBusinessLine()
	if w.cfg.Meter != nil {
		loopName := def.Name
		if def.Loop != nil && def.Loop.Server != "" {
			loopName = def.Loop.Server
		}
		w.cfg.Meter.Loop(ctx, w.usageScope(), "use_"+w.cfg.Store.IDs(), agentview.Label(w.st.Agent), bl+"/"+loopName, w.now())
	}

	return w.commitDecision(ctx, r, exec, proposal, loop.MaxBarrierRetries())
}

func (w *Worker) commitDecision(ctx context.Context, r *session.Run, exec *session.Execution, proposal *v1.Proposal, retries int) error {
	execID := exec.ExecID
	resp, err := w.cfg.ExecutionService.SubmitProposal(ctx, w.st.SessionID, proposal)
	if errors.Is(err, usage.ErrBudgetExceeded) {
		return w.failExecutionV2(ctx, r, exec, "budget_exceeded", usage.ErrBudgetExceeded.Error())
	}
	if resp != nil && resp.GetStatus() == v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT &&
		resp.GetRejectionCode() == "unconsumed_facts" {
		if w.barrierRunID != r.ID || w.barrierStateRev != exec.StateRev {
			w.barrierRunID, w.barrierStateRev, w.barrierRetries = r.ID, exec.StateRev, 0
		}
		w.barrierRetries++
		if w.barrierRetries <= retries {
			return w.cfg.Store.Sync(ctx, w.st)
		}
		return w.exhaustBarrier(ctx, r, exec)
	}
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if errors.Is(err, policy.ErrDenied) {
		return w.fail(ctx, r, err.Error())
	}
	if err != nil {
		// 回包丢失或并发中断时以持久状态为准，避免重做已接受的决策。
		if syncErr := w.cfg.Store.Sync(ctx, w.st); syncErr != nil {
			return syncErr
		}
		if cur := w.st.Executions[execID]; cur == nil || !cur.Active || cur.StateRev != proposal.ExpectedStateRev || cur.ExecEpoch != proposal.ExecEpoch {
			return nil
		}
		return w.modelFailed(ctx, r, "loop", sanitizeV2Error(err))
	}
	if resp.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		return w.modelFailed(ctx, r, "loop", fmt.Errorf("proposal rejected (%s)", resp.GetRejectionCode()))
	}
	w.modelErrors = 0

	w.barrierRunID, w.barrierStateRev, w.barrierRetries = "", 0, 0
	if err := w.cfg.Store.Sync(ctx, w.st); err != nil {
		return err
	}
	updated := w.st.Executions[execID]
	if updated == nil {
		return nil
	}
	return w.settleExecutionV2State(ctx, r, updated)
}

func (w *Worker) dispatchPendingEffect(ctx context.Context, r *session.Run, execID string) (bool, error) {
	handled, err := w.cfg.ExecutionService.DispatchPendingEffect(ctx, w.st, execID, r.ID, w.attempt)
	if errors.Is(err, moderation.ErrUnavailable) {
		return true, w.awaitModeration(ctx, r)
	}
	if err != nil {
		return handled, err
	}
	if handled {
		if syncErr := w.cfg.Store.Sync(ctx, w.st); syncErr != nil {
			return true, syncErr
		}
		w.observeAttempt()
		return true, nil
	}
	return false, nil
}

func (w *Worker) settleExecutionV2State(ctx context.Context, r *session.Run, exec *session.Execution) error {
	switch exec.Status {
	case session.ExecutionDone:
		if len(exec.PendingEffectIDs(w.st)) > 0 {
			handled, err := w.dispatchPendingEffect(ctx, r, exec.ExecID)
			if handled || err != nil {
				return err
			}
			return w.suspendExecution(ctx, r, exec, w.now().Add(w.cfg.ApprovalTimeout))
		}
		if len(exec.UnhandledFailedEffects(w.st)) > 0 {
			return w.fail(ctx, r, exec.UnhandledFailedEffectReason(w.st))
		}
		_, err := w.tryCommit(ctx, &v1.Event{Payload: &v1.Event_RunCompleted{
			RunCompleted: &v1.RunCompleted{RunId: r.ID, Attempt: w.attempt},
		}})
		return err
	case session.ExecutionFailed:
		reason := exec.FailureCode
		if reason == "" {
			reason = "execution failed"
		}
		return w.fail(ctx, r, reason)
	case session.ExecutionInterrupted, session.ExecutionClosed:
		return nil
	case session.ExecutionWaiting:
		if len(exec.PendingEffectIDs(w.st)) > 0 {
			handled, err := w.dispatchPendingEffect(ctx, r, exec.ExecID)
			if handled || err != nil {
				return err
			}
		}
		ready, parkUntil := exec.ReadyToResume(w.st, w.now())
		if !ready {
			if parkUntil.IsZero() {
				parkUntil = w.now().Add(w.cfg.ApprovalTimeout)
			}
			return w.suspendExecution(ctx, r, exec, parkUntil)
		}
		return nil
	default:
		return nil
	}
}

func (w *Worker) failExecutionV2(ctx context.Context, r *session.Run, exec *session.Execution, code, reason string) error {
	var committed []*v1.Event
	err := w.cfg.Store.Update(ctx, w.st, func(st *session.State) (session.Decision, error) {
		committed = nil
		curRun := st.Run(r.ID)
		curExec := st.Executions[exec.ExecID]
		if curRun == nil || !w.owns(curRun) {
			return session.Decision{}, nil
		}
		var events []*v1.Event
		if curExec != nil && curExec.Active && curExec.ExecEpoch == exec.ExecEpoch && curExec.StateRev == exec.StateRev {
			events = append(events, &v1.Event{
				Envelope: w.executionEnvelope(curExec.ExecID, curExec.ExecEpoch, curExec.BizVersion),
				Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId:      curExec.ExecID,
					ExecEpoch:   curExec.ExecEpoch,
					ProposalId:  "sys:" + code + ":" + r.ID + ":" + strconv.FormatUint(curExec.StateRev, 10),
					StateRev:    curExec.StateRev + 1,
					ConsumedSeq: curExec.ConsumedSeq,
					ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
					FailureCode: code,
				}},
			})
		}
		events = append(events, &v1.Event{
			Payload: &v1.Event_RunFailed{RunFailed: &v1.RunFailed{RunId: r.ID, Attempt: w.attempt, Reason: reason}},
		})
		committed = events
		return session.Decision{Events: events}, nil
	})
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if err != nil {
		return err
	}
	if len(committed) == 0 {
		w.observeAttempt()
		return nil
	}
	w.observeCommitted(committed)
	return nil
}

func (w *Worker) exhaustBarrier(ctx context.Context, r *session.Run, exec *session.Execution) error {
	nextRunID := "run_" + w.cfg.Store.IDs()
	var committed []*v1.Event
	err := w.cfg.Store.Update(ctx, w.st, func(st *session.State) (session.Decision, error) {
		committed = nil
		curRun := st.Run(r.ID)
		curExec := st.Executions[exec.ExecID]
		if curRun == nil || !w.owns(curRun) {
			return session.Decision{}, nil
		}
		if curExec == nil || !curExec.Active || curExec.ExecEpoch != exec.ExecEpoch || curExec.StateRev != exec.StateRev {
			return session.Decision{}, nil
		}
		eventsAfter, err := eventlog.ReadAll(ctx, w.cfg.Store.Log, st.SessionID, curExec.ConsumedSeq)
		if err != nil {
			return session.Decision{}, err
		}
		var pendingBlocks []*v1.ContentBlock
		for _, e := range eventsAfter {
			if e.GetSeq() > st.Seq {
				break
			}
			steered := e.GetSteered()
			if steered == nil || steered.GetRunId() != r.ID {
				continue
			}
			for _, b := range steered.GetInput() {
				if b.GetBackgroundResult() != nil {
					continue
				}
				pendingBlocks = append(pendingBlocks, b)
			}
		}
		events := []*v1.Event{
			{
				Envelope: w.executionEnvelope(curExec.ExecID, curExec.ExecEpoch, curExec.BizVersion),
				Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId:      curExec.ExecID,
					ExecEpoch:   curExec.ExecEpoch,
					ProposalId:  "sys:barrier_exhausted:" + r.ID + ":" + strconv.FormatUint(curExec.StateRev, 10),
					StateRev:    curExec.StateRev + 1,
					ConsumedSeq: curExec.ConsumedSeq,
					ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
					FailureCode: "barrier_exhausted",
				}},
			},
			{
				Envelope: w.executionEnvelope(curExec.ExecID, curExec.ExecEpoch, curExec.BizVersion),
				Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
					RunId: r.ID, Attempt: w.attempt, Reason: "barrier_exhausted",
				}},
			},
			{
				Payload: &v1.Event_RunFailed{RunFailed: &v1.RunFailed{
					RunId: r.ID, Attempt: w.attempt, Reason: "barrier_exhausted",
				}},
			},
		}
		if len(pendingBlocks) > 0 {
			events = append(events, &v1.Event{
				Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
					RunId: nextRunID, Input: pendingBlocks,
				}},
			})
		}
		committed = events
		return session.Decision{Events: events}, nil
	})
	w.barrierRunID, w.barrierStateRev, w.barrierRetries = "", 0, 0
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if err != nil {
		return err
	}
	if len(committed) == 0 {
		w.observeAttempt()
		return nil
	}
	w.observeCommitted(committed)
	return nil
}

func (w *Worker) executionEnvelope(execID string, epoch uint64, bizVersion string) *v1.EventEnvelope {
	return &v1.EventEnvelope{
		ExecId:       execID,
		ExecEpoch:    epoch,
		BizVersion:   bizVersion,
		BusinessLine: w.st.Created.GetBusinessLine(),
		EndUser:      w.st.Created.GetEndUser(),
		Provenance:   v1.Provenance_PROVENANCE_PLATFORM_SYSTEM,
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

func (w *Worker) authorizeV2Disclosure(ctx context.Context, def *agentview.Definition, req *v1.DecideRequest) error {
	if w.st == nil || def == nil || def.Loop == nil {
		return nil
	}
	if w.cfg.Policy == nil && !w.st.HasDisclosureConstraints() {
		return nil
	}
	bl := w.st.Created.GetBusinessLine()
	dest := bl + "/" + def.Loop.Server
	base := w.st.DisclosureRequest(policy.ExitExternalLoop, dest)
	if w.st.Created.GetParent() != nil && w.cfg.AcceptRelay != nil && w.cfg.AcceptRelay(bl, dest) {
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
		context.Canceled,
		context.DeadlineExceeded,
		policy.ErrDenied,
		moderation.ErrUnavailable,
		session.ErrGone,
		session.ErrInvalid,
	} {
		if errors.Is(err, sentinel) {
			return sentinel
		}
	}
	var contract *v1.ContractDecodeError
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

// 接管与插话不能延长已持久化的审批截止时间。
func (w *Worker) suspendExecution(ctx context.Context, r *session.Run, exec *session.Execution, until time.Time) error {
	for _, id := range exec.PendingEffectIDs(w.st) {
		if a := w.st.EffectStates[id].Approval; a != nil && a.Deadline.AsTime().Before(until) {
			until = a.Deadline.AsTime()
		}
	}
	return w.suspend(ctx, r, until)
}
