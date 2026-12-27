package runtime

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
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
	// 调用 check 裁决披露，再以权威存储核对会话版本与删除屏障。
	BuildDecideRequest(ctx context.Context, st *session.State, execID string, check func(*v2.DecideRequest) error) (*v2.DecideRequest, error)
	// 两条写路径都接收当前投影。返回本次提交的新事件，回执重放不得再次返回原事件。
	SubmitProposalWithState(ctx context.Context, st *session.State, p *v2.Proposal) (*v2.SubmitProposalResponse, *service.CommittedProposal, error)
	DispatchPendingEffectWithEvents(ctx context.Context, st *session.State, execID string, fresh *service.CommittedProposal) (bool, []*v2.Event, error)
}

func (w *Worker) advanceExecution(ctx context.Context, exec *session.Execution) error {
	if w.cfg.ExecutionService == nil || w.cfg.ExecutionLoops == nil {
		return w.failExecution(ctx, exec, "config_error")
	}
	if stopped, err := w.suspendOverQuota(ctx); err != nil || stopped {
		return err
	}
	if w.st.Created.GetParent() != nil && w.cfg.Delegation != nil {
		if stopped, err := w.cfg.Delegation.Reconcile(ctx, w.st); err != nil || stopped {
			return err
		}
	}
	var tgt *target.Target
	if w.cfg.Targets != nil && w.st.Target != nil {
		var err error
		tgt, err = w.cfg.Targets.Resolve(w.st.Created.GetBusinessLine(), w.st.Target.GetTargetId(), w.st.Target.GetVersion())
		if err != nil {
			return w.failExecution(ctx, exec, "target_not_found")
		}
	}
	loop, ok, err := w.cfg.ExecutionLoops.ExecutionLoop(w.st.Created.GetBusinessLine(), w.st.Target.GetTargetId(), w.st.Target.GetVersion())
	if err != nil {
		return w.failExecution(ctx, exec, "target_error")
	}
	if !ok || loop == nil {
		return w.failExecution(ctx, exec, "target_not_found")
	}
	if hasDispatchWork(w.st, exec, w.now()) {
		handled, err := w.dispatchPendingEffect(ctx, exec.ExecID, nil)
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
		return w.failExecution(ctx, exec, "max_revisions_exceeded")
	}

	if pending := w.pending; pending != nil {
		if !w.now().Before(pending.deadline) {
			// 存储未恢复时不要再写合成失败事件，保留原执行供后续认领。
			return errors.Join(errCommitPending, w.parkLease(ctx, w.now().Add(w.cfg.StepErrorBudget)))
		}
		return w.commitDecision(ctx, exec, pending.proposal, loop.MaxBarrierRetries())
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
			return w.failExecution(ctx, exec, "generation_exhausted")
		}
		end = draft
		end.End, end.ChunkSeq = true, 1
		hasGeneration = true
		defer endDraft()
	}

	var proposal *v2.Proposal
	var deciderCalled bool
	err = w.during(ctx, exec, func(opCtx context.Context) error {
		if hasGeneration {
			stream := draft
			defer watchGeneration(opCtx, func() { w.cancelGeneration(stream, "interrupted") })()
		}
		if debouncing {
			// 已撤权时不进入等待。这里只校验必需的历史和恢复快照，窗口结束后
			// 再构建最新决策视图、逐项裁决证据正文，避免提前签发步令牌。
			base := &v2.DecideRequest{SessionId: w.st.SessionID, ExactSnapshotArtifactRef: exec.ExactSnapshotRef}
			if err := w.authorizeV2Disclosure(opCtx, tgt, base); err != nil {
				return err
			}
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
				if updated := w.st.Executions.Get(exec.ExecID); updated == nil || !updated.Active || updated.StateRev != exec.StateRev || updated.ExecEpoch != exec.ExecEpoch {
					return nil
				}
			}
		}
		var authorized *v2.DecideRequest
		req, err := w.cfg.ExecutionService.BuildDecideRequest(opCtx, w.st, exec.ExecID, func(req *v2.DecideRequest) error {
			if err := w.authorizeV2Disclosure(opCtx, tgt, req); err != nil {
				return err
			}
			authorized = req
			return nil
		})
		if err != nil {
			return err
		}
		if req == nil || req != authorized {
			return policy.ErrDenied
		}
		if err := opCtx.Err(); err != nil {
			return err
		}
		callCtx := opCtx
		if timeout := loop.Timeout(); timeout > 0 {
			var cancel context.CancelFunc
			callCtx, cancel = context.WithTimeout(opCtx, timeout)
			defer cancel()
		}
		deciderCalled = true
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
		var authWatch policy.AuthorityWatch
		defer func() {
			if authWatch.Stop != nil {
				authWatch.Stop()
			}
		}()
		var authChecked bool
		var authExpiry time.Time
		var nextAuthRecheck time.Time
		const streamAuthorityLease = 2 * time.Second
		onDelta := func(d decider.DraftDelta) {
			if buffered || disclosureErr != nil || streamCtx.Err() != nil {
				return
			}
			if w.cfg.Policy != nil && replyPolicy.Restricted() {
				now := w.now()
				needCheck := !authChecked ||
					!authWatch.Trusted ||
					(authWatch.Poll != nil && authWatch.Poll()) ||
					(!authExpiry.IsZero() && !now.Before(authExpiry)) ||
					!now.Before(nextAuthRecheck)
				if needCheck {
					evaluator := w.disclosureEvaluator()
					if !authChecked {
						// 先订阅后核验，避免订阅与首次权威查库之间漏掉撤回信号。
						authWatch = evaluator.WatchStream(streamCtx, replyPolicy)
					}
					decision, dErr := evaluator.AuthorizeDisclosure(streamCtx, replyPolicy)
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
					authChecked = true
					authExpiry = earliestDisclosureExpiry(replyPolicy)
					nextAuthRecheck = now.Add(streamAuthorityLease)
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
	if errors.Is(err, errSuperseded) || (!deciderCalled && errors.Is(err, eventlog.ErrConflict)) {
		// 通知可能滞后，不能用旧日志头提示重复尝试相同投影。
		w.st = nil
		return nil
	}
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if errors.Is(err, policy.ErrDenied) {
		return w.failExecution(ctx, exec, "disclosure_denied")
	}
	if err != nil {
		// 构造请求或披露复查失败不消耗 Decider 调用重试次数。
		if !deciderCalled {
			return err
		}
		w.modelErrors++
		w.backoffExecution(ctx, w.modelErrors)
		if w.modelErrors >= w.cfg.MaxModelErrors {
			return w.failExecution(ctx, exec, "decider_failed")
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
	w.modelErrors = 0
	return w.commitDecision(ctx, exec, proposal, loop.MaxBarrierRetries())
}

func (w *Worker) commitDecision(ctx context.Context, exec *session.Execution, proposal *v2.Proposal, retries int) error {
	before := w.st.Seq
	resp, committed, err := w.cfg.ExecutionService.SubmitProposalWithState(ctx, w.st, proposal)
	if resp != nil && resp.GetStatus() == v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT &&
		resp.GetRejectionCode() == "unconsumed_facts" {
		w.pending = nil
		if w.barrierExecID != exec.ExecID || w.barrierStateRev != exec.StateRev {
			w.barrierExecID, w.barrierStateRev, w.barrierRetries = exec.ExecID, exec.StateRev, 0
		}
		w.barrierRetries++
		if w.barrierRetries <= retries {
			return w.cfg.Store.Sync(ctx, w.st)
		}
		return w.exhaustBarrier(ctx, exec)
	}
	if err != nil {
		return w.commitFailure(ctx, exec, proposal, before, err)
	}
	w.pending = nil
	if resp.GetStatus() != v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		return w.failExecution(ctx, exec, "proposal_rejected")
	}
	w.modelErrors = 0
	w.barrierExecID, w.barrierStateRev, w.barrierRetries = "", 0, 0
	if err := w.afterExecutionWrite(ctx, committed.Events()); err != nil {
		return err
	}
	if updated := w.st.Executions.Get(exec.ExecID); updated != nil {
		if updated.Status == session.ExecutionWaiting && hasDispatchWork(w.st, updated, w.now()) {
			handled, err := w.dispatchPendingEffect(ctx, updated.ExecID, committed)
			if handled || err != nil {
				return err
			}
		}
		if updated.Status == session.ExecutionDone {
			if len(updated.PendingEffectIDs(w.st)) > 0 {
				handled, err := w.dispatchPendingEffect(ctx, updated.ExecID, committed)
				if handled || err != nil {
					return err
				}
				return w.parkExecution(ctx, updated, w.now().Add(w.cfg.ApprovalTimeout))
			}
			if len(updated.UnhandledFailedEffects(w.st)) > 0 {
				return w.failPostDoneExecution(ctx, updated.ExecID)
			}
		}
	}
	return nil
}

func (w *Worker) dispatchPendingEffect(ctx context.Context, execID string, fresh *service.CommittedProposal) (bool, error) {
	handled, committed, err := w.cfg.ExecutionService.DispatchPendingEffectWithEvents(ctx, w.st, execID, fresh)
	if errors.Is(err, moderation.ErrUnavailable) {
		return true, w.park(ctx, w.now().Add(w.cfg.ModerationRetry))
	}
	if err != nil || !handled {
		return handled, err
	}
	return true, w.afterExecutionWrite(ctx, committed)
}

// 直接提交已同步投影。回执重放或异步效果路径只从当前位置补读。
func (w *Worker) afterExecutionWrite(ctx context.Context, committed []*v2.Event) error {
	if len(committed) > 0 {
		w.notifyCommitted(committed)
	} else if err := w.syncAndNotify(ctx); err != nil {
		return err
	}
	w.observeAttempt()
	return nil
}

func (w *Worker) exhaustBarrier(ctx context.Context, exec *session.Execution) error {
	nextExecID := "exec_" + w.cfg.Store.IDs()
	var committed bool
	err := w.cfg.Store.Update(ctx, w.st, func(st *session.State) (session.Decision, error) {
		committed = false
		cur := st.Executions.Get(exec.ExecID)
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

func (w *Worker) backoffExecution(ctx context.Context, failures int) {
	base := w.cfg.ExecutionBackoff
	if base <= 0 {
		return
	}
	shift := min(failures, 5)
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
		tr := w.st.EffectStates.Get(id)
		if a := tr.Approval; a != nil && tr.Decision == nil && a.Deadline.AsTime().Before(until) {
			until = a.Deadline.AsTime()
		}
	}
	return w.park(ctx, until)
}
