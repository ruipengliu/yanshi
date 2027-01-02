package runtime

import (
	"context"
	"errors"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ExecutionLoop 是单个外部 v1 Decider 的调用契约。
type ExecutionLoop interface {
	Decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error)
	Timeout() time.Duration
	MaxBarrierRetries() int
	Debounce() time.Duration
}

// ExecutionStreamingLoop 是支持 application/x-ndjson 草稿流式返回的外部 v1 Decider 可选扩展。
type ExecutionStreamingLoop interface {
	ExecutionLoop
	DecideStream(ctx context.Context, req *v1.DecideRequest, onDelta func(decider.DraftDelta)) (*v1.Proposal, error)
}

// ExecutionLoops 按业务线和会话锁定的目标名称、版本解析 v1 外部循环。
type ExecutionLoops interface {
	ExecutionLoop(businessLine, name, version string) (ExecutionLoop, bool, error)
}

// ExecutionService 是 Worker 驱动执行所需的 L0 服务子集。
type ExecutionService interface {
	ExecutionRoot(context.Context, *session.State, string) (string, error)
	// 调用 check 裁决披露，再以权威存储核对会话版本与删除屏障。
	BuildDecideRequest(ctx context.Context, st *session.State, execID string, check func(*v1.DecideRequest) error) (*v1.DecideRequest, error)
	// 两条写路径都接收当前投影并显式返回最新投影。返回本次提交的新事件，回执重放不得再次返回原事件。
	SubmitProposalWithState(ctx context.Context, st *session.State, p *v1.Proposal) (*session.State, *v1.SubmitProposalResponse, *service.CommittedProposal, error)
	DispatchPendingEffectWithEvents(ctx context.Context, st *session.State, execID string, fresh *service.CommittedProposal) (*session.State, bool, []*v1.Event, error)
}

func (w *Worker) advanceExecution(ctx context.Context, exec *session.Execution) error {
	if w.cfg.ExecutionService == nil || w.cfg.ExecutionLoops == nil {
		return w.failExecution(ctx, exec, "config_error")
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

	debouncing := w.barrier.ShouldDebounce(exec.ExecID, exec.StateRev, loop.Debounce())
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

	var proposal *v1.Proposal
	var deciderCalled, disclosureFailed bool
	err = w.during(ctx, exec, func(opCtx context.Context) error {
		if hasGeneration {
			stream := draft
			defer watchGeneration(opCtx, func() { w.cancelGeneration(stream, "interrupted") })()
		}
		if debouncing {
			if err := w.authorizeDecideDisclosure(opCtx, tgt, &v1.DecideRequest{SessionId: w.st.SessionID, ExactSnapshotArtifactRef: exec.ExactSnapshotRef}); err != nil {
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
		var authorized *v1.DecideRequest
		req, err := w.cfg.ExecutionService.BuildDecideRequest(opCtx, w.st, exec.ExecID, func(req *v1.DecideRequest) error {
			if err := w.authorizeDecideDisclosure(opCtx, tgt, req); err != nil {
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
		if w.leaseExpired() {
			return errSuperseded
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
		for _, fact := range w.st.ContextFacts {
			replyPolicy.ArtifactRefs = append(replyPolicy.ArtifactRefs, session.EventArtifactRefs(fact)...)
		}
		disclosure := streamDisclosure{
			req: replyPolicy, evaluator: w.disclosureEvaluator(), clock: w.cfg.Store.Clock,
			deletions: w.cfg.Store.Deletions, buffered: needsStreamBuffer(replyPolicy.Labels),
		}
		defer disclosure.close()
		streamCtx, cancelStream := context.WithCancel(callCtx)
		defer cancelStream()
		var disclosureErr error
		proposal, err = streamingLoop.DecideStream(streamCtx, req, func(d decider.DraftDelta) {
			if disclosureErr != nil || streamCtx.Err() != nil {
				return
			}
			allow, derr := disclosure.allow(streamCtx)
			if derr != nil {
				disclosureErr = derr
				w.cancelGeneration(draft, "disclosure")
				cancelStream()
				return
			}
			if w.leaseExpired() {
				disclosureErr = errSuperseded
				w.cancelGeneration(draft, "interrupted")
				cancelStream()
				return
			}
			if !allow || streamCtx.Err() != nil {
				return
			}
			draft.ChunkSeq++
			end.ChunkSeq = draft.ChunkSeq + 1
			draft.Text, draft.Reasoning = d.Text, d.Reasoning
			w.cfg.Live.Publish(draft)
		})
		if disclosureErr != nil {
			disclosureFailed = true
			return disclosureErr
		}
		return err
	})
	if errors.Is(err, workqueue.ErrLeaseLost) {
		w.drop()
		return nil
	}
	if w.dropExpired() {
		if hasGeneration && draft.ChunkSeq > 0 && !disclosureFailed {
			w.cancelGeneration(draft, "interrupted")
		}
		return nil
	}
	if errors.Is(err, errSuperseded) || (!deciderCalled && errors.Is(err, eventlog.ErrConflict)) {
		// 通知可能滞后，不能用旧日志头提示重复尝试相同投影。
		w.st = nil
		return nil
	}
	if errors.Is(err, session.ErrGone) {
		return w.releaseAfterGone(ctx)
	}
	if errors.Is(err, policy.ErrDenied) {
		return w.failExecution(ctx, exec, "disclosure_denied")
	}
	if err != nil {
		// 构造请求或披露复查失败不消耗 Decider 调用重试次数。
		if !deciderCalled || disclosureFailed {
			return err
		}
		w.deciderErrors++
		w.backoffExecution(ctx, w.deciderErrors)
		if w.deciderErrors >= w.cfg.MaxDeciderErrors {
			return w.failExecution(ctx, exec, "decider_failed")
		}
		return sanitizeDeciderError(err)
	}
	if proposal == nil {
		return nil
	}

	endDraft()
	w.deciderErrors = 0
	return w.commitDecision(ctx, exec, proposal, loop.MaxBarrierRetries())
}

func (w *Worker) commitDecision(ctx context.Context, exec *session.Execution, proposal *v1.Proposal, retries int) error {
	if w.dropExpired() {
		return nil
	}
	before := w.st.Seq
	nextSt, resp, committed, err := w.cfg.ExecutionService.SubmitProposalWithState(ctx, w.st, proposal)
	// 提案可能已提交。交由接管者按日志和提案回执恢复，旧持有者不再补写或启动派发。
	if w.dropExpired() {
		return nil
	}
	if nextSt != nil {
		w.st = nextSt
	}
	if resp != nil && resp.GetStatus() == v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT &&
		resp.GetRejectionCode() == "unconsumed_facts" {
		w.pending = nil
		var retry bool
		w.barrier, retry = w.barrier.RecordConflict(exec.ExecID, exec.StateRev, retries)
		if retry {
			return w.cfg.Store.Sync(ctx, w.st)
		}
		return w.exhaustBarrier(ctx, exec)
	}
	if err != nil {
		return w.commitFailure(ctx, exec, proposal, before, err)
	}
	w.pending = nil
	if resp.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		return w.failExecution(ctx, exec, "proposal_rejected")
	}
	w.deciderErrors = 0
	w.barrier = core.BarrierTracker{}
	if err := w.afterExecutionWrite(ctx, committed.Events()); err != nil {
		return err
	}
	if updated := w.st.Executions.Get(exec.ExecID); updated != nil {
		switch core.ClassifyPostCommit(w.st, exec.ExecID, hasDispatchWork(w.st, updated, w.now())) {
		case core.PostCommitDispatchWaiting:
			if _, err := w.dispatchPendingEffect(ctx, updated.ExecID, committed); err != nil {
				return err
			}
		case core.PostCommitDispatchOrParkDone:
			if handled, err := w.dispatchPendingEffect(ctx, updated.ExecID, committed); handled || err != nil {
				return err
			}
			return w.parkExecution(ctx, updated, w.now().Add(w.cfg.ApprovalTimeout))
		case core.PostCommitFailUnhandledEffects:
			return w.failPostDoneExecution(ctx, updated.ExecID)
		}
	}
	return nil
}

func (w *Worker) dispatchPendingEffect(ctx context.Context, execID string, fresh *service.CommittedProposal) (bool, error) {
	if w.dropExpired() {
		return true, nil
	}
	nextSt, handled, committed, err := w.cfg.ExecutionService.DispatchPendingEffectWithEvents(ctx, w.st, execID, fresh)
	if nextSt != nil {
		w.st = nextSt
	}
	if errors.Is(err, policy.ErrCheckUnavailable) {
		return true, w.park(ctx, w.now().Add(w.cfg.PolicyRetry))
	}
	if err != nil || !handled {
		return handled, err
	}
	return true, w.afterExecutionWrite(ctx, committed)
}

// 直接提交已同步投影。回执重放或异步效果路径只从当前位置补读。
func (w *Worker) afterExecutionWrite(ctx context.Context, committed []*v1.Event) error {
	if len(committed) == 0 {
		if err := w.cfg.Store.Sync(ctx, w.st); err != nil {
			return err
		}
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
		const barrierPageSize = 256
		var steered []*v1.Event
		for after := cur.ConsumedSeq; after < st.Seq; {
			need := int(min(st.Seq-after, barrierPageSize))
			page, err := eventlog.ReadPage(ctx, w.cfg.Store.History(), st.SessionID, after, need)
			if err != nil {
				return session.Decision{}, err
			}
			if len(page) == 0 {
				break
			}
			for _, e := range page {
				after = e.GetSeq()
				if acc := e.GetInputAccepted(); acc != nil && acc.GetSteered() && acc.GetExecId() == cur.ExecID {
					steered = append(steered, e)
				}
			}
		}
		events, ok := core.PlanBarrierExhaustion(core.BarrierExhaustionInput{
			State:            st,
			Exec:             cur,
			ExpectedStateRev: exec.StateRev,
			TrailingEvents:   steered,
			NextExecID:       nextExecID,
		})
		if !ok || w.leaseExpired() {
			return session.Decision{}, nil
		}
		committed = true
		return session.Decision{Events: events}, nil
	})
	w.barrier = core.BarrierTracker{}
	if errors.Is(err, session.ErrGone) {
		return w.releaseAfterGone(ctx)
	}
	if err != nil {
		return err
	}
	if committed {
		w.observeAttempt()
	}
	return nil
}

func (w *Worker) executionEnvelope(execID string, epoch uint64, bizVersion string) *v1.EventEnvelope {
	return &v1.EventEnvelope{
		ExecId: execID, ExecEpoch: epoch, BizVersion: bizVersion,
		BusinessLine: w.st.Created.GetBusinessLine(), EndUser: w.st.Created.GetEndUser(),
		Provenance: v1.Provenance_PROVENANCE_PLATFORM_SYSTEM,
	}
}

func (w *Worker) backoffExecution(ctx context.Context, failures int) {
	if w.cfg.ExecutionBackoff <= 0 {
		return
	}
	timer := time.NewTimer(min(w.cfg.ExecutionBackoff<<min(failures, 5), 5*time.Second))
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
	return &policy.Evaluator{Clock: w.cfg.Store.Clock}
}

func needsStreamBuffer(labels []string) bool {
	return slices.ContainsFunc(labels, func(l string) bool { return l != policy.UntrustedExternal })
}

// ErrExternalExecutionFailed 表示外部决策端点执行步骤失败（受控零敏感信息哨兵）。
var ErrExternalExecutionFailed = tracing.NewError("external_execution_failed", "external execution loop step failed")

func sanitizeDeciderError(err error) error {
	if err == nil {
		return nil
	}
	for _, sentinel := range []error{
		context.Canceled, context.DeadlineExceeded, policy.ErrDenied, policy.ErrCheckUnavailable,
		session.ErrGone, session.ErrInvalid, decider.ErrRequestTooLarge, decider.ErrInvalidProposal,
		decider.ErrRequestFailed, decider.ErrResponseSize,
	} {
		if errors.Is(err, sentinel) {
			return sentinel
		}
	}
	if varC := new(v1.ContractDecodeError); errors.As(err, &varC) {
		return decider.ErrInvalidProposal
	}
	if varS := new(decider.StatusError); errors.As(err, &varS) {
		return &decider.StatusError{Status: varS.Status}
	}
	return ErrExternalExecutionFailed
}

func (w *Worker) parkExecution(ctx context.Context, exec *session.Execution, until time.Time) error {
	return w.park(ctx, core.EarliestPendingApprovalDeadline(w.st, exec, until))
}
