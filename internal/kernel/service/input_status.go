package service

import (
	"context"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const inputStatusPageSize = 64

var ErrInputIndexNotReady = eventlog.ErrInputIndexNotReady

// ErrScanBudgetExceeded 保留给既有调用方。输入状态查询已改用接受索引。
var ErrScanBudgetExceeded = tracing.NewError("input_status_scan_budget_exceeded", "input status scan budget exceeded")

type InputStatus struct {
	Found           bool
	AsOfSeq         uint64
	InputID         string
	ExecID          string
	EventID         string
	AcceptedSeq     uint64
	AcceptanceKind  string
	ExecStatus      session.ExecutionStatus
	ExecEpoch       uint64
	Effects         InputEffectEvidence
	SinceAcceptance *InputAcceptanceEvidence
}

type InputEffectEvidence struct {
	DispatchedPending         int `json:"dispatched_pending"`
	Succeeded                 int `json:"succeeded"`
	FailedConfirmed           int `json:"failed_confirmed"`
	OutcomeUnknown            int `json:"outcome_unknown"`
	ConflictedReview          int `json:"conflicted_review"`
	ResumesWithPendingEffects int `json:"resumes_with_pending_effects"`
}

type InputAcceptanceEvidence struct {
	AttemptsWithoutPriorSuspend uint32              `json:"attempts_without_prior_suspend"`
	Effects                     InputEffectEvidence `json:"effects"`
}

// InputStatus 以授权时的投影序号固定读取范围，使命中和未命中都对应同一份日志。
func (s *Service) InputStatus(ctx context.Context, sessionID, inputID string) (InputStatus, error) {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return InputStatus{}, err
	}
	if len(inputID) == 0 || len(inputID) > MaxInputIDLen {
		return InputStatus{}, fmt.Errorf("%w: input_id must be 1 to %d bytes", ErrInvalid, MaxInputIDLen)
	}
	status, scanErr := s.indexedInputStatus(ctx, st, inputID)
	// 清理可能已移走索引或日志，墓碑优先于查询结果。
	if s.Deletions != nil {
		deleted, err := lifecycle.Deleted(ctx, s.Deletions, sessionID)
		if err != nil {
			return InputStatus{}, err
		}
		if deleted {
			if errors.Is(scanErr, ErrNotFound) {
				return InputStatus{}, scanErr
			}
			return InputStatus{}, fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
		}
	}
	return status, scanErr
}

func (s *Service) indexedInputStatus(ctx context.Context, st *session.State, inputID string) (InputStatus, error) {
	out := InputStatus{AsOfSeq: st.Seq}
	parent := st.Created.GetParent()
	if core.IsScheduleInput(inputID) || (parent != nil && inputID == session.DelegatedInputID(parent.GetEffectId())) {
		return out, nil
	}
	hits, err := s.inputAcceptances(ctx, st, inputID)
	if err != nil {
		return InputStatus{}, err
	}
	switch len(hits) {
	case 0:
		return out, nil
	case 1:
		return s.inputExecEvidence(ctx, st, hits[0])
	default:
		return InputStatus{}, inputAcceptedMoreThanOnce()
	}
}

func inputAcceptedMoreThanOnce() error {
	return &ReasonError{Err: ErrConflict, Reason: "input_accepted_more_than_once"}
}

func (s *Service) inputAcceptances(ctx context.Context, st *session.State, inputID string) ([]eventlog.InputAcceptance, error) {
	index := s.InputAcceptances
	if index == nil {
		if log, ok := s.Store.Log.(interface {
			InputIndex() eventlog.InputIndexStore
		}); ok {
			index = log.InputIndex()
		}
	}
	if index == nil {
		return nil, ErrInputIndexNotReady
	}
	hits, err := index.Lookup(ctx, st.SessionID, inputID, st.Seq)
	if (!errors.Is(err, ErrInputIndexNotReady) && !errors.Is(err, storage.ErrNotReady)) || s.DisableInputBackfill {
		if errors.Is(err, storage.ErrNotReady) && !errors.Is(err, ErrInputIndexNotReady) {
			return hits, errors.Join(ErrInputIndexNotReady, err)
		}
		return hits, err
	}
	state, err := index.State(ctx, st.SessionID)
	if err != nil {
		return nil, err
	}
	if err := s.backfillDerived(ctx, index, st.SessionID, state.IndexedThroughSeq, st.Seq, eventlog.ErrInputIndexGap); err != nil {
		if errors.Is(err, eventlog.ErrInputIndexGap) || errors.Is(err, storage.ErrGap) {
			return nil, errors.Join(ErrInputIndexNotReady, err)
		}
		return nil, err
	}
	return index.Lookup(ctx, st.SessionID, inputID, st.Seq)
}

type derivedIndex interface {
	BackfillPage(context.Context, string, uint64, []*v1.Event) error
	DeleteSession(context.Context, string) error
}

func (s *Service) backfillDerived(ctx context.Context, index derivedIndex, sid string, after, through uint64, gap error) error {
	for after < through {
		if err := s.checkExecutionDeletion(ctx, sid); err != nil {
			return err
		}
		events, err := s.Store.ReadHistoryPage(ctx, sid, after, int(min(inputStatusPageSize, through-after)))
		if err == nil {
			if len(events) == 0 || uint64(len(events)) > through-after {
				err = gap
			} else {
				err = index.BackfillPage(ctx, sid, after, events)
			}
		}
		// 回填可能在清理第二遍之后才写入，且丢回包也可能已经写入。
		gone, recheckErr := lifecycle.Recheck(context.WithoutCancel(ctx), s.Deletions, sid, func(ctx context.Context) error {
			cleanupErr := index.DeleteSession(ctx, sid)
			if cleanupErr == nil {
				return nil
			}
			t, err := s.Deletions.Get(ctx, sid)
			if err != nil {
				return errors.Join(cleanupErr, err)
			}
			return errors.Join(cleanupErr, s.enqueueJanitor(ctx, sid, t.BusinessLine))
		})
		if gone {
			return errors.Join(ErrNotFound, recheckErr)
		}
		if recheckErr != nil {
			// 墓碑可能已经清理完成，不能把无法确认归属的回填留在索引中。
			return errors.Join(err, recheckErr, index.DeleteSession(context.WithoutCancel(ctx), sid))
		}
		if err != nil {
			return err
		}
		after += uint64(len(events))
	}
	return nil
}

func (s *Service) inputExecEvidence(ctx context.Context, st *session.State, hit eventlog.InputAcceptance) (InputStatus, error) {
	exec := st.Executions.Get(hit.ExecID)
	if exec == nil || hit.CausalRootSeq == 0 || hit.CausalRootSeq > hit.AcceptedSeq {
		return InputStatus{}, fmt.Errorf("input index points to an invalid Execution %s", hit.ExecID)
	}
	matched, since := inputEvidenceScan{execID: hit.ExecID}, inputEvidenceScan{execID: hit.ExecID}
	var seen bool
scan:
	for after := hit.CausalRootSeq - 1; after < st.Seq; {
		events, err := s.Store.ReadHistoryPage(ctx, st.SessionID, after, int(min(inputStatusPageSize, st.Seq-after)))
		if err != nil {
			return InputStatus{}, err
		}
		if len(events) == 0 || events[len(events)-1].GetSeq() > st.Seq {
			return InputStatus{}, eventlog.ErrInputIndexGap
		}
		if err := eventlog.ValidateInputPage(st.SessionID, after, events); err != nil {
			return InputStatus{}, err
		}
		for _, e := range events {
			after = e.GetSeq()
			if after == hit.CausalRootSeq {
				if in := e.GetInputAccepted(); in == nil || in.GetExecId() != hit.ExecID {
					return InputStatus{}, fmt.Errorf("input index points to an invalid causal root at %d", after)
				}
			} else if in := e.GetInputAccepted(); in != nil && !in.GetSteered() {
				break scan
			}
			if after == hit.AcceptedSeq {
				seen = true
				// 插话可能落在两个尝试之间，只继承判断前次挂起所需的事实。
				since.epoch, since.suspended = matched.epoch, matched.suspended
			}
			matched.observe(e)
			if seen && hit.Kind == "steered" {
				since.observe(e)
			}
		}
	}
	if !seen {
		return InputStatus{}, fmt.Errorf("input index points outside Execution %s", hit.ExecID)
	}
	out := InputStatus{
		Found: true, AsOfSeq: st.Seq, InputID: hit.InputID, ExecID: hit.ExecID, EventID: hit.EventID,
		AcceptedSeq: hit.AcceptedSeq, AcceptanceKind: hit.Kind,
		ExecStatus: exec.Status, ExecEpoch: exec.ExecEpoch, Effects: matched.facts.Effects,
	}
	if hit.Kind == "steered" {
		out.SinceAcceptance = &since.facts
	}
	return out, nil
}

type inputEvidenceScan struct {
	facts     InputAcceptanceEvidence
	states    map[string]v1.OutcomeKnowledge
	epoch     uint64
	execID    string
	suspended bool
}

func (s *inputEvidenceScan) observe(e *v1.Event) {
	if id := e.GetEnvelope().GetExecId(); id != "" && id != s.execID {
		return
	}
	switch p := e.GetPayload().(type) {
	case *v1.Event_ExecutionSuspended:
		m := p.ExecutionSuspended
		if m.GetExecId() == s.execID && s.epoch != 0 && (m.GetExecEpoch() == 0 || m.GetExecEpoch() == s.epoch) {
			s.suspended = true
		}
	case *v1.Event_ExecutionStarted:
		if p.ExecutionStarted.GetExecId() != s.execID {
			return
		}
		ep := p.ExecutionStarted.GetExecEpoch()
		if s.epoch > 0 && ep > s.epoch {
			if !s.suspended {
				s.facts.AttemptsWithoutPriorSuspend++
			}
			if s.facts.Effects.DispatchedPending > 0 {
				s.facts.Effects.ResumesWithPendingEffects++
			}
		}
		if ep > s.epoch {
			s.epoch, s.suspended = ep, false
		}
	case *v1.Event_EffectDispatched:
		m := p.EffectDispatched
		if m.GetSchedule() != nil {
			return
		}
		id := m.GetEffectId()
		if id == "" {
			return
		}
		if _, seen := s.states[id]; !seen {
			s.setEffectState(id, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING)
		}
	case *v1.Event_EffectCancelRequested:
		m := p.EffectCancelRequested
		if m.GetKind() == v1.EffectKind_EFFECT_KIND_SCHEDULE {
			return
		}
		id := m.GetEffectId()
		if id == "" {
			return
		}
		if _, seen := s.states[id]; !seen && m.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT {
			s.setEffectState(id, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED)
		}
	case *v1.Event_EffectEvidenceRecorded:
		m := p.EffectEvidenceRecorded
		k := m.GetOutcomeKnowledge()
		if k == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED {
			return
		}
		if _, ok := s.states[m.GetEffectId()]; ok {
			s.setEffectState(m.GetEffectId(), k)
		}
	}
}

func (s *inputEvidenceScan) setEffectState(id string, next v1.OutcomeKnowledge) {
	if s.states == nil {
		s.states = map[string]v1.OutcomeKnowledge{}
	}
	if prev, ok := s.states[id]; ok {
		if prev == next {
			return
		}
		s.addCount(prev, -1)
	}
	s.states[id] = next
	s.addCount(next, 1)
}

func (s *inputEvidenceScan) addCount(k v1.OutcomeKnowledge, delta int) {
	switch k {
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING:
		s.facts.Effects.DispatchedPending += delta
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:
		s.facts.Effects.Succeeded += delta
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:
		s.facts.Effects.FailedConfirmed += delta
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
		s.facts.Effects.OutcomeUnknown += delta
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
		s.facts.Effects.ConflictedReview += delta
	}
}
