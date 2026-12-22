package service

import (
	"context"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/inputindex"
	"yanshi/internal/lifecycle"
	"yanshi/internal/session"
)

const inputStatusPageSize = 64

var ErrInputIndexNotReady = inputindex.ErrNotReady

// ErrScanBudgetExceeded 保留给既有调用方。输入状态查询已改用接受索引。
var ErrScanBudgetExceeded = errors.New("input status scan budget exceeded")

type InputStatus struct {
	Found           bool
	AsOfSeq         uint64
	InputID         string
	RunID           string
	EventID         string
	AcceptedSeq     uint64
	AcceptanceKind  string
	AnsweredCallID  string
	RunStatus       session.RunStatus
	AttemptCount    uint32
	TakeoverCount   uint32
	Calls           InputCallEvidence
	SinceAcceptance *InputAcceptanceEvidence
}

type InputCallEvidence struct {
	WritesWithoutResult      int `json:"writes_without_result"`
	WritesWithError          int `json:"writes_with_error"`
	WritesBackgrounded       int `json:"writes_backgrounded"`
	ResumesWithPendingWrites int `json:"resumes_with_pending_writes"`
}

type InputAcceptanceEvidence struct {
	AttemptsWithoutPriorSuspend uint32            `json:"attempts_without_prior_suspend"`
	Calls                       InputCallEvidence `json:"calls"`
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
	if capname.IsScheduleInput(inputID) || (parent != nil && inputID == session.DelegatedInputID(parent.GetCallId())) {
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
		return s.inputRunEvidence(ctx, st, hits[0])
	default:
		return InputStatus{}, inputAcceptedMoreThanOnce()
	}
}

func inputAcceptedMoreThanOnce() error {
	return &ReasonError{Err: ErrConflict, Reason: "input_accepted_more_than_once"}
}

func (s *Service) inputAcceptances(ctx context.Context, st *session.State, inputID string) ([]inputindex.Acceptance, error) {
	index := s.InputAcceptances
	if index == nil {
		if log, ok := s.Store.Log.(interface{ InputIndex() inputindex.Store }); ok {
			index = log.InputIndex()
		}
	}
	if index == nil {
		return nil, ErrInputIndexNotReady
	}
	hits, err := index.Lookup(ctx, st.SessionID, inputID, st.Seq)
	if !errors.Is(err, ErrInputIndexNotReady) || s.DisableInputBackfill {
		return hits, err
	}
	state, err := index.State(ctx, st.SessionID)
	if err != nil {
		return nil, err
	}
	if err := s.backfillDerived(ctx, index, st.SessionID, state.IndexedThroughSeq, st.Seq, inputindex.ErrGap); err != nil {
		if errors.Is(err, inputindex.ErrGap) {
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
		events, err := s.Store.Log.Read(ctx, sid, after, int(min(inputStatusPageSize, through-after)))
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

func (s *Service) inputRunEvidence(ctx context.Context, st *session.State, hit inputindex.Acceptance) (InputStatus, error) {
	run, ok := st.RunSummary(hit.RunID)
	if !ok || hit.CausalRootSeq == 0 || hit.CausalRootSeq > hit.AcceptedSeq {
		return InputStatus{}, fmt.Errorf("input index points to an invalid Run %s", hit.RunID)
	}
	var matched, since inputEvidenceScan
	var seen bool
scan:
	for after := hit.CausalRootSeq - 1; after < st.Seq; {
		events, err := s.Store.Log.Read(ctx, st.SessionID, after, int(min(inputStatusPageSize, st.Seq-after)))
		if err != nil {
			return InputStatus{}, err
		}
		if len(events) == 0 || events[len(events)-1].GetSeq() > st.Seq {
			return InputStatus{}, inputindex.ErrGap
		}
		if err := inputindex.ValidatePage(st.SessionID, after, events); err != nil {
			return InputStatus{}, err
		}
		for _, e := range events {
			after = e.GetSeq()
			if after == hit.CausalRootSeq {
				if r := e.GetRunRequested(); r == nil || r.GetRunId() != hit.RunID {
					return InputStatus{}, fmt.Errorf("input index points to an invalid causal root at %d", after)
				}
			} else if e.GetRunRequested() != nil {
				break scan
			}
			seen = seen || after == hit.AcceptedSeq
			matched.observe(e)
			if seen && hit.Kind == "steered" {
				since.observe(e)
			}
		}
	}
	if !seen {
		return InputStatus{}, fmt.Errorf("input index points outside Run %s", hit.RunID)
	}
	out := InputStatus{
		Found: true, AsOfSeq: st.Seq, InputID: hit.InputID, RunID: hit.RunID, EventID: hit.EventID,
		AcceptedSeq: hit.AcceptedSeq, AcceptanceKind: hit.Kind, AnsweredCallID: hit.AnsweredCallID,
		RunStatus: run.Status, AttemptCount: run.Attempt, TakeoverCount: matched.facts.AttemptsWithoutPriorSuspend, Calls: matched.facts.Calls,
	}
	if hit.Kind == "steered" {
		out.SinceAcceptance = &since.facts
	}
	return out, nil
}

type inputEvidenceScan struct {
	facts     InputAcceptanceEvidence
	pending   map[string]struct{}
	suspended bool
}

func (s *inputEvidenceScan) observe(e *v1.Event) {
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunSuspended:
		s.suspended = true
	case *v1.Event_AttemptStarted:
		// Run 内首次 Attempt 从 queued 开始，后续 Attempt 要么接管，要么从挂起恢复。
		if p.AttemptStarted.GetAttempt() > 1 {
			if !s.suspended {
				s.facts.AttemptsWithoutPriorSuspend++
			} else if len(s.pending) > 0 {
				s.facts.Calls.ResumesWithPendingWrites++
			}
		}
		s.suspended = false
	case *v1.Event_ToolCallStarted:
		m := p.ToolCallStarted
		if !m.GetReadOnly() {
			if s.pending == nil {
				s.pending = map[string]struct{}{}
			}
			s.pending[m.GetCallId()] = struct{}{}
			s.facts.Calls.WritesWithoutResult = len(s.pending)
		}
	case *v1.Event_ToolResult:
		m := p.ToolResult
		if _, ok := s.pending[m.GetCallId()]; ok {
			delete(s.pending, m.GetCallId())
			s.facts.Calls.WritesWithoutResult = len(s.pending)
			if m.GetIsError() {
				s.facts.Calls.WritesWithError++
			}
			if m.GetBackgrounded() != nil {
				s.facts.Calls.WritesBackgrounded++
			}
		}
	}
}
