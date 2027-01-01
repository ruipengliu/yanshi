package service

import (
	"context"
	"errors"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
)

// CreateScheduleRequest 声明一次单次延时唤醒（WakeAt）。
type CreateScheduleRequest = transition.ScheduleCreateSpec

func (s *Service) CreateSchedule(ctx context.Context, sessionID string, req CreateScheduleRequest) (*session.Schedule, error) {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if err := transition.ValidateScheduleCreate(st, req); err != nil {
		return nil, err
	}
	if err := s.checkInputPolicy(ctx, st.Created.GetBusinessLine(), st.Created.GetEndUser(), st.SessionID); err != nil {
		return nil, err
	}
	if req.ScheduleID == "" {
		req.ScheduleID = "sched_" + s.Store.IDs()
	}
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		decision, err := transition.PlanScheduleCreate(st, req, s.Store.Clock.Now())
		if err != nil || len(decision.Events) == 0 {
			return decision, err
		}
		envelope, err := s.scheduleDisclosure(ctx, st, nil, req.By)
		if err != nil {
			return session.Decision{}, err
		}
		decision.Events[0].Envelope = envelope
		return decision, nil
	})
	if err != nil {
		return nil, gone(sessionID, err)
	}
	if err := s.SyncScheduleIndex(ctx, st); err != nil {
		return nil, err
	}
	return st.Schedules[req.ScheduleID], nil
}

func (s *Service) ListSchedules(ctx context.Context, sessionID string) ([]*session.Schedule, error) {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return st.OpenSchedules(), nil
}

func (s *Service) CancelSchedule(ctx context.Context, sessionID, scheduleID, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		return transition.PlanScheduleCancel(st, scheduleID, by)
	})
	if err != nil {
		return gone(sessionID, err)
	}
	return s.SyncScheduleIndex(ctx, st)
}

// FireSchedule 在无活跃（含排队）执行且单次唤醒到期时触发一次，并显式返回最新投影（出错时返回原 st）。
func (s *Service) FireSchedule(ctx context.Context, st *session.State, scheduleID string) (*session.State, error) {
	next := st
	if st != nil {
		next = st.Clone()
	}
	var prev time.Time
	fired := false
	var denied error
	err := s.Store.Update(ctx, next, func(st *session.State) (session.Decision, error) {
		fired, denied = false, nil
		item := transition.DueSchedule(st, scheduleID, s.Store.Clock.Now())
		if item == nil {
			return session.Decision{}, nil
		}
		if st.Closed != nil {
			return transition.DropDueSchedule(scheduleID), nil
		}
		envelope, err := s.scheduleDisclosure(ctx, st, item, "")
		if errors.Is(err, policy.ErrDenied) {
			denied = err
			return transition.DropDueSchedule(scheduleID), nil
		}
		if err != nil {
			return session.Decision{}, err
		}
		fired, prev = true, st.Executions.LastRequestedAt()
		return transition.FireDueSchedule(item, "exec_"+s.Store.IDs(), envelope), nil
	})
	if err != nil {
		return st, err
	}
	if err := s.SyncScheduleIndex(ctx, next); err != nil {
		return next, err
	}
	if !fired {
		return next, denied
	}
	return next, s.touch(ctx, next.Created.GetEndUser(), next.SessionID, prev)
}

// SyncScheduleIndex 在日志之后维护可重建索引；乱序写入与崩溃遗漏由 Janitor 按投影校准。
func (s *Service) SyncScheduleIndex(ctx context.Context, st *session.State) error {
	if s.Index == nil {
		return nil
	}
	next, _ := st.NextScheduleDue()
	return s.Index.SetNextDue(ctx, st.Created.GetEndUser(), st.SessionID, next)
}

func (s *Service) scheduleDisclosure(ctx context.Context, st *session.State, item *session.Schedule, by string) (*v1.EventEnvelope, error) {
	req := st.DisclosureRequest(policy.ExitScheduleWrite, "schedule")
	req.Local = true
	if item != nil {
		req.ReadOnly = true
		req.TaintContext = policy.Merge(req.TaintContext, session.TaintFromEnvelope(item.Envelope))
	}
	if s.CapabilityScope != nil {
		current, err := s.CurrentCapabilityScope(ctx, st)
		if err != nil {
			return nil, err
		}
		req.TaintContext = policy.Merge(req.TaintContext, policy.TaintContext{CapabilityScope: current.Allowed, RestrictCapabilities: true})
	}
	if item == nil {
		write := policy.WriteContext(ctx, st.SessionID, "")
		req.TaintContext = policy.Merge(req.TaintContext, write)
		req.ExplicitApproved, req.ApprovalExpiresAt = write.ExplicitApproved, write.ApprovalExpiresAt
		if by == "end_user" || by == "service" {
			req.ExplicitApproved = true
			req.ApprovalExpiresAt = s.Store.Clock.Now().Add(time.Minute)
		}
	}
	if s.Policy != nil || req.Restricted() {
		d, err := s.disclosureEvaluator().AuthorizeDisclosure(ctx, req)
		if err != nil {
			return nil, err
		}
		if d.Decision != policy.Allow {
			return nil, errors.Join(policy.ErrDenied, errors.New("schedule requires explicit approval"))
		}
		req.Labels, req.Destinations, req.RestrictDestinations = d.Labels, d.Destinations, d.RestrictDestinations
	}
	if item != nil || !req.Untrusted() {
		req.Provenance = v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE
	}
	return session.TaintEnvelope(st, req.TaintContext), nil
}
