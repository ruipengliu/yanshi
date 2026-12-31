package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
)

// CreateScheduleRequest 声明一次单次延时唤醒（WakeAt）。
type CreateScheduleRequest struct {
	ScheduleID string
	Input      []*v1.ContentBlock
	DueAt      time.Time
	By         string
}

func scheduleTS(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func (s *Service) CreateSchedule(ctx context.Context, sessionID string, req CreateScheduleRequest) (*session.Schedule, error) {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if st.Closed != nil {
		return nil, fmt.Errorf("%w: session is closed", ErrConflict)
	}
	if st.Created.GetParent() != nil {
		return nil, fmt.Errorf("%w: delegated sessions cannot create schedules", ErrInvalid)
	}
	spec := transition.ScheduleCreateSpec{ScheduleID: req.ScheduleID, Input: req.Input, DueAt: req.DueAt, By: req.By}
	if err := transition.ValidateScheduleCreateSpec(spec); err != nil {
		return nil, err
	}
	if err := s.checkInputPolicy(ctx, st.Created.GetBusinessLine(), st.Created.GetEndUser(), st.SessionID); err != nil {
		return nil, err
	}
	if spec.ScheduleID == "" {
		spec.ScheduleID = "sched_" + s.Store.IDs()
		req.ScheduleID = spec.ScheduleID
	}
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		m, replay, err := transition.PlanScheduleCreate(st, spec, s.Store.Clock.Now())
		if err != nil || replay {
			return session.Decision{}, err
		}
		envelope, err := s.scheduleDisclosure(ctx, st, nil, req.By)
		if err != nil {
			return session.Decision{}, err
		}
		return session.Decision{Events: []*v1.Event{{Envelope: envelope, Payload: &v1.Event_ScheduleCreated{ScheduleCreated: m}}}, Wake: true}, nil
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
	if !session.ScheduleBy(by) {
		return fmt.Errorf("%w: invalid schedule cancellation by", ErrInvalid)
	}
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		plan, err := transition.PlanScheduleCancel(st, scheduleID, by)
		if err != nil {
			return session.Decision{}, err
		}
		return session.Decision{Events: plan.Events, Wake: plan.Wake}, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	return s.SyncScheduleIndex(ctx, st)
}

// FireSchedule 在无活跃（含排队）执行且单次唤醒到期时触发一次。
func (s *Service) FireSchedule(ctx context.Context, st *session.State, scheduleID string) error {
	var prev time.Time
	fired := false
	var denied error
	err := s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		fired, denied = false, nil
		item := st.Schedules[scheduleID]
		now := s.Store.Clock.Now()
		if item == nil || item.NextDue.IsZero() || item.NextDue.After(now) || hasActiveInputExecution(st) {
			return session.Decision{}, nil
		}
		if st.Closed != nil {
			return session.Decision{Events: []*v1.Event{{Payload: &v1.Event_ScheduleCancelled{ScheduleCancelled: &v1.ScheduleCancelled{ScheduleId: scheduleID, By: "service"}}}}}, nil
		}
		envelope, err := s.scheduleDisclosure(ctx, st, item, "")
		if errors.Is(err, policy.ErrDenied) {
			denied = err
			return session.Decision{Events: []*v1.Event{{Payload: &v1.Event_ScheduleCancelled{ScheduleCancelled: &v1.ScheduleCancelled{ScheduleId: scheduleID, By: "service"}}}}}, nil
		}
		if err != nil {
			return session.Decision{}, err
		}
		execID := "exec_" + s.Store.IDs()
		due := item.NextDue
		events := []*v1.Event{
			{Envelope: envelope, Payload: &v1.Event_ScheduleFired{ScheduleFired: &v1.ScheduleFired{ScheduleId: scheduleID, DueAt: scheduleTS(due), ExecId: execID}}},
			{Envelope: envelope, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: execID, Input: item.Created.GetInput(), InputId: session.ScheduleInputID(scheduleID, due), Schedule: &v1.ScheduleMark{ScheduleId: scheduleID, DueAt: scheduleTS(due)}}}},
		}
		fired, prev = true, st.Executions.LastRequestedAt()
		return session.Decision{Events: events}, nil
	})
	if err != nil {
		return err
	}
	if err := s.SyncScheduleIndex(ctx, st); err != nil {
		return err
	}
	if !fired {
		return denied
	}
	return s.touch(ctx, st.Created.GetEndUser(), st.SessionID, prev)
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

func hasActiveInputExecution(st *session.State) bool {
	return st.HasActiveInputExecution()
}
